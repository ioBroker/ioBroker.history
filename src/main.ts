import cp from 'node:child_process';
import fs from 'node:fs';
import { Adapter, type AdapterOptions, getAbsoluteDefaultDataDir } from '@iobroker/adapter-core'; // Get common adapter utils
import { beautify, parseIntervalBorders } from '@iobroker/aggregate';
import { ts2day, getFilenameForID, getSafeId } from './lib/getHistory';
import { COMMANDS, HELP } from './lib/help';
import { readRawEntries } from './lib/rawEntries';
import { aggregate, lastChange, type StandardAnswer, type ValueSource } from './lib/standardHistory';
import { deleteRangeProblem, parseDeleteRequests, type DeleteRange } from './lib/deleteRequests';
import { writeEntries } from './lib/historyFile';
import { isOnNetworkDrive } from './lib/networkDrive';
import { getChange, getDays, HistoryRecordStore } from './lib/recordStore';
import { getPair, planReplay, removeUnstable, type RememberedChanges } from './lib/redundancy';
import type { HistoryAdapterConfig, InternalHistoryOptions, IobDataEntry } from './lib/types';
import {
    classifyDatapoint,
    selectForCleanup,
    summarize,
    type CleanupScope,
    type DatapointStat,
    type StorageType,
} from './lib/statistics';
const dataDir = getAbsoluteDefaultDataDir();
/** How often the info about queued history requests may be logged (ms) */
const QUEUE_INFO_INTERVAL = 60000;
/** How often all buffered values are written to the files (ms) */
const STORE_INTERVAL = 10 * 60000;
/**
 * How long the values of the former master of a redundant pair can be missing in the files of this host (ms): the time
 * until they are written, and the one until js-controller has copied the file
 */
const MAX_MISSING_TIME = STORE_INTERVAL + 60000;
/** Sender of a message that the instance on the other host of a redundant pair has got. Nobody waits for the answer */
const OTHER_HOST = 'otherHost';

interface CustomStateConfig {
    enabled: boolean;
    maxLength?: number | string;
    aliasId?: string;
    retention: number | string;
    customRetentionDuration: number | string;
    blockTime: number | string;
    debounce: number | string;
    debounceTime: number | string;
    changesOnly: boolean | 'true' | 'false';
    changesRelogInterval: number | string;
    changesMinDelta: number | string;
    ignoreZero: boolean | 'true' | 'false';
    ignoreBelowZero: boolean | 'true' | 'false';
    ignoreAboveNumber: number | string | null;
    ignoreBelowNumber: number | string | null;
    disableSkippedValueLogging: boolean | 'true' | 'false' | null | '';
    round: number | string | null;
    enableDebugLogs: boolean | 'true' | 'false' | null | '';
}

interface HistoryStateStore {
    config: CustomStateConfig;
    realId: string;
    list: IobDataEntry[];
    timeout?: ReturnType<typeof setTimeout> | null;
    relogTimeout?: ReturnType<typeof setTimeout> | null;
    skipped?: IobDataEntry | null;
    state?: IobDataEntry | null;
    lastLogTime?: number;
    lastCheck?: number;
    /** What this host has remembered as the slave of a redundant pair, until it is stored. New changes come to its end */
    remembered?: RememberedChanges;
}

function isEqual(a: any, b: any): boolean {
    // Create arrays of property names
    if (a === null || a === undefined || b === null || b === undefined) {
        return a === b;
    }

    const aProps = Object.getOwnPropertyNames(a);
    const bProps = Object.getOwnPropertyNames(b);

    // If number of properties is different,
    // objects are not equivalent
    if (aProps.length !== bProps.length) {
        return false;
    }

    for (let i = 0; i < aProps.length; i++) {
        const propName = aProps[i];

        if (typeof a[propName] !== typeof b[propName]) {
            return false;
        }
        if (typeof a[propName] === 'object') {
            if (!isEqual(a[propName], b[propName])) {
                return false;
            }
        } else {
            // If values of same property are not equal,
            // objects are not equivalent
            if (a[propName] !== b[propName]) {
                return false;
            }
        }
    }

    // If we made it this far, objects
    // are considered equivalent
    return true;
}

function sortByTs(a: IobDataEntry, b: IobDataEntry): -1 | 1 | 0 {
    const aTs = a.ts;
    const bTs = b.ts;
    return aTs < bTs ? -1 : aTs > bTs ? 1 : 0;
}

function sortByTsDesc(a: IobDataEntry, b: IobDataEntry): -1 | 1 | 0 {
    return a.ts > b.ts ? -1 : a.ts < b.ts ? 1 : 0;
}

/** A statistics row together with the files it was collected from, which only the cleanup needs */
type CollectedStat = DatapointStat & { paths: string[] };

/** Convert the `common.type` of a state object into the type the GUI works with */
function toStorageType(objType: unknown): StorageType | null {
    if (objType === 'number') {
        return 'Number';
    }
    if (objType === 'boolean') {
        return 'Boolean';
    }
    if (objType === 'string') {
        return 'String';
    }
    return null;
}

/** The two parts of a history file name around the ID */
const FILE_PREFIX = 'history.';
const FILE_SUFFIX = '.json';

/**
 * Maximal number of entries one `getRawEntries` call may return. An export of the data browser reads with
 * this page size, and 5000 entries are still well below 1 MB as a message
 */
const MAX_RAW_ENTRIES = 5000;
/**
 * Maximal number of entries `getRawEntries` reads to count them. Above it, only the first ones in the
 * requested order are counted: the newest ones for "newest first", the oldest ones for "oldest first"
 */
const MAX_RAW_SCAN_ENTRIES = 100000;

class HistoryAdapter extends Adapter {
    declare config: HistoryAdapterConfig;

    private history: Record<string, HistoryStateStore> = {};
    private aliasMap: Record<string, string> = {};
    private subscribeAll = false;
    private bufferChecker: ReturnType<typeof setInterval> | null = null;
    private tasksStart: { id: string; now: number }[] = [];
    private finished = false;
    /** getHistory processes that are currently running */
    private runningQueries = new Set<cp.ChildProcess>();
    /** getHistory requests that wait for a free slot */
    private queryQueue: { msg: ioBroker.Message; options: InternalHistoryOptions; startTime: number }[] = [];
    private lastQueueInfo = 0;
    /** Runs while the values are stored that the former master of a redundant pair had only in its memory */
    private storingRemembered: Promise<void> | null = null;
    /** Each host of a redundant pair has its own files, and js-controller keeps them the same */
    private isOwnDirectory = false;

    public constructor(options: Partial<AdapterOptions> = {}) {
        super({
            ...options,
            name: 'history',
            objectChange: (id: string, obj: ioBroker.Object | null | undefined) => {
                const formerAliasId = this.aliasMap[id] ? this.aliasMap[id] : id;

                const customConfig = obj?.common?.custom?.[this.namespace];

                if (customConfig && typeof customConfig === 'object' && customConfig.enabled) {
                    const realId = id;
                    let checkForRemove = true;
                    if (customConfig.aliasId) {
                        if (customConfig.aliasId !== id) {
                            this.aliasMap[id] = customConfig.aliasId;
                            this.log.debug(`Registered Alias: ${id} --> ${this.aliasMap[id]}`);
                            id = this.aliasMap[id];
                            checkForRemove = false;
                        } else {
                            this.log.warn(`Ignoring Alias-ID because identical to ID for ${id}`);
                            customConfig.aliasId = '';
                        }
                    }
                    if (checkForRemove && this.aliasMap[id]) {
                        this.log.debug(`Removed Alias: ${id} !-> ${this.aliasMap[id]}`);
                        delete this.aliasMap[id];
                    }

                    const doWriteNull = !this.history[id]?.config;
                    const state = this.history[id] ? this.history[id].state : null;
                    const list = this.history[id] ? this.history[id].list : null;
                    const timeout = this.history[id] ? this.history[id].timeout : null;
                    const remembered = this.history[id]?.remembered;

                    if (!this.history[formerAliasId]?.config && !this.subscribeAll) {
                        // unsubscribe
                        for (const _id in this.history) {
                            if (
                                Object.prototype.hasOwnProperty.call(this.history, _id) &&
                                Object.prototype.hasOwnProperty.call(this.history, this.history[_id].realId)
                            ) {
                                this.unsubscribeForeignStates(this.history[_id].realId);
                            }
                        }
                        this.subscribeAll = true;
                        this.subscribeForeignStates('*');
                    }

                    this.parseStateConfig(customConfig);

                    if (
                        this.history[formerAliasId]?.config &&
                        isEqual(customConfig, this.history[formerAliasId].config)
                    ) {
                        return this.log.debug(`Object ${id} unchanged. Ignore`);
                    }

                    if (this.history[formerAliasId]?.relogTimeout) {
                        clearTimeout(this.history[formerAliasId].relogTimeout);
                        this.history[formerAliasId].relogTimeout = null;
                    }

                    this.history[id] = { config: customConfig } as HistoryStateStore;
                    this.history[id].state = state;
                    this.history[id].list = list || [];
                    this.history[id].timeout = timeout;
                    this.history[id].realId = realId;
                    if (remembered) {
                        this.history[id].remembered = remembered;
                    }

                    if (
                        this.history[id].config?.changesOnly &&
                        (this.history[id].config.changesRelogInterval as number) > 0
                    ) {
                        this.history[id].relogTimeout = setTimeout(
                            _id => this.reLogHelper(_id),
                            (this.history[id].config.changesRelogInterval as number) * 500 * Math.random() +
                                (this.history[id].config.changesRelogInterval as number) * 500,
                            id,
                        );
                    }

                    if (doWriteNull && this.config.writeNulls) {
                        this.writeNulls(id);
                    }

                    this.log.info(`enabled logging of ${id}, Alias=${id !== realId}, WriteNulls=${doWriteNull}`);
                } else {
                    if (this.aliasMap[id]) {
                        this.log.debug(`Removed Alias: ${id} !-> ${this.aliasMap[id]}`);
                        delete this.aliasMap[id];
                    }
                    id = formerAliasId;
                    if (this.history[id]) {
                        this.log.info(`disabled logging of ${id}`);
                        const relogTimeout = this.history[id].relogTimeout;
                        if (relogTimeout) {
                            clearTimeout(relogTimeout);
                            this.history[id].relogTimeout = null;
                        }
                        const timeout = this.history[id].timeout;
                        if (timeout) {
                            clearTimeout(timeout);
                            this.history[id].timeout = null;
                        }
                        // only a datapoint that was really logged gets the closing null - values written by
                        // `storeState` for a datapoint without history config are just flushed to the disk
                        this.storeCached(!!this.history[id].config, id);
                        delete this.history[id];
                    }
                }
            },

            stateChange: (id: string, state: ioBroker.State | null | undefined): void => {
                id = this.aliasMap[id] ? this.aliasMap[id] : id;
                const remembered = this.history[id]?.remembered;
                if (remembered) {
                    // the ones before have to be stored first
                    if (state) {
                        remembered.states.push(state);
                    }
                    return;
                }
                this.pushHistory(id, state as IobDataEntry);
            },

            unload: (callback: () => void) => this.finish(callback),

            ready: async (): Promise<void> => {
                this.prepareStoreDir();
                await this.prepareForPair();
                await this.main();
            },

            message: (obj: ioBroker.Message) => this.processMessage(obj),
        });
        const answer = this.sendTo?.bind(this) as (...args: unknown[]) => unknown;
        this.sendTo = ((to: string, ...args: unknown[]) =>
            to === OTHER_HOST ? undefined : answer(to, ...args)) as typeof this.sendTo;
    }

    /** Get the whole path of the directory with the values, with a `/` at the end */
    prepareStoreDir(): void {
        this.config.storeDir ||= 'history';
        this.config.storeDir = this.config.storeDir.replace(/\\/g, '/');

        // remove last "/"
        if (this.config.storeDir[this.config.storeDir.length - 1] === '/') {
            this.config.storeDir = this.config.storeDir.substring(0, this.config.storeDir.length - 1);
        }

        if (this.config.storeDir[0] !== '/' && !this.config.storeDir.match(/^\w:\//)) {
            this.config.storeDir = dataDir + this.config.storeDir;
        }
        this.config.storeDir += '/';
    }

    /**
     * On both hosts of a redundant pair the instance writes its own files all the time. Only if both have the same
     * directory on a network drive, the master alone does it. The slave remembers the last changes then, as the master
     * has them only in its memory. Without a pair there is nothing to do
     */
    async prepareForPair(): Promise<void> {
        const pair = getPair(this);
        const isInPair = pair?.role === 'master' || pair?.role === 'slave';
        this.isOwnDirectory =
            isInPair &&
            !!pair.syncRecords &&
            (!isOnNetworkDrive(`${this.config.storeDir}file`) || !!pair.isHostSpecific?.('storeDir'));
        if (this.isOwnDirectory) {
            if (pair?.role === 'slave') {
                pair.receiveCommands?.();
                this.log.info('This host is the slave of the redundant pair and writes its own files too');
            }
            return;
        }
        await pair?.rememberChanges?.();
        await pair?.whenActive?.();
    }

    /**
     * Do what the instance on the other host of a redundant pair was told
     *
     * @param change the message
     * @param change.command its command
     * @param change.message its data
     */
    async applyChange({ command, message }: { command: string; message: any }): Promise<void> {
        if (command === 'deleteDatapoints') {
            for (const id of message as string[]) {
                this._delete(id, { mode: 'all' });
                await new Promise(resolve => setImmediate(resolve));
            }
            await this.removeEmptyDays(getDays(this.config.storeDir).map(day => `${this.config.storeDir}${day}`));
        } else {
            this.processMessage({ command, message, from: OTHER_HOST } as ioBroker.Message);
        }
    }

    parseStateConfig(customConfig: CustomStateConfig): void {
        if (!customConfig.maxLength && customConfig.maxLength !== '0' && customConfig.maxLength !== 0) {
            customConfig.maxLength = parseInt(this.config.maxLength as string, 10) || 960;
        } else {
            customConfig.maxLength = parseInt(customConfig.maxLength as string, 10);
        }

        if (!customConfig.retention && customConfig.retention !== '0' && customConfig.retention !== 0) {
            customConfig.retention = parseInt(this.config.retention as string, 10) || 0;
        } else {
            customConfig.retention = parseInt(customConfig.retention as string, 10) || 0;
        }
        if (customConfig.retention === -1) {
            // customRetentionDuration
            if (
                customConfig.customRetentionDuration !== undefined &&
                customConfig.customRetentionDuration !== null &&
                customConfig.customRetentionDuration !== ''
            ) {
                customConfig.customRetentionDuration =
                    parseInt(customConfig.customRetentionDuration as string, 10) || 0;
            } else {
                customConfig.customRetentionDuration = this.config.customRetentionDuration;
            }
            customConfig.retention = (customConfig.customRetentionDuration as number) * 24 * 60 * 60;
        }

        if (!customConfig.blockTime && customConfig.blockTime !== '0' && customConfig.blockTime !== 0) {
            if (!customConfig.debounce && customConfig.debounce !== '0' && customConfig.debounce !== 0) {
                customConfig.blockTime = parseInt(this.config.blockTime as string, 10) || 0;
            } else {
                customConfig.blockTime = parseInt(customConfig.debounce as string, 10) || 0;
            }
        } else {
            customConfig.blockTime = parseInt(customConfig.blockTime as string, 10) || 0;
        }
        if (!customConfig.debounceTime && customConfig.debounceTime !== '0' && customConfig.debounceTime !== 0) {
            customConfig.debounceTime = parseInt(this.config.debounceTime as string, 10) || 0;
        } else {
            customConfig.debounceTime = parseInt(customConfig.debounceTime as string, 10) || 0;
        }
        customConfig.changesOnly = customConfig.changesOnly === 'true' || customConfig.changesOnly === true;
        if (
            customConfig.changesRelogInterval !== undefined &&
            customConfig.changesRelogInterval !== null &&
            customConfig.changesRelogInterval !== ''
        ) {
            customConfig.changesRelogInterval = parseInt(customConfig.changesRelogInterval as string, 10) || 0;
        } else {
            customConfig.changesRelogInterval = this.config.changesRelogInterval;
        }
        if (
            customConfig.changesMinDelta !== undefined &&
            customConfig.changesMinDelta !== null &&
            customConfig.changesMinDelta !== ''
        ) {
            customConfig.changesMinDelta = parseFloat(customConfig.changesMinDelta.toString().replace(/,/g, '.')) || 0;
        } else {
            customConfig.changesMinDelta = this.config.changesMinDelta;
        }

        customConfig.ignoreZero = customConfig.ignoreZero === 'true' || customConfig.ignoreZero === true;

        if (
            customConfig.ignoreAboveNumber !== undefined &&
            customConfig.ignoreAboveNumber !== null &&
            customConfig.ignoreAboveNumber !== ''
        ) {
            customConfig.ignoreAboveNumber = parseFloat(customConfig.ignoreAboveNumber as string) || null;
        }
        if (
            customConfig.ignoreBelowNumber !== undefined &&
            customConfig.ignoreBelowNumber !== null &&
            customConfig.ignoreBelowNumber !== ''
        ) {
            customConfig.ignoreBelowNumber = parseFloat(customConfig.ignoreBelowNumber as string) || null;
        } else if (customConfig.ignoreBelowZero === 'true' || customConfig.ignoreBelowZero === true) {
            customConfig.ignoreBelowNumber = 0;
        }

        if (
            customConfig.disableSkippedValueLogging !== undefined &&
            customConfig.disableSkippedValueLogging !== null &&
            customConfig.disableSkippedValueLogging !== ''
        ) {
            customConfig.disableSkippedValueLogging =
                customConfig.disableSkippedValueLogging === 'true' || customConfig.disableSkippedValueLogging === true;
        } else {
            customConfig.disableSkippedValueLogging = this.config.disableSkippedValueLogging;
        }

        // round
        if (customConfig.round !== null && customConfig.round !== undefined && customConfig.round !== '') {
            customConfig.round = parseInt(customConfig.round as string, 10);
            if (!isFinite(customConfig.round) || customConfig.round < 0) {
                customConfig.round = this.config.round;
            } else {
                customConfig.round = Math.pow(10, customConfig.round);
            }
        } else {
            customConfig.round = this.config.round;
        }

        if (
            customConfig.enableDebugLogs !== undefined &&
            customConfig.enableDebugLogs !== null &&
            customConfig.enableDebugLogs !== ''
        ) {
            customConfig.enableDebugLogs =
                customConfig.enableDebugLogs === 'true' || customConfig.enableDebugLogs === true;
        } else {
            customConfig.enableDebugLogs = this.config.enableDebugLogs;
        }

        // add one day if retention is too small
        if (customConfig.retention && customConfig.retention <= 604800) {
            customConfig.retention += 86400;
        }
    }

    storeCached(isFinishing?: boolean, onlyId?: string): void {
        const now = Date.now();

        for (const id in this.history) {
            if (!Object.prototype.hasOwnProperty.call(this.history, id) || (onlyId !== undefined && onlyId !== id)) {
                continue;
            }

            this.history[id].list ||= [];
            if (isFinishing) {
                if (this.history[id].skipped && !this.history[id].config?.disableSkippedValueLogging) {
                    this.history[id].list.push(this.history[id].skipped);
                    this.history[id].skipped = null;
                }
                if (this.config.writeNulls) {
                    const nullValue = {
                        val: null,
                        ts: now,
                        lc: now,
                        q: 0x40,
                        from: `system.adapter.${this.namespace}`,
                    };
                    if (this.history[id].config?.changesOnly && this.history[id].state) {
                        const state = Object.assign({}, this.history[id].state);
                        state.ts = now;
                        state.from = `system.adapter.${this.namespace}`;
                        this.history[id].list.push(state);
                        nullValue.ts += 1;
                        nullValue.lc += 1;
                    }

                    // terminate values with null to indicate adapter stop.
                    this.history[id].list.push(nullValue);
                }
            }

            if (this.history[id].list && this.history[id].list.length) {
                this.log.debug(`Store the rest for ${id}`);
                this.appendFile(id, this.history[id].list);
            }
        }
    }

    finish(callback?: () => void): void {
        if (!this.subscribeAll) {
            for (const _id in this.history) {
                if (Object.prototype.hasOwnProperty.call(this.history, _id)) {
                    this.unsubscribeForeignStates(this.history[_id].realId);
                }
            }
        } else {
            this.unsubscribeForeignStates('*');
            this.subscribeAll = false;
        }
        if (this.bufferChecker) {
            clearInterval(this.bufferChecker);
            this.bufferChecker = null;
        }

        // answer the waiting requests and stop the running getHistory processes
        const queued = this.queryQueue;
        this.queryQueue = [];
        for (const task of queued) {
            this.sendTo(
                task.msg.from,
                task.msg.command,
                { result: [], step: null, error: 'Adapter is stopping' },
                task.msg.callback,
            );
        }
        for (const child of this.runningQueries) {
            try {
                child.kill('SIGINT');
            } catch {
                // ignore
            }
        }

        for (const id in this.history) {
            if (!Object.prototype.hasOwnProperty.call(this.history, id)) {
                continue;
            }

            if (this.history[id].relogTimeout) {
                clearTimeout(this.history[id].relogTimeout);
                this.history[id].relogTimeout = null;
            }
            if (this.history[id].timeout) {
                clearTimeout(this.history[id].timeout);
                this.history[id].timeout = null;
            }
        }

        if (!this.finished) {
            this.finished = true;
            for (const id in this.history) {
                this.storeRemembered(id);
            }
            this.storeCached(true);
        }

        callback?.();
    }

    processMessage(msg: ioBroker.Message): void {
        if (this.storingRemembered) {
            // the answer would not have the last values
            void this.storingRemembered.then(() => this.processMessage(msg));
            return;
        }
        const change = this.isOwnDirectory && msg.from !== OTHER_HOST ? getChange(msg.command, msg.message) : null;
        if (change) {
            getPair(this)?.changeRecords?.(change);
        }

        if (msg.command === 'help') {
            // what the instance answers, for AI agents and script authors
            if (msg.callback) {
                this.sendTo(msg.from, msg.command, { help: HELP, commands: COMMANDS }, msg.callback);
            }
        } else if (msg.command === 'features') {
            this.sendTo(
                msg.from,
                msg.command,
                { supportedFeatures: ['update', 'delete', 'deleteRange', 'deleteAll', 'storeState'] },
                msg.callback,
            );
        } else if (msg.command === 'update') {
            this.updateState(msg);
        } else if (msg.command === 'delete') {
            this.deleteStateHistory(msg);
        } else if (msg.command === 'deleteAll') {
            this.deleteStateAll(msg);
        } else if (msg.command === 'deleteRange') {
            this.deleteStateHistory(msg);
        } else if (msg.command === 'getHistory') {
            this.handleGetHistory(msg);
        } else if (msg.command === 'storeState') {
            this.storeState(msg);
        } else if (msg.command === 'enableHistory') {
            this.enableHistory(msg);
        } else if (msg.command === 'disableHistory') {
            this.disableHistory(msg);
        } else if (msg.command === 'getEnabledDPs') {
            this.getEnabledDPs(msg);
        } else if (msg.command === 'getRawEntries') {
            this.getRawEntries(msg);
        } else if (msg.command === 'aggregate') {
            void this.answerStandard(msg, aggregate);
        } else if (msg.command === 'lastChange') {
            void this.answerStandard(msg, lastChange);
        } else if (msg.command === 'getDatapoints') {
            void this.getDatapoints(msg);
        } else if (msg.command === 'getDpStatistics') {
            void this.getDpStatistics(msg);
        } else if (msg.command === 'cleanupOrphaned') {
            void this.cleanupOrphaned(msg);
        } else if (msg.command === 'stopInstance') {
            this.finish(() => {
                if (msg.callback) {
                    this.sendTo(msg.from, msg.command, 'stopped', msg.callback);
                    setTimeout(() => this.terminate(0), 200);
                }
            });
        }
    }

    processStartValues(): void {
        if (this.tasksStart?.length) {
            const task = this.tasksStart.shift();
            if (!task) {
                return;
            }
            if (this.history[task.id]?.config?.changesOnly) {
                void this.getForeignState(this.history[task.id].realId, (err, state) => {
                    const now = task.now || Date.now();
                    this.pushHistory(task.id, {
                        val: null,
                        ts: now,
                        ack: true,
                        q: 0x40,
                        from: `system.adapter.${this.namespace}`,
                    });

                    if (state) {
                        state.ts = now;
                        state.from = `system.adapter.${this.namespace}`;
                        this.pushHistory(task.id, state as IobDataEntry);
                    }
                    setImmediate(() => this.processStartValues());
                });
            } else {
                this.pushHistory(task.id, {
                    val: null,
                    ts: task.now || Date.now(),
                    ack: true,
                    q: 0x40,
                    from: `system.adapter.${this.namespace}`,
                });

                setImmediate(() => this.processStartValues());
            }
        }
    }

    writeNulls(id?: string, now?: number): void {
        if (!id) {
            now = Date.now();
            for (const _id in this.history) {
                // whatever was remembered goes on without an interruption
                if (Object.prototype.hasOwnProperty.call(this.history, _id) && !this.history[_id].remembered) {
                    this.writeNulls(_id, now);
                }
            }
        } else {
            now ||= Date.now();
            this.tasksStart.push({ id, now });
            if (this.tasksStart.length === 1) {
                this.processStartValues();
            }
            if (this.history[id].config?.changesOnly && (this.history[id].config.changesRelogInterval as number) > 0) {
                if (this.history[id].relogTimeout) {
                    clearTimeout(this.history[id].relogTimeout);
                }
                this.history[id].relogTimeout = setTimeout(
                    _id => this.reLogHelper(_id),
                    (this.history[id].config.changesRelogInterval as number) * 500 * Math.random() +
                        (this.history[id].config.changesRelogInterval as number) * 500,
                    id,
                );
            }
        }
    }

    async main(): Promise<void> {
        //start
        // set default history if not yet set
        const systemConfig = await this.getForeignObjectAsync('system.config');
        if (systemConfig && !systemConfig.common?.defaultHistory && getPair(this)?.role !== 'slave') {
            systemConfig.common.defaultHistory = this.namespace;
            try {
                await this.setForeignObject('system.config', systemConfig);
                this.log.info(`Set default history instance to "${this.namespace}"`);
            } catch (err) {
                this.log.error(`Cannot set default history instance: ${err}`);
            }
        }

        if (this.config.writeNulls === undefined) {
            this.config.writeNulls = true;
        }

        this.config.retention = parseInt(this.config.retention as string, 10) || 0;
        if (this.config.retention === -1) {
            // Custom timeframe
            this.config.retention = (parseInt(this.config.customRetentionDuration as string, 10) || 0) * 24 * 60 * 60;
        }

        if (this.config.changesRelogInterval !== null && this.config.changesRelogInterval !== undefined) {
            this.config.changesRelogInterval = parseInt(this.config.changesRelogInterval as string, 10);
        } else {
            this.config.changesRelogInterval = 0;
        }

        if (this.config.changesMinDelta !== null && this.config.changesMinDelta !== undefined) {
            this.config.changesMinDelta = parseFloat(this.config.changesMinDelta.toString().replace(/,/g, '.'));
        } else {
            this.config.changesMinDelta = 0;
        }

        if (this.config.blockTime !== null && this.config.blockTime !== undefined) {
            this.config.blockTime = parseInt(this.config.blockTime as string, 10) || 0;
        } else {
            if (this.config.debounce !== null && this.config.debounce !== undefined) {
                this.config.debounce = parseInt(this.config.debounce as string, 10) || 0;
            } else {
                this.config.blockTime = 0;
            }
        }

        if (this.config.debounceTime !== null && this.config.debounceTime !== undefined) {
            this.config.debounceTime = parseInt(this.config.debounceTime as string, 10) || 0;
        } else {
            this.config.debounceTime = 0;
        }

        if (this.config.round !== null && this.config.round !== undefined && this.config.round !== '') {
            this.config.round = parseInt(this.config.round as string, 10);
            if (!isFinite(this.config.round) || this.config.round < 0) {
                this.config.round = null;
                this.log.info(`Invalid round value: ${this.config.round} - ignore, do not round values`);
            } else {
                this.config.round = Math.pow(10, this.config.round);
            }
        } else {
            this.config.round = null;
        }

        const isNew = !getDays(this.config.storeDir).length;
        try {
            // create directory
            if (!fs.existsSync(this.config.storeDir)) {
                fs.mkdirSync(this.config.storeDir);
            }
        } catch (err) {
            this.log.error(`Could not create Storage directory: ${err}`);
        }

        this.getObjectView('system', 'custom', {}, (err, doc) => {
            let count = 0;
            if (doc?.rows) {
                for (let i = 0, l = doc.rows.length; i < l; i++) {
                    if (doc.rows[i].value) {
                        let id = doc.rows[i].id;
                        const realId = id;
                        const customConfig = doc.rows[i].value[this.namespace];
                        if (customConfig?.aliasId) {
                            this.aliasMap[id] = doc.rows[i].value[this.namespace].aliasId;
                            this.log.debug(`Found Alias: ${id} --> ${this.aliasMap[id]}`);
                            id = this.aliasMap[id];
                        }

                        if (customConfig && typeof customConfig === 'object' && customConfig.enabled) {
                            count++;
                            this.log.info(`enabled logging of ${id} (Count=${count}), Alias=${id !== realId}`);
                            this.parseStateConfig(customConfig);

                            this.history[id] = { config: customConfig } as HistoryStateStore;
                            this.history[id].realId = realId;
                            this.history[id].list ||= [];

                            // Without this, the timed relog starts only with the first update of the state, or with
                            // writeNulls, and a rarely updated state gets no values at all until then
                            if (customConfig.changesOnly && (customConfig.changesRelogInterval as number) > 0) {
                                this.history[id].relogTimeout = setTimeout(
                                    _id => this.reLogHelper(_id),
                                    (customConfig.changesRelogInterval as number) * 500 * Math.random() +
                                        (customConfig.changesRelogInterval as number) * 500,
                                    id,
                                );
                            }
                        }
                    }
                }
            }
            if (count < 20) {
                for (const _id in this.history) {
                    if (Object.prototype.hasOwnProperty.call(this.history, _id)) {
                        this.subscribeForeignStates(this.history[_id].realId);
                    }
                }
            } else {
                this.subscribeAll = true;
                this.subscribeForeignStates('*');
            }

            const remembered = (!this.isOwnDirectory && getPair(this)?.takeChanges?.()) || {};
            for (const id in this.history) {
                const changes = remembered[this.history[id].realId];
                if (changes) {
                    this.history[id].remembered = changes;
                }
            }
            this.storingRemembered = this.storeAllRemembered().finally(() => (this.storingRemembered = null));

            if (this.config.writeNulls) {
                this.writeNulls();
            }

            if (this.isOwnDirectory) {
                getPair(this)?.syncRecords?.(
                    new HistoryRecordStore({
                        storeDir: this.config.storeDir,
                        isNew,
                        getBuffers: () => this.history,
                        process: change => this.applyChange(change),
                        log: this.log,
                    }),
                );
            }

            // store all buffered data every 10 minutes to not lose the data
            this.bufferChecker = setInterval(() => this.storeCached(), STORE_INTERVAL);
        });

        this.subscribeForeignObjects('*');
    }

    /** Store everything this host has remembered as the slave of a redundant pair, and the former master had not stored */
    async storeAllRemembered(): Promise<void> {
        const ids = Object.keys(this.history).filter(id => this.history[id].remembered);
        for (const id of ids) {
            // reading the files takes some time, and new values arrive meanwhile
            await new Promise(resolve => setImmediate(resolve));
            this.storeRemembered(id);
        }
        if (ids.length) {
            // what this host has remembered should not stay in the memory of a single host any longer
            this.storeCached();
            this.log.info(`Continued ${ids.length} datapoints of the former master of the redundant pair`);
        }
    }

    /**
     * Store the changes of a datapoint that were remembered, and are not in the files yet
     *
     * @param id the datapoint
     */
    storeRemembered(id: string): void {
        const entry = this.history[id];
        const { remembered } = entry;
        if (!remembered) {
            return;
        }
        delete entry.remembered;
        const now = Date.now();
        const stored = this.getLastStored(id, remembered.since, now);
        const { before, missing, gapEnd } = planReplay(remembered, stored?.ts ?? null, MAX_MISSING_TIME, now);
        const from = `system.adapter.${this.namespace}`;
        const isEnded = stored?.val === null && this.config.writeNulls;
        const isLost = gapEnd !== null && this.config.writeNulls;

        if (isEnded) {
            // the former master has ended properly, or the last value was null
            entry.state = { ...stored };
            entry.lastLogTime = stored.ts;
        } else if (before) {
            entry.state = { ...before } as IobDataEntry;
            entry.lastLogTime = before.ts;
        }
        if (isLost) {
            const nullValue = { val: null, ts: gapEnd, lc: gapEnd, ack: true, q: 0x40, from };
            this.pushHistory(id, nullValue);
        }

        // The time between the changes is known, so nothing has to wait for it. Only the last one may still be unstable
        const { debounceTime } = entry.config;
        const states = debounceTime ? removeUnstable(missing, debounceTime as number) : missing;
        const last = states.pop();
        entry.config.debounceTime = 0;
        states.forEach(state => this.pushHistory(id, state as IobDataEntry));
        entry.config.debounceTime = debounceTime;
        if (last) {
            this.pushHistory(id, last as IobDataEntry);
        } else if ((isEnded || isLost) && !this.finished) {
            // Nothing has changed since then, so the value is still the same. Without it the null would last until the
            // next change
            void this.getForeignState(entry.realId, (_err, state) => {
                if (state && state.val !== null && this.history[id] === entry && (entry.lastLogTime ?? 0) <= now) {
                    const current = { ...state, ts: now, from } as IobDataEntry;
                    entry.state = { ...current };
                    entry.lastLogTime = now;
                    this.pushHelper(id, current);
                }
            });
        }
    }

    /**
     * Get the last value of a datapoint in the files
     *
     * @param id the datapoint
     * @param start only values of this day or later are interesting
     * @param end the last value may not be later
     */
    getLastStored(id: string, start: number, end: number): IobDataEntry | null {
        // the one before midnight can be in the file of yesterday
        for (const day of new Set([ts2day(end), ts2day(start)])) {
            const file = getFilenameForID(this.config.storeDir, day, id);
            if (!fs.existsSync(file)) {
                continue;
            }
            try {
                const entries = JSON.parse(fs.readFileSync(file, 'utf8')) as (IobDataEntry | null)[];
                const last = entries.reduce(
                    (best, item) => (item && item.ts <= end && item.ts >= (best?.ts ?? 0) ? item : best),
                    null,
                );
                if (last) {
                    return last;
                }
            } catch (e) {
                this.log.error(`Cannot read file ${file}: ${e}`);
            }
        }
        return null;
    }

    pushHistory(id: string, state: IobDataEntry, timerRelog?: boolean): void {
        if (timerRelog === undefined) {
            timerRelog = false;
        }
        // Push into history
        if (this.history[id]) {
            const settings = this.history[id].config;

            if (!settings || !state) {
                return;
            }

            if (state && state.val === undefined) {
                return this.log.warn(`state value undefined received for ${id} which is not allowed. Ignoring.`);
            }

            if (typeof state.val === 'string') {
                if (isFinite(state.val)) {
                    state.val = parseFloat(state.val);
                }
            }

            if (settings.enableDebugLogs) {
                this.log.debug(
                    `new value received for ${id}, new-value=${state.val}, ts=${state.ts}, relog=${timerRelog}`,
                );
            }

            let ignoreDebounce = false;

            if (!timerRelog) {
                const valueUnstable = !!this.history[id].timeout;
                // When a debounce timer runs and the value is the same as the last one, ignore it
                if (this.history[id].timeout && state.ts !== state.lc) {
                    settings.enableDebugLogs &&
                        this.log.debug(
                            `value not changed debounce ${id}, value=${state.val}, ts=${state.ts}, debounce timer keeps running`,
                        );
                    return;
                } else if (this.history[id].timeout) {
                    // if value changed, clear timer
                    settings.enableDebugLogs &&
                        this.log.debug(
                            `value changed during debounce time ${id}, value=${state.val}, ts=${state.ts}, debounce timer restarted`,
                        );
                    clearTimeout(this.history[id].timeout);
                    this.history[id].timeout = null;
                }

                if (
                    !valueUnstable &&
                    settings.blockTime &&
                    this.history[id].state &&
                    this.history[id].state.ts + (settings.blockTime as number) > state.ts
                ) {
                    settings.enableDebugLogs &&
                        this.log.debug(
                            `value ignored blockTime ${id}, value=${state.val}, ts=${state.ts}, lastState.ts=${this.history[id].state.ts}, blockTime=${settings.blockTime}`,
                        );
                    return;
                }

                if (settings.ignoreZero && (state.val === undefined || state.val === null || state.val === 0)) {
                    if (settings.enableDebugLogs) {
                        this.log.debug(
                            `value ignore because zero or null ${id}, new-value=${state.val}, ts=${state.ts}`,
                        );
                    }
                    return;
                } else if (
                    typeof settings.ignoreBelowNumber === 'number' &&
                    typeof state.val === 'number' &&
                    state.val < settings.ignoreBelowNumber
                ) {
                    settings.enableDebugLogs &&
                        this.log.debug(
                            `value ignored because below ${settings.ignoreBelowNumber} for ${id}, new-value=${state.val}, ts=${state.ts}`,
                        );
                    return;
                }
                if (
                    typeof settings.ignoreAboveNumber === 'number' &&
                    typeof state.val === 'number' &&
                    state.val > settings.ignoreAboveNumber
                ) {
                    settings.enableDebugLogs &&
                        this.log.debug(
                            `value ignored because above ${settings.ignoreAboveNumber} for ${id}, new-value=${state.val}, ts=${state.ts}`,
                        );
                    return;
                }

                if (this.history[id].state && settings.changesOnly) {
                    if (settings.changesRelogInterval === 0) {
                        if ((this.history[id].state.val !== null || state.val === null) && state.ts !== state.lc) {
                            // remember new timestamp
                            if (!valueUnstable && !settings.disableSkippedValueLogging) {
                                this.history[id].skipped = state;
                            }
                            settings.enableDebugLogs &&
                                this.log.debug(
                                    `value not changed ${id}, last-value=${this.history[id].state.val}, new-value=${state.val}, ts=${state.ts}`,
                                );
                            return;
                        }
                    } else if (this.history[id].lastLogTime) {
                        if (
                            (this.history[id].state.val !== null || state.val === null) &&
                            state.ts !== state.lc &&
                            Math.abs(this.history[id].lastLogTime - state.ts) <
                                (settings.changesRelogInterval as number) * 1000
                        ) {
                            // remember new timestamp
                            if (!valueUnstable && !settings.disableSkippedValueLogging) {
                                this.history[id].skipped = state;
                            }
                            if (settings.enableDebugLogs) {
                                this.log.debug(
                                    `value not changed ${id}, last-value=${this.history[id].state.val}, new-value=${state.val}, ts=${state.ts}`,
                                );
                            }
                            return;
                        }
                        if (state.ts !== state.lc) {
                            if (settings.enableDebugLogs) {
                                this.log.debug(
                                    `value-not-changed-relog ${id}, value=${state.val}, lastLogTime=${this.history[id].lastLogTime}, ts=${state.ts}`,
                                );
                            }
                            ignoreDebounce = true;
                        }
                    }
                    if (typeof state.val === 'number') {
                        if (
                            this.history[id].state.val !== null &&
                            settings.changesMinDelta !== 0 &&
                            Math.abs(this.history[id].state.val - state.val) < (settings.changesMinDelta as number)
                        ) {
                            if (!valueUnstable && !settings.disableSkippedValueLogging) {
                                this.history[id].skipped = state;
                            }
                            settings.enableDebugLogs &&
                                this.log.debug(
                                    `Min-Delta not reached ${id}, last-value=${this.history[id].state.val}, new-value=${state.val}, ts=${state.ts}`,
                                );
                            return;
                        } else if (settings.changesMinDelta !== 0) {
                            settings.enableDebugLogs &&
                                this.log.debug(
                                    `Min-Delta reached ${id}, last-value=${this.history[id].state.val}, new-value=${state.val}, ts=${state.ts}`,
                                );
                        }
                    } else {
                        settings.enableDebugLogs &&
                            this.log.debug(
                                `Min-Delta ignored because no number ${id}, last-value=${this.history[id].state.val}, new-value=${state.val}, ts=${state.ts}`,
                            );
                    }
                }
            }

            if (this.history[id].relogTimeout) {
                clearTimeout(this.history[id].relogTimeout);
                this.history[id].relogTimeout = null;
            }

            if (timerRelog) {
                state = Object.assign({}, state);
                state.ts = Date.now();
                state.from = `system.adapter.${this.namespace}`;
                settings.enableDebugLogs &&
                    this.log.debug(
                        `timed-relog ${id}, value=${state.val}, lastLogTime=${this.history[id].lastLogTime}, ts=${state.ts}`,
                    );
                ignoreDebounce = true;
            } else {
                if (settings.changesOnly && this.history[id].skipped) {
                    settings.enableDebugLogs &&
                        this.log.debug(
                            `Skipped value logged ${id}, value=${this.history[id].skipped.val}, ts=${this.history[id].skipped.ts}`,
                        );
                    this.pushHelper(id, this.history[id].skipped);
                    this.history[id].skipped = null;
                }
                if (
                    this.history[id].state &&
                    ((this.history[id].state.val === null && state.val !== null) ||
                        (this.history[id].state.val !== null && state.val === null))
                ) {
                    ignoreDebounce = true;
                } else if (!this.history[id].state && state.val === null) {
                    ignoreDebounce = true;
                }
            }
            if (settings.debounceTime && !ignoreDebounce && !timerRelog) {
                // Discard changes in de-bounce time to store last stable value
                this.history[id].timeout && clearTimeout(this.history[id].timeout);
                this.history[id].timeout = setTimeout(
                    (id, state) => {
                        this.history[id].timeout = null;
                        this.history[id].state = state;
                        this.history[id].lastLogTime = state.ts;
                        settings.enableDebugLogs &&
                            this.log.debug(
                                `Value logged ${id}, value=${this.history[id].state.val}, ts=${this.history[id].state.ts}`,
                            );
                        this.pushHelper(id);
                        if (settings.changesOnly && (settings.changesRelogInterval as number) > 0) {
                            this.history[id].relogTimeout = setTimeout(
                                _id => this.reLogHelper(_id),
                                (settings.changesRelogInterval as number) * 1000,
                                id,
                            );
                        }
                    },
                    settings.debounceTime as number,
                    id,
                    state,
                );
            } else {
                if (!timerRelog) {
                    this.history[id].state = state;
                }
                this.history[id].lastLogTime = state.ts;

                if (settings.enableDebugLogs) {
                    this.log.debug(
                        `Value logged ${id}, value=${this.history[id].state?.val}, ts=${this.history[id].state?.ts}`,
                    );
                }
                this.pushHelper(id, state);
                if (settings.changesOnly && (settings.changesRelogInterval as number) > 0) {
                    this.history[id].relogTimeout = setTimeout(
                        _id => this.reLogHelper(_id),
                        (settings.changesRelogInterval as number) * 1000,
                        id,
                    );
                }
            }
        }
    }

    reLogHelper(_id: string): void {
        if (!this.history[_id]) {
            this.log.info(`non-existing id ${_id}`);
            return;
        }

        this.history[_id].relogTimeout = null;

        if (this.history[_id].skipped) {
            this.pushHistory(_id, this.history[_id].skipped, true);
        } else if (this.history[_id].state) {
            this.pushHistory(_id, this.history[_id].state, true);
        } else {
            void this.getForeignState(this.history[_id].realId, (err, state) => {
                if (err) {
                    this.log.info(`init timed Relog: can not get State for ${_id} : ${err}`);
                } else if (!state) {
                    this.log.info(
                        `init timed Relog: disable relog because state not set so far ${_id}: ${JSON.stringify(state)}`,
                    );
                } else if (this.history[_id]) {
                    this.log.debug(
                        `init timed Relog: getState ${_id}:  Value=${state.val}, ack=${state.ack}, ts=${state.ts}, lc=${state.lc}`,
                    );
                    this.history[_id].state = state as IobDataEntry;
                    this.pushHistory(_id, this.history[_id].state, true);
                }
            });
        }
    }

    pushHelper(_id: string, state?: IobDataEntry): void {
        if (!this.history[_id] || (!this.history[_id].state && !state)) {
            return;
        }
        state ||= this.history[_id].state!;

        // if it was not deleted in this time
        this.history[_id].list ||= [];

        if (typeof state.val === 'string') {
            if (isFinite(state.val)) {
                state.val = parseFloat(state.val);
            } else if (state.val === 'true') {
                // @ts-expect-error allow boolean to be stored
                state.val = true;
            } else if (state.val === 'false') {
                // @ts-expect-error allow boolean to be stored
                state.val = false;
            }
        }
        if (state.lc !== undefined) {
            delete state.lc;
        }
        if (!this.config.storeAck && state.ack !== undefined) {
            delete state.ack;
        } else {
            state.ack = state.ack ? 1 : 0;
        }
        if (!this.config.storeFrom && state.from !== undefined) {
            delete state.from;
        }

        this.history[_id].list.push(state);

        const _settings = (this.history[_id] && this.history[_id].config) || {};
        const maxLength =
            _settings.maxLength !== undefined
                ? (_settings.maxLength as number)
                : parseInt(this.config.maxLength as string, 10) || 960;
        if (_settings && this.history[_id].list.length > maxLength) {
            if (_settings.enableDebugLogs) {
                this.log.debug(`moving ${this.history[_id].list.length} entries from ${_id} to file`);
            }
            this.appendFile(_id, this.history[_id].list);
        }
    }

    checkRetention(id: string): void {
        if (this.history[id]?.config?.retention) {
            const d = new Date();
            const dt = d.getTime();
            // check every 6 hours
            if (!this.history[id].lastCheck || dt - this.history[id].lastCheck >= 21600000 /* 6 hours */) {
                this.history[id].lastCheck = dt;
                // get list of directories
                const dayList = this.getDirectories(this.config.storeDir).sort((a, b) => a.localeCompare(b));
                // calculate date
                d.setSeconds(-(this.history[id].config.retention as number));

                const day = ts2day(d.getTime());

                for (let i = 0; i < dayList.length; i++) {
                    if (dayList[i] < day) {
                        const file = getFilenameForID(this.config.storeDir, dayList[i], id);
                        if (fs.existsSync(file)) {
                            this.log.info(`Delete old history "${file}"`);
                            try {
                                fs.unlinkSync(file);
                            } catch (ex) {
                                this.log.error(`Cannot delete file "${file}": ${ex}`);
                            }
                            let files;
                            try {
                                files = fs.readdirSync(this.config.storeDir + dayList[i]);
                            } catch {
                                files = [];
                            }
                            if (!files.length) {
                                this.log.info(`Delete old history dir "${this.config.storeDir}${dayList[i]}"`);
                                try {
                                    fs.rmdirSync(this.config.storeDir + dayList[i]);
                                } catch (ex) {
                                    this.log.error(
                                        `Cannot delete directory "${this.config.storeDir}${dayList[i]}": ${ex}`,
                                    );
                                }
                            }
                        }
                    } else {
                        break;
                    }
                }
            }
        }
    }

    appendFile(id: string, states: IobDataEntry[]): void {
        const day = ts2day(states[states.length - 1].ts);

        const file = getFilenameForID(this.config.storeDir, day, id);
        let data: IobDataEntry[];

        let i;
        for (i = states.length - 1; i >= 0; i--) {
            if (!states[i]) {
                continue;
            }
            if (ts2day(states[i].ts) !== day) {
                break;
            }
        }

        data = states.splice(i - states.length + 1);

        if (fs.existsSync(file)) {
            try {
                data = JSON.parse(fs.readFileSync(file, 'utf8')).concat(data);
            } catch (err) {
                this.log.error(`Cannot read file ${file}: ${err}`);
            }
        }

        try {
            // create directory
            if (!fs.existsSync(this.config.storeDir + day)) {
                fs.mkdirSync(this.config.storeDir + day);
            }
            writeEntries(file, data);
        } catch (ex) {
            this.log.error(`Cannot store file ${file}: ${ex}`);
        }

        if (states.length) {
            this.appendFile(id, states);
        }

        this.checkRetention(id);
    }

    getOneCachedData(id: string, options: InternalHistoryOptions, cache: IobDataEntry[], addId?: boolean): void {
        addId ||= options.addId;

        if (this.history[id]) {
            const res = this.history[id].list;
            // todo can be optimized
            if (res) {
                let iProblemCount = 0;
                let vLast = null;
                for (let i = res.length - 1; i >= 0; i--) {
                    if (!res[i]) {
                        iProblemCount++;
                        continue;
                    }
                    const resEntry = Object.assign({}, res[i]);
                    if (typeof resEntry.val === 'number' && isFinite(resEntry.val) && options.round) {
                        resEntry.val = Math.round(resEntry.val * options.round) / options.round;
                    }
                    if (options.ack) {
                        resEntry.ack = !!resEntry.ack;
                    }
                    if (addId) {
                        resEntry.id = id;
                    }
                    if (options.start && resEntry.ts < options.start) {
                        // add one before start
                        cache.unshift(resEntry);
                        break;
                    } else if (resEntry.ts > options.end!) {
                        // add one after end
                        vLast = resEntry;
                        continue;
                    }

                    if (vLast) {
                        cache.unshift(vLast);
                        vLast = null;
                    }

                    cache.unshift(resEntry);

                    if (
                        options.returnNewestEntries &&
                        cache.length >= (options.count as number) &&
                        (options.aggregate === 'onchange' ||
                            (options.aggregate as any) === '' ||
                            options.aggregate === 'none')
                    ) {
                        break;
                    }
                }

                iProblemCount &&
                    this.log.warn(`getOneCachedData: got null states ${iProblemCount} times for ${options.id}`);

                this.log.debug(`getOneCachedData: got ${res.length} datapoints for ${options.id}`);
            } else {
                this.log.debug(`getOneCachedData: datapoints for ${options.id} do not yet exist`);
            }
        }
    }

    getCachedData(options: InternalHistoryOptions, callback: (cache: IobDataEntry[], isFull: boolean) => void): void {
        const cache: IobDataEntry[] = [];

        if (options.id && options.id !== '*') {
            this.getOneCachedData(options.id, options, cache);
        } else {
            for (const id in this.history) {
                if (Object.prototype.hasOwnProperty.call(this.history, id)) {
                    this.getOneCachedData(id, options, cache, true);
                }
            }
        }

        options.length = cache.length;
        callback(cache, !!options.returnNewestEntries && cache.length >= options.count!);
    }

    getOneFileData(
        dayList: string[],
        dayStart: number,
        dayEnd: number,
        id: string,
        options: InternalHistoryOptions,
        data: IobDataEntry[],
        addId?: boolean,
    ): void {
        addId ||= options.addId;

        if (options.logDebug) {
            this.log.debug(`getOneFileData: ${dayStart} -> ${dayEnd} for ${id}`);
        }

        // The files are read in the same direction as the day list: the newest entries first, if
        // returnNewestEntries is set, otherwise the oldest entries first. So if the reading stops after
        // "count" entries, the requested end of the time range is delivered.
        const newestFirst = !!options.returnNewestEntries;
        const limited =
            newestFirst ||
            options.aggregate === 'onchange' ||
            (options.aggregate as string) === '' ||
            options.aggregate === 'none';
        // number of entries inside the requested time range
        let found = 0;
        // the nearest entry outside the time range (before start or after end). It is needed for the borders
        let outside: IobDataEntry | null = null;
        let finished = false;

        // get all files in directory
        for (let i = 0; i < dayList.length && !finished; i++) {
            const day = parseInt(dayList[i], 10);
            if (!isNaN(day) && day >= dayStart && day <= dayEnd) {
                const file = getFilenameForID(options.path, day, id);
                const tsCheck = new Date(Math.floor(day / 10000), 0, 1).getTime();

                if (options.logDebug) {
                    this.log.debug(`handleFileData: ${day} -> ${file}`);
                }
                try {
                    if (fs.existsSync(file)) {
                        try {
                            // skip broken entries, e.g., null in the array
                            const _data: IobDataEntry[] = (
                                JSON.parse(fs.readFileSync(file, 'utf-8')) as IobDataEntry[]
                            ).filter(item => item && typeof item === 'object');
                            // if a ts in seconds is in then convert on the fly
                            for (const item of _data) {
                                if (item.ts && item.ts < tsCheck) {
                                    item.ts *= 1000;
                                }
                            }
                            _data.sort(newestFirst ? sortByTsDesc : sortByTs);

                            for (const item of _data) {
                                if (typeof item.val === 'number' && isFinite(item.val) && options.round) {
                                    item.val = Math.round(item.val * options.round) / options.round;
                                }
                                if (options.ack) {
                                    item.ack = !!item.ack;
                                }
                                if (addId) {
                                    item.id = id;
                                }

                                const beforeStart = !!options.start && item.ts < options.start;
                                const afterEnd = item.ts > options.end!;
                                // entries that are outside the range on the side where the reading begins
                                if (newestFirst ? afterEnd : beforeStart) {
                                    outside = item;
                                    continue;
                                }
                                if (outside) {
                                    data.push(outside);
                                    outside = null;
                                }
                                data.push(item);

                                // the first entry outside the range on the side where the reading ends is the last one
                                if (newestFirst ? beforeStart : afterEnd) {
                                    finished = true;
                                    break;
                                }
                                found++;
                                if (limited && found >= options.count!) {
                                    finished = true;
                                    break;
                                }
                            }
                        } catch (e) {
                            console.log(`Cannot parse file ${file}: ${e.message}`);
                        }
                    }
                } catch (e) {
                    console.log(`Cannot read file ${file}: ${e.message}`);
                }
            }
        }

        // no entry inside the range followed in the files, but the entry is still needed for the border values
        if (outside) {
            data.push(outside);
        }
    }

    getFileData(options: InternalHistoryOptions, callback: (fileData: IobDataEntry[]) => void): void {
        const dayStart = options.start ? parseInt(ts2day(options.start), 10) : 0;
        const dayEnd = parseInt(ts2day(options.end!), 10);
        const fileData: IobDataEntry[] = [];

        // get list of directories
        let dayList = this.getDirectories(options.path);
        if (options.returnNewestEntries) {
            dayList = dayList.sort((a, b) => b.localeCompare(a));
        } else {
            dayList = dayList.sort((a, b) => a.localeCompare(b));
        }

        if (options.id && options.id !== '*') {
            this.getOneFileData(dayList, dayStart, dayEnd, options.id, options, fileData);
        } else {
            for (const id in this.history) {
                if (Object.prototype.hasOwnProperty.call(this.history, id)) {
                    this.getOneFileData(dayList, dayStart, dayEnd, id, options, fileData, true);
                }
            }
        }

        callback(fileData);
    }

    applyOptions(data: IobDataEntry[], options: InternalHistoryOptions): IobDataEntry[] {
        data.forEach(item => {
            if (!options.ack && item.ack !== undefined) {
                delete item.ack;
            }
            if (!options.from && item.from !== undefined) {
                delete item.from;
            }
            if (!options.q && item.q !== undefined) {
                delete item.q;
            }
            if (!options.addId && item.id !== undefined) {
                delete item.id;
            }
            if (!options.user && item.user !== undefined) {
                delete item.user;
            }
            if (!options.comment && item.c !== undefined) {
                delete item.c;
            }
        });

        return data;
    }

    handleGetHistory(msg: ioBroker.Message): void {
        const startTime = Date.now();

        if (!msg.message?.options) {
            return this.sendTo(
                msg.from,
                msg.command,
                {
                    error: 'Invalid call. No options for getHistory provided',
                },
                msg.callback,
            );
        }

        const options: InternalHistoryOptions = {
            id: msg.message.id ? msg.message.id : null,
            path: this.config.storeDir,
            start: msg.message.options.start,
            end: msg.message.options.end || new Date().getTime() + 5000000,
            step: parseInt(msg.message.options.step, 10) || undefined,
            count: parseInt(msg.message.options.count, 10),
            from: msg.message.options.from || false,
            ack: msg.message.options.ack || false,
            q: msg.message.options.q || false,
            ignoreNull: msg.message.options.ignoreNull,
            aggregate: msg.message.options.aggregate || 'average', // One of: max, min, average, total
            limit:
                parseInt(msg.message.options.limit, 10) ||
                parseInt(msg.message.options.count, 10) ||
                (this.config.limit as number) ||
                2000,
            addId: msg.message.options.addId || false,
            sessionId: msg.message.options.sessionId,
            returnNewestEntries: msg.message.options.returnNewestEntries || false,
            percentile:
                msg.message.options.aggregate === 'percentile'
                    ? parseInt(msg.message.options.percentile as string, 10) || 50
                    : undefined,
            quantile:
                msg.message.options.aggregate === 'quantile'
                    ? parseFloat(msg.message.options.quantile) || 0.5
                    : undefined,
            integralUnit:
                msg.message.options.aggregate === 'integral'
                    ? parseInt(msg.message.options.integralUnit, 10) || 60
                    : undefined,
            integralInterpolation:
                msg.message.options.aggregate === 'integral'
                    ? msg.message.options.integralInterpolation || 'none'
                    : null,
            removeBorderValues: msg.message.options.removeBorderValues || false,
            logId: `${msg.message.id ? msg.message.id : 'all'}${Date.now()}${Math.random()}`,
        };

        this.log.debug(`${options.logId} getHistory message: ${JSON.stringify(msg.message)}`);

        if (!options.count || isNaN(options.count)) {
            if (options.aggregate === 'none' || options.aggregate === 'onchange') {
                options.count = options.limit;
            } else {
                options.count = 500;
            }
        }

        if (
            msg.message.options.round !== null &&
            msg.message.options.round !== undefined &&
            msg.message.options.round !== ''
        ) {
            msg.message.options.round = parseInt(msg.message.options.round, 10);
            if (!isFinite(msg.message.options.round) || msg.message.options.round < 0) {
                options.round = this.config.round as number;
            } else {
                options.round = Math.pow(10, parseInt(msg.message.options.round, 10));
            }
        } else {
            options.round = this.config.round as number;
        }

        try {
            if (options.start && typeof options.start !== 'number') {
                options.start = new Date(options.start).getTime();
            }
        } catch {
            return this.sendTo(
                msg.from,
                msg.command,
                {
                    error: `Invalid call. Start date ${JSON.stringify(options.start)} is not a valid date`,
                },
                msg.callback,
            );
        }

        try {
            if (options.end && typeof options.end !== 'number') {
                options.end = new Date(options.end).getTime();
            }
        } catch {
            return this.sendTo(
                msg.from,
                msg.command,
                {
                    error: `Invalid call. End date ${JSON.stringify(options.end)} is not a valid date`,
                },
                msg.callback,
            );
        }

        // The client can send the borders of the intervals itself, e.g. the local days of a chart: a fixed step does
        // not fit a day with 23 or 25 hours. The cache and the files must then be read for exactly the range they
        // cover. This must happen here and not in the forked process, as that one asks for the cache before it
        // initializes the aggregation.
        const intervalBorders = parseIntervalBorders(msg.message.options.intervalBorders, options.limit);
        if (intervalBorders) {
            options.intervalBorders = intervalBorders;
            options.start = intervalBorders[0];
            options.end = intervalBorders[intervalBorders.length - 1];
        }

        if (!options.start && options.count) {
            options.returnNewestEntries = true;
        }

        if (options.id && this.aliasMap[options.id]) {
            options.id = this.aliasMap[options.id];
        }

        if (options.start! > options.end!) {
            const _end = options.end;
            options.end = options.start;
            options.start = _end;
        }

        if (!options.start && !options.count) {
            options.start = Date.now() - 86400000; // - 1 day
        }

        if (
            options.aggregate === 'percentile' &&
            (typeof options.percentile !== 'number' || options.percentile < 0 || options.percentile > 100)
        ) {
            this.log.error(`Invalid percentile value: ${options.percentile}, use 50 as default`);
            options.percentile = 50;
        }

        if (
            options.aggregate === 'quantile' &&
            (typeof options.quantile !== 'number' || options.quantile < 0 || options.quantile > 1)
        ) {
            this.log.error(`Invalid quantile value: ${options.quantile}, use 0.5 as default`);
            options.quantile = 0.5;
        }

        if (
            options.aggregate === 'integral' &&
            (typeof options.integralUnit !== 'number' || options.integralUnit <= 0)
        ) {
            this.log.error(`Invalid integralUnit value: ${options.integralUnit}, use 60s as default`);
            options.integralUnit = 60;
        }

        this.history[options.id] ||= {} as HistoryStateStore;
        const logDebug = (options.logDebug = !!(
            this.history[options.id]?.config?.enableDebugLogs || this.config.enableDebugLogs
        ));

        // include nulls and replace them with last value
        // @ts-expect-error assume it could be a string
        if (options.ignoreNull === 'true') {
            options.ignoreNull = true;
        }
        // include nulls
        // @ts-expect-error assume it could be a string
        if (options.ignoreNull === 'false') {
            options.ignoreNull = false;
        }
        // include nulls and replace them with 0
        // @ts-expect-error assume it could be a string
        if (options.ignoreNull === '0') {
            options.ignoreNull = 0;
        }
        if (options.ignoreNull !== true && options.ignoreNull !== false && options.ignoreNull !== 0) {
            options.ignoreNull = false;
        }

        if (logDebug) {
            this.log.debug(`${options.logId} getHistory options final: ${JSON.stringify(options)}`);
        }

        if (
            (!options.start && options.count) ||
            options.aggregate === 'onchange' ||
            // @ts-expect-error assume it could be an empty string
            options.aggregate === '' ||
            options.aggregate === 'none'
        ) {
            this.getCachedData(options, (cacheData, isFull) => {
                if (logDebug) {
                    this.log.debug(
                        `${options.logId} after getCachedData: length = ${cacheData.length}, isFull=${isFull}`,
                    );
                }

                cacheData = this.applyOptions(cacheData, options);

                // if all data read
                if (isFull && cacheData.length) {
                    cacheData = cacheData.sort(sortByTs);
                    if (options.count && cacheData.length > options.count && options.aggregate === 'none') {
                        cacheData.splice(0, cacheData.length - options.count);
                        logDebug && this.log.debug(`${options.logId} cut cacheData to ${options.count} values`);
                    }
                    this.log.debug(`${options.logId} Send: ${cacheData.length} values in: ${Date.now() - startTime}ms`);

                    this.sendTo(
                        msg.from,
                        msg.command,
                        {
                            result: cacheData,
                            step: null,
                            error: null,
                        },
                        msg.callback,
                    );
                } else {
                    const origCount = options.count;
                    if (options.returnNewestEntries) {
                        options.count! -= cacheData.length;
                    }
                    this.getFileData(options, fileData => {
                        if (logDebug) {
                            this.log.debug(
                                `${options.logId} after getFileData: cacheData.length = ${cacheData.length}, fileData.length = ${fileData.length}`,
                            );
                        }
                        options.count = origCount;
                        fileData = this.applyOptions(fileData, options);
                        cacheData = cacheData.concat(fileData);
                        cacheData = cacheData.sort(sortByTs);
                        options.result = cacheData;
                        if (
                            options.count &&
                            options.result.length > options.count &&
                            options.aggregate === 'none' &&
                            !options.returnNewestEntries
                        ) {
                            let cutPoint = 0;
                            if (options.start) {
                                for (let i = 0; i < options.result.length; i++) {
                                    if (options.result[i].ts >= options.start) {
                                        cutPoint = i;
                                        break;
                                    }
                                }
                            }
                            if (cutPoint > 0) {
                                options.result.splice(0, cutPoint);
                            }
                            // only cut: setting a bigger length would add empty entries, and beautify crashes on them
                            if (options.result.length > options.count) {
                                options.result.length = options.count;
                            }
                            if (logDebug) {
                                this.log.debug(`${options.logId} pre-cut data to ${options.count} oldest values`);
                            }
                        }
                        if (options.logDebug) {
                            options.log = this.log.debug;
                        }
                        beautify(options);

                        if (logDebug) {
                            this.log.debug(
                                `${options.logId} after beautify: options.result.length = ${options.result.length}`,
                            );
                        }

                        this.log.debug(
                            `${options.logId} Send: ${options.result.length} values in: ${Date.now() - startTime}ms`,
                        );

                        this.sendTo(
                            msg.from,
                            msg.command,
                            {
                                result: options.result,
                                step: null,
                                error: null,
                            },
                            msg.callback,
                        );
                    });
                }
            });
        } else {
            this.queueForkedGetHistory(msg, options, startTime);
        }
    }

    /** Maximal number of getHistory processes running at the same time. 0 = unlimited */
    getMaxParallelQueries(): number {
        const max = parseInt(this.config.maxParallelQueries as string, 10);
        return isNaN(max) || max < 0 ? 3 : max;
    }

    /** Starts the getHistory process at once, or puts it into the queue if too many processes are already running */
    queueForkedGetHistory(msg: ioBroker.Message, options: InternalHistoryOptions, startTime: number): void {
        const maxParallel = this.getMaxParallelQueries();
        if (!maxParallel || this.runningQueries.size < maxParallel) {
            this.runForkedGetHistory(msg, options, startTime);
            return;
        }

        this.queryQueue.push({ msg, options, startTime });
        this.log.debug(
            `${options.logId} ${this.runningQueries.size} getHistory requests are running, request queued (queue length: ${this.queryQueue.length})`,
        );

        const now = Date.now();
        if (now - this.lastQueueInfo > QUEUE_INFO_INTERVAL) {
            this.lastQueueInfo = now;
            this.log.info(
                `Maximum of ${maxParallel} parallel history queries reached. Further requests are queued and may take longer to complete (queue length: ${this.queryQueue.length})`,
            );
        }
    }

    /** Starts as many queued getHistory requests as allowed */
    processQueryQueue(): void {
        const maxParallel = this.getMaxParallelQueries();
        while (this.queryQueue.length && (!maxParallel || this.runningQueries.size < maxParallel)) {
            const task = this.queryQueue.shift()!;
            this.log.debug(
                `${task.options.logId} start queued getHistory request after ${Date.now() - task.startTime}ms`,
            );
            this.runForkedGetHistory(task.msg, task.options, task.startTime);
        }
    }

    runForkedGetHistory(msg: ioBroker.Message, options: InternalHistoryOptions, startTime: number): void {
        let responseSent = false;
        this.log.debug(`${options.logId} use parallel requests for getHistory`);

        let child: cp.ChildProcess;
        try {
            child = cp.fork(`${__dirname}/lib/getHistory.js`, [JSON.stringify(options)], {
                silent: false,
            });
        } catch (err) {
            this.log.info(`${options.logId} Can not use parallel requests: ${err.message}`);
            this.sendTo(msg.from, msg.command, { result: [], step: null, error: err.message }, msg.callback);
            this.processQueryQueue();
            return;
        }

        let gh: cp.ChildProcess | null = child;
        this.runningQueries.add(child);

        let ghTimeout: NodeJS.Timeout | null = setTimeout(() => {
            ghTimeout = null;
            try {
                gh?.kill('SIGINT');
            } catch (err) {
                this.log.error(err.message);
            }
            gh = null;
        }, 120000);

        // free the slot only when the process is really gone, so that the limit of parallel processes is kept
        let released = false;
        const release = (): void => {
            if (released) {
                return;
            }
            released = true;
            if (ghTimeout) {
                clearTimeout(ghTimeout);
                ghTimeout = null;
            }
            this.runningQueries.delete(child);
            this.processQueryQueue();
        };

        child.on('exit', (code, signal) => {
            gh = null;
            if (!responseSent) {
                responseSent = true;
                this.log.info(
                    `${options.logId} getHistory process terminated without response (code: ${code}, signal: ${signal})`,
                );
                this.sendTo(
                    msg.from,
                    msg.command,
                    {
                        result: [],
                        step: null,
                        error: 'getHistory process terminated without response',
                    },
                    msg.callback,
                );
            }
            release();
        });

        child.on('error', err => {
            gh = null;
            if (!responseSent) {
                this.log.info(`${options.logId} Error communicating to forked process: ${err.message}`);
                this.sendTo(
                    msg.from,
                    msg.command,
                    {
                        result: [],
                        step: null,
                        error: null,
                    },
                    msg.callback,
                );
            }
            responseSent = true;
            // if the process could not be started, no 'exit' event will come
            if (child.pid === undefined) {
                release();
            }
        });

        child.on('message', (rawData: unknown): void => {
            const getCacheCommand: [command: 'getCache', options: InternalHistoryOptions] = rawData as [
                command: 'getCache',
                options: InternalHistoryOptions,
            ];
            const resultCommand: [command: 'response', result: IobDataEntry[], overallLength: number, step: number] =
                rawData as [command: 'response', result: IobDataEntry[], overallLength: number, step: number];
            const debugCommand: [command: 'debug', ...string[]] = rawData as [command: 'debug', ...string[]];
            if (getCacheCommand[0] === 'getCache') {
                const settings = getCacheCommand[1];
                this.getCachedData(settings, cacheData => {
                    try {
                        gh?.send(['cacheData', cacheData]);
                    } catch (err) {
                        this.log.info(`${options.logId} Can not send data to forked process: ${err.message}`);
                    }
                });
            } else if (resultCommand[0] === 'response') {
                if (ghTimeout) {
                    clearTimeout(ghTimeout);
                    ghTimeout = null;
                }

                try {
                    gh?.send(['exit']);
                } catch (err) {
                    this.log.info(`${options.logId} Can not exit forked process: ${err.message}`);
                }
                gh = null;

                options.result = this.applyOptions(resultCommand[1], options);
                const overallLength = resultCommand[2];
                const step = resultCommand[3];
                if (options.result) {
                    !responseSent &&
                        this.log.debug(
                            `${options.logId} Send: ${options.result.length} of: ${overallLength} in: ${Date.now() - startTime}ms`,
                        );
                    !responseSent &&
                        this.sendTo(
                            msg.from,
                            msg.command,
                            {
                                result: options.result,
                                step: step,
                                error: null,
                            },
                            msg.callback,
                        );
                    responseSent = true;
                    options.result = undefined;
                } else {
                    if (!responseSent) {
                        this.log.info(`${options.logId} No Data`);
                        this.sendTo(
                            msg.from,
                            msg.command,
                            {
                                result: [],
                                step: null,
                                error: null,
                            },
                            msg.callback,
                        );
                        responseSent = true;
                    }
                }
            } else if (debugCommand[0] === 'debug') {
                let line = debugCommand.slice(1).join(', ');
                if (line.includes(options.logId)) {
                    line = line.replace(`${options.logId} `, '');
                }
                this.log.debug(`${options.logId} GetHistory fork: ${line}`);
            }
        });
    }

    getDirectories(path: string): string[] {
        if (!fs.existsSync(path)) {
            this.log.warn(`Data directory ${path} does not exist`);
            return [];
        }
        try {
            return fs.readdirSync(path).filter(file => {
                try {
                    return !file.startsWith('.') && fs.statSync(`${path}/${file}`).isDirectory();
                } catch {
                    // ignore entry
                    return false;
                }
            });
        } catch (err) {
            // ignore
            this.log.warn(`Error reading data directory ${path}: ${err}`);
            return [];
        }
    }

    update(id: string, state: ioBroker.State): boolean {
        // first try to find the value in not yet saved data
        let found = false;
        if (this.history[id]) {
            const res = this.history[id].list;
            if (res) {
                for (let i = res.length - 1; i >= 0; i--) {
                    if (res[i].ts === state.ts) {
                        if (state.val !== undefined) {
                            res[i].val = state.val as number | null;
                        }
                        if (state.q !== undefined && res[i].q !== undefined) {
                            res[i].q = state.q;
                        }
                        if (state.from !== undefined && res[i].from !== undefined) {
                            res[i].from = state.from;
                        }
                        if (state.ack !== undefined) {
                            res[i].ack = state.ack;
                        }
                        if (state.user !== undefined) {
                            res[i].user = state.user;
                        }
                        if (state.c !== undefined) {
                            res[i].c = state.c;
                        }
                        found = true;
                        break;
                    }
                }
            }
        }

        if (!found) {
            const dayStr = ts2day(state.ts);
            const day = parseInt(dayStr, 10);
            if (!isNaN(day)) {
                const file = getFilenameForID(this.config.storeDir, day, id);
                const tsCheck = new Date(Math.floor(day / 10000), 0, 1).getTime();

                if (fs.existsSync(file)) {
                    try {
                        const res: IobDataEntry[] = JSON.parse(fs.readFileSync(file, 'utf8'));

                        for (let i = 0; i < res.length; i++) {
                            // if a ts in seconds is in then convert on the fly
                            if (res[i].ts && res[i].ts < tsCheck) {
                                res[i].ts *= 1000;
                            }
                            if (res[i].ts === state.ts) {
                                if (state.val !== undefined) {
                                    res[i].val = state.val as number | null;
                                }
                                if (state.q !== undefined && res[i].q !== undefined) {
                                    res[i].q = state.q;
                                }
                                if (state.from !== undefined && res[i].from !== undefined) {
                                    res[i].from = state.from;
                                }
                                if (state.ack !== undefined) {
                                    res[i].ack = state.ack;
                                }
                                if (state.user !== undefined) {
                                    res[i].user = state.user;
                                }
                                if (state.c !== undefined) {
                                    res[i].c = state.c;
                                }
                                found = true;
                                break;
                            }
                        }
                        if (found) {
                            // save file
                            writeEntries(file, res);
                        }
                    } catch (error) {
                        this.log.error(`Cannot process file "${file}": ${error}`);
                    }
                }
            }
        }

        return found;
    }

    _delete(id: string, state: DeleteRange): boolean {
        // A missing or invalid time stamp fell through to "delete all" before: refuse it, whoever calls
        const problem = deleteRangeProblem(state);
        if (problem) {
            throw new Error(`Nothing deleted for ${id}: ${problem}`);
        }

        // first try to find the value in not yet saved data
        let found = false;
        // values of a range deleted in RAM: the files are searched anyway, but the answer must report them
        let deletedInRam = false;
        if (this.history[id]) {
            const res = this.history[id].list;
            if (res) {
                if (state.mode === 'all') {
                    this.history[id].list = [];
                } else {
                    for (let i = res.length - 1; i >= 0; i--) {
                        if (state.mode === 'range') {
                            if (res[i].ts >= state.start && res[i].ts <= state.end) {
                                res.splice(i, 1);
                                deletedInRam = true;
                            }
                        } else if (res[i].ts === state.ts) {
                            res.splice(i, 1);
                            found = true;
                            break;
                        }
                    }
                }
            }
        }

        if (!found) {
            const files = [];
            if (state.mode === 'one') {
                const dayStr = ts2day(state.ts);
                const day = parseInt(dayStr, 10);
                if (!isNaN(day)) {
                    const file = getFilenameForID(this.config.storeDir, day, id);

                    if (fs.existsSync(file)) {
                        files.push({ file, day });
                    }
                }
            } else {
                let dayStart;
                let dayEnd;
                if (state.mode === 'range') {
                    dayStart = parseInt(ts2day(state.start), 10);
                    dayEnd = parseInt(ts2day(state.end), 10);
                } else {
                    // delete all
                    dayStart = 0;
                    dayEnd = parseInt(ts2day(Date.now()), 10);
                }

                const dayList = this.getDirectories(this.config.storeDir).sort((a, b) => b.localeCompare(a));

                for (let i = 0; i < dayList.length; i++) {
                    const day = parseInt(dayList[i], 10);

                    if (!isNaN(day) && day >= dayStart && day <= dayEnd) {
                        const file = getFilenameForID(this.config.storeDir, dayList[i], id);
                        if (fs.existsSync(file)) {
                            files.push({ file, day });
                        }
                    }
                }
            }

            files.forEach(entry => {
                try {
                    const tsCheck = new Date(Math.floor(entry.day / 10000), 0, 1).getTime();
                    let res: IobDataEntry[] = JSON.parse(fs.readFileSync(entry.file, 'utf8')).sort(sortByTsDesc);

                    if (state.mode === 'all') {
                        res = [];
                        found = true;
                    } else {
                        for (let i = res.length - 1; i >= 0; i--) {
                            // if a ts in seconds is in then convert on the fly
                            if (res[i].ts && res[i].ts < tsCheck) {
                                res[i].ts *= 1000;
                            }
                            if (state.mode === 'range') {
                                if (res[i].ts >= state.start && res[i].ts <= state.end) {
                                    res.splice(i, 1);
                                    found = true;
                                }
                            } else if (res[i].ts === state.ts) {
                                res.splice(i, 1);
                                found = true;
                                break;
                            }
                        }
                    }

                    if (found) {
                        // save file
                        if (res.length) {
                            writeEntries(entry.file, res);
                        } else {
                            // delete file if no data
                            fs.unlinkSync(entry.file);
                        }
                    }
                } catch (error) {
                    this.log.error(`Cannot process file "${entry.file}": ${error}`);
                }
            });
        }

        return found || deletedInRam;
    }

    updateState(msg: ioBroker.Message): void {
        if (!msg.message) {
            this.log.error('updateState called with invalid data');
            return this.sendTo(msg.from, msg.command, { error: `Invalid call: ${JSON.stringify(msg)}` }, msg.callback);
        }

        let id;
        let success = true;
        if (Array.isArray(msg.message)) {
            this.log.debug(`updateState ${msg.message.length} items`);
            for (let i = 0; i < msg.message.length; i++) {
                id = this.aliasMap[msg.message[i].id] || msg.message[i].id;

                if (msg.message[i].state && typeof msg.message[i].state === 'object') {
                    this.update(id, msg.message[i].state);
                } else {
                    this.log.warn(`Invalid state for ${JSON.stringify(msg.message[i])}`);
                }
            }
        } else if (Array.isArray(msg.message.state)) {
            this.log.debug(`updateState ${msg.message.state.length} items`);
            id = this.aliasMap[msg.message.id] || msg.message.id;
            for (let j = 0; j < msg.message.state.length; j++) {
                if (msg.message.state[j] && typeof msg.message.state[j] === 'object') {
                    this.update(id, msg.message.state[j]);
                } else {
                    this.log.warn(`Invalid state for ${JSON.stringify(msg.message.state[j])}`);
                }
            }
        } else if (msg.message.id && msg.message.state && typeof msg.message.state === 'object') {
            this.log.debug('updateState 1 item');
            id = this.aliasMap[msg.message.id] || msg.message.id;
            success = this.update(id, msg.message.state);
        } else {
            this.log.error('updateState called with invalid data');
            return this.sendTo(msg.from, msg.command, { error: `Invalid call: ${JSON.stringify(msg)}` }, msg.callback);
        }

        this.sendTo(msg.from, msg.command, { success }, msg.callback);
    }

    deleteStateHistory(msg: ioBroker.Message): void {
        if (!msg.message) {
            this.log.error('deleteStateHistory called with invalid data');
            return this.sendTo(msg.from, msg.command, { error: `Invalid call: ${JSON.stringify(msg)}` }, msg.callback);
        }

        // Every entry is checked before anything is deleted. A missing or invalid `ts`, `start` or `end`
        // fell through to "delete every value of the datapoint" before.
        const { requests, errors } = parseDeleteRequests(msg.message, Date.now(), id => this.aliasMap[id] || id);
        if (errors.length) {
            const error = `${errors.join('; ')}. Nothing was deleted`;
            this.log.error(`${msg.command}: ${error}`);
            return this.sendTo(msg.from, msg.command, { success: false, error }, msg.callback);
        }

        // A single entry answers whether something was deleted (the data browser reports "not found"), a list
        // always answers success
        const single =
            !Array.isArray(msg.message) && !Array.isArray(msg.message.state) && !Array.isArray(msg.message.ts);
        this.log.debug(`deleteStateHistory ${requests.length} items`);
        let success = true;
        try {
            for (const request of requests) {
                const deleted = this._delete(request.id, request.range);
                if (single) {
                    success = deleted;
                }
            }
        } catch (error) {
            this.log.error(`${msg.command}: ${error.message}`);
            return this.sendTo(msg.from, msg.command, { success: false, error: error.message }, msg.callback);
        }

        this.sendTo(msg.from, msg.command, { success }, msg.callback);
    }

    deleteStateAll(msg: ioBroker.Message): void {
        if (!msg.message) {
            this.log.error('deleteStateAll called with invalid data');
            return this.sendTo(msg.from, msg.command, { error: `Invalid call: ${JSON.stringify(msg)}` }, msg.callback);
        }

        let id;
        if (Array.isArray(msg.message)) {
            this.log.debug(`deleteStateAll ${msg.message.length} items`);
            for (let i = 0; i < msg.message.length; i++) {
                id = this.aliasMap[msg.message[i].id] || msg.message[i].id;
                this._delete(id, { mode: 'all' });
            }
        } else if (msg.message.id) {
            this.log.debug('deleteStateAll 1 item');
            id = this.aliasMap[msg.message.id] || msg.message.id;
            this._delete(id, { mode: 'all' });
        } else {
            this.log.error('deleteStateAll called with invalid data');
            return this.sendTo(msg.from, msg.command, { error: `Invalid call: ${JSON.stringify(msg)}` }, msg.callback);
        }

        this.sendTo(msg.from, msg.command, { success: true }, msg.callback);
    }

    storeStatePushData(id: string, state: IobDataEntry, applyRules?: boolean): void {
        if (!state || typeof state !== 'object') {
            throw new Error(`State ${JSON.stringify(state)} for ${id} is not valid`);
        }

        if (!this.history[id]?.config) {
            if (applyRules) {
                throw new Error(`history not enabled for ${id}, so can not apply the rules as requested`);
            }
            this.history[id] ||= {} as HistoryStateStore;
            this.history[id].realId = id;
        }
        if (applyRules) {
            this.pushHistory(id, state);
        } else {
            this.pushHelper(id, state);
        }
    }

    storeState(msg: ioBroker.Message): void {
        if (msg.message && (msg.message.success || msg.message.error)) {
            // Seems we got a callback from running converter
            return;
        }
        if (!msg.message || !msg.message.id || !msg.message.state) {
            this.log.error('storeState called with invalid data');
            return this.sendTo(
                msg.from,
                msg.command,
                {
                    error: 'Invalid call',
                },
                msg.callback,
            );
        }

        const errors = [];
        let successCount = 0;
        if (Array.isArray(msg.message)) {
            this.log.debug(`storeState: store ${msg.message.length} states for multiple ids`);
            for (let i = 0; i < msg.message.length; i++) {
                const id = this.aliasMap[msg.message[i].id] || msg.message[i].id;
                try {
                    this.storeStatePushData(id, msg.message[i].state, msg.message[i].rules);
                    successCount++;
                } catch (err) {
                    errors.push(err.message);
                }
            }
        } else if (msg.message.id && Array.isArray(msg.message.state)) {
            this.log.debug(`storeState: store ${msg.message.state.length} states for ${msg.message.id}`);
            const id = this.aliasMap[msg.message.id] || msg.message.id;
            for (let j = 0; j < msg.message.state.length; j++) {
                try {
                    this.storeStatePushData(id, msg.message.state[j], msg.message.rules);
                    successCount++;
                } catch (err) {
                    errors.push(err.message);
                }
            }
        } else if (msg.message.id && msg.message.state) {
            this.log.debug(`storeState: store 1 state for ${msg.message.id}`);
            const id = this.aliasMap[msg.message.id] || msg.message.id;
            try {
                this.storeStatePushData(id, msg.message.state, msg.message.rules);
                successCount++;
            } catch (err) {
                errors.push(err.message);
            }
        } else {
            this.log.error('storeState called with invalid data');
            return this.sendTo(
                msg.from,
                msg.command,
                {
                    error: `Invalid call: ${JSON.stringify(msg)}`,
                },
                msg.callback,
            );
        }
        if (errors.length) {
            this.log.warn(`storeState executed with ${errors.length} errors: ${errors.join(', ')}`);
            return this.sendTo(
                msg.from,
                msg.command,
                {
                    error: `${errors.length} errors happened while storing data`,
                    errors: errors,
                    successCount,
                },
                msg.callback,
            );
        }

        this.log.debug(`storeState executed with ${successCount} states successfully`);
        this.sendTo(msg.from, msg.command, { success: true, successCount }, msg.callback);
    }

    enableHistory(msg: ioBroker.Message): void {
        if (!msg.message?.id) {
            this.log.error('enableHistory called with invalid data');
            this.sendTo(
                msg.from,
                msg.command,
                {
                    error: 'Invalid call',
                },
                msg.callback,
            );
            return;
        }
        const obj: ioBroker.StateObject = {} as ioBroker.StateObject;
        obj.common = {} as ioBroker.StateCommon;
        obj.common.custom = {};
        if (msg.message.options) {
            obj.common.custom[this.namespace] = msg.message.options;
        } else {
            obj.common.custom[this.namespace] = {};
        }
        obj.common.custom[this.namespace].enabled = true;
        this.extendForeignObject(msg.message.id, obj, err => {
            if (err) {
                this.log.error(`enableHistory: ${err}`);
                this.sendTo(
                    msg.from,
                    msg.command,
                    {
                        error: err,
                    },
                    msg.callback,
                );
            } else {
                this.log.info(JSON.stringify(obj));
                this.sendTo(
                    msg.from,
                    msg.command,
                    {
                        success: true,
                    },
                    msg.callback,
                );
            }
        });
    }

    disableHistory(msg: ioBroker.Message): void {
        if (!msg.message?.id) {
            this.log.error('disableHistory called with invalid data');
            this.sendTo(
                msg.from,
                msg.command,
                {
                    error: 'Invalid call',
                },
                msg.callback,
            );
            return;
        }
        const obj: ioBroker.StateObject = {} as ioBroker.StateObject;
        obj.common = {} as ioBroker.StateCommon;
        obj.common.custom = {};
        obj.common.custom[this.namespace] = {};
        obj.common.custom[this.namespace].enabled = false;
        this.extendForeignObject(msg.message.id, obj, err => {
            if (err) {
                this.log.error(`disableHistory: ${err}`);
                this.sendTo(
                    msg.from,
                    msg.command,
                    {
                        error: err,
                    },
                    msg.callback,
                );
            } else {
                this.log.info(JSON.stringify(obj));
                this.sendTo(
                    msg.from,
                    msg.command,
                    {
                        success: true,
                    },
                    msg.callback,
                );
            }
        });
    }

    getEnabledDPs(msg: ioBroker.Message): void {
        const data: Record<string, CustomStateConfig> = {};
        for (const id in this.history) {
            if (Object.prototype.hasOwnProperty.call(this.history, id) && this.history[id]?.config?.enabled) {
                data[this.history[id].realId] = this.history[id].config;
            }
        }

        this.sendTo(msg.from, msg.command, data, msg.callback);
    }

    /**
     * Answer the `getRawEntries` message: one page of the stored entries of a datapoint together with the
     * total number of entries in the range, so that a table can page through them.
     *
     * `start` and `end` are inclusive. Counting means reading every file of the range, so it stops after
     * `MAX_RAW_SCAN_ENTRIES` and reports `truncated`: the count only covers the first entries in the
     * requested order then. With `noTotal: true` nothing is counted and only the files up to the
     * requested page are read - an export of the data browser reads its windows this way.
     */
    getRawEntries(msg: ioBroker.Message): void {
        if (!msg.message?.id) {
            this.log.error('getRawEntries called with invalid data');
            return this.sendTo(msg.from, msg.command, { error: `Invalid call: ${JSON.stringify(msg)}` }, msg.callback);
        }

        const toTs = (value: unknown): number | undefined => {
            if (value === undefined || value === null || value === '') {
                return undefined;
            }
            const ts = typeof value === 'number' ? value : new Date(value as string).getTime();
            return isFinite(ts) ? ts : undefined;
        };

        const id: string = this.aliasMap[msg.message.id] || msg.message.id;
        const limit = Math.min(Math.max(parseInt(msg.message.limit, 10) || 100, 1), MAX_RAW_ENTRIES);
        const offset = Math.max(parseInt(msg.message.offset, 10) || 0, 0);
        const sort: 'asc' | 'desc' = msg.message.sort === 'asc' ? 'asc' : 'desc';
        const noTotal = msg.message.noTotal === true;

        let entries: IobDataEntry[];
        let truncated: boolean;
        try {
            ({ entries, truncated } = readRawEntries({
                storeDir: this.config.storeDir,
                id,
                cache: this.history[id]?.list,
                start: toTs(msg.message.start),
                end: toTs(msg.message.end),
                sort,
                // the requested page is always complete, even far behind the counted entries
                maxEntries: noTotal ? offset + limit : Math.max(MAX_RAW_SCAN_ENTRIES, offset + limit),
                log: this.log,
            }));
        } catch (err) {
            this.log.error(`Cannot read the entries of ${id}: ${err}`);
            return this.sendTo(msg.from, msg.command, { error: err.message }, msg.callback);
        }

        this.sendTo(
            msg.from,
            msg.command,
            {
                id: msg.message.id,
                // without counting, the number of entries read says nothing about the range
                ...(noTotal ? {} : { total: entries.length, truncated }),
                limit,
                offset,
                sort,
                result: entries.slice(offset, offset + limit),
            },
            msg.callback,
        );
    }

    /**
     * Answer `aggregate` or `lastChange` of the shared catalog of sendTo commands (family history): computed from the
     * stored values, read as for `getRawEntries`
     */
    async answerStandard(
        msg: ioBroker.Message,
        command: (message: unknown, source: ValueSource) => Promise<StandardAnswer>,
    ): Promise<void> {
        const answer = await command(msg.message, {
            read: (requested, query) => {
                const id = this.aliasMap[requested] || requested;
                const { entries } = readRawEntries({
                    storeDir: this.config.storeDir,
                    id,
                    cache: this.history[id]?.list,
                    start: query.start,
                    end: query.end,
                    // without start: the newest values
                    sort: query.start === undefined ? 'desc' : 'asc',
                    maxEntries: query.count,
                    log: this.log,
                });
                return Promise.resolve(entries.slice(0, query.count));
            },
            unit: async id =>
                ((await this.getForeignObjectAsync(id))?.common as ioBroker.StateCommon | undefined)?.unit,
        });
        if (msg.callback) {
            this.sendTo(msg.from, msg.command, answer, msg.callback);
        }
    }

    /**
     * Answer the `getDatapoints` message: every datapoint that has data on the disk or in RAM, no matter
     * whether its logging is still enabled.
     *
     * A file name only contains the ID with the characters that are not allowed in a file name replaced, so
     * it cannot always be converted back. The IDs of the known datapoints are therefore preferred, and only
     * the name of a file that belongs to no known datapoint is taken as it is.
     */
    async getDatapoints(msg: ioBroker.Message): Promise<void> {
        // the file name of every known datapoint -> the ID it was built from
        const knownIds = new Map<string, string>();
        for (const id in this.history) {
            knownIds.set(getSafeId(id), id);
        }

        const ids = new Set<string>(Object.keys(this.history));

        for (const day of this.getDirectories(this.config.storeDir)) {
            let files: string[];
            try {
                files = await fs.promises.readdir(`${this.config.storeDir}${day}`);
            } catch (err) {
                this.log.debug(`Cannot read directory "${this.config.storeDir}${day}": ${err}`);
                continue;
            }

            for (const file of files) {
                if (file.startsWith(FILE_PREFIX) && file.endsWith(FILE_SUFFIX)) {
                    const safeId = file.substring(FILE_PREFIX.length, file.length - FILE_SUFFIX.length);
                    if (safeId) {
                        ids.add(knownIds.get(safeId) || safeId);
                    }
                }
            }
        }

        const result: { id: string; type: StorageType | null }[] = [];

        for (const id of Array.from(ids).sort((a, b) => a.localeCompare(b))) {
            // the type is only used to interpret an edited value, so a datapoint without object is no problem
            let type: StorageType | null = null;
            try {
                const obj = await this.getForeignObjectAsync(this.history[id]?.realId || id);
                type = toStorageType((obj?.common as ioBroker.StateCommon | undefined)?.type);
            } catch {
                // the object does not exist anymore - the data of a deleted state stays readable
            }
            result.push({ id, type });
        }

        this.sendTo(msg.from, msg.command, { success: true, result }, msg.callback);
    }

    /**
     * Collect the statistics of every datapoint that has values on the disk or in RAM.
     *
     * Every file of the examined range is read to count its values, so this is a full scan. The
     * files are read asynchronously one after the other, so the adapter keeps logging meanwhile.
     *
     * The status is derived from ioBroker, not from the files: only ioBroker knows whether a state
     * still exists and whether this instance logs it. A file name only contains the ID with the
     * characters that are not allowed in a file name replaced, so the IDs of all state objects are
     * used to find the state a file belongs to - otherwise the data of an existing state with such
     * a character in its ID would be reported as orphaned.
     *
     * A file named after an `Alias-ID` can only be linked to its state while its logging is
     * enabled - once the custom config is gone, nothing links it back to the real state, so an
     * orphaned alias is reported as `objectMissing`.
     *
     * @param start beginning of the examined range (ms), everything by default
     * @param end end of the examined range (ms), everything by default
     */
    async collectStatistics(start?: number, end?: number): Promise<CollectedStat[]> {
        const dayStart = start === undefined ? 0 : parseInt(ts2day(start), 10);
        const dayEnd = end === undefined ? 99999999 : parseInt(ts2day(end), 10);
        const inRange = (ts: number): boolean =>
            (start === undefined || ts >= start) && (end === undefined || ts <= end);

        // the ID of every state object -> its type, and the file name of every state object -> its ID
        const objectTypes = new Map<string, StorageType | null>();
        const objectIds = new Map<string, string>();
        const view = await this.getObjectViewAsync('system', 'state', { startkey: '', endkey: '香' });
        for (const row of view?.rows || []) {
            objectTypes.set(row.id, toStorageType(row.value?.common?.type));
            const safeId = getSafeId(row.id);
            // two IDs can map to the same file name, then the one that is literally the file name wins
            if (!objectIds.has(safeId) || row.id === safeId) {
                objectIds.set(safeId, row.id);
            }
        }

        // the file name of every datapoint this instance knows -> its ID
        const knownIds = new Map<string, string>();
        for (const id in this.history) {
            knownIds.set(getSafeId(id), id);
        }

        const stats = new Map<string, CollectedStat>();
        const getStat = (id: string): CollectedStat => {
            let stat = stats.get(id);
            if (!stat) {
                stat = {
                    id,
                    type: null,
                    count: 0,
                    firstTs: null,
                    lastTs: null,
                    bytes: 0,
                    files: 0,
                    status: 'active',
                    paths: [],
                };
                stats.set(id, stat);
            }
            return stat;
        };
        const addTs = (stat: CollectedStat, ts: number): void => {
            stat.count++;
            if (stat.firstTs === null || ts < stat.firstTs) {
                stat.firstTs = ts;
            }
            if (stat.lastTs === null || ts > stat.lastTs) {
                stat.lastTs = ts;
            }
        };

        for (const dayStr of this.getDirectories(this.config.storeDir)) {
            const day = parseInt(dayStr, 10);
            if (isNaN(day) || day < dayStart || day > dayEnd) {
                continue;
            }

            let files: string[];
            try {
                files = await fs.promises.readdir(`${this.config.storeDir}${dayStr}`);
            } catch (err) {
                this.log.debug(`Cannot read directory "${this.config.storeDir}${dayStr}": ${err}`);
                continue;
            }

            // very old versions stored the timestamp in seconds
            const tsCheck = new Date(Math.floor(day / 10000), 0, 1).getTime();

            for (const file of files) {
                if (!file.startsWith(FILE_PREFIX) || !file.endsWith(FILE_SUFFIX)) {
                    continue;
                }
                const safeId = file.substring(FILE_PREFIX.length, file.length - FILE_SUFFIX.length);
                if (!safeId) {
                    continue;
                }
                const path = `${this.config.storeDir}${dayStr}/${file}`;
                const stat = getStat(knownIds.get(safeId) || objectIds.get(safeId) || safeId);
                stat.paths.push(path);
                stat.files++;

                try {
                    const content = await fs.promises.readFile(path, 'utf8');
                    stat.bytes += Buffer.byteLength(content);
                    const data: IobDataEntry[] = JSON.parse(content);
                    if (Array.isArray(data)) {
                        for (const entry of data) {
                            if (!entry || typeof entry.ts !== 'number') {
                                continue;
                            }
                            const ts = entry.ts < tsCheck ? entry.ts * 1000 : entry.ts;
                            if (inRange(ts)) {
                                addTs(stat, ts);
                            }
                        }
                    }
                } catch (err) {
                    // a broken file still occupies the disk, so it stays in the list
                    this.log.warn(`Cannot read file "${path}": ${err}`);
                }
            }
        }

        // the values that are not yet written to the disk, and the logged datapoints without any value yet
        for (const id in this.history) {
            const entry = this.history[id];
            const list = (entry?.list || []).filter(item => item && inRange(item.ts));
            if (!list.length && !entry?.config?.enabled) {
                continue;
            }
            const stat = getStat(id);
            for (const item of list) {
                addTs(stat, item.ts);
            }
        }

        for (const stat of stats.values()) {
            const realId = this.history[stat.id]?.realId || stat.id;
            const objectExists = objectTypes.has(realId);
            stat.type = objectTypes.get(realId) ?? null;
            stat.status = classifyDatapoint(objectExists, !!this.history[stat.id]?.config?.enabled);
        }

        return Array.from(stats.values()).sort((a, b) => a.id.localeCompare(b.id));
    }

    /**
     * Answer `getDpStatistics` with one row per datapoint plus totals.
     *
     * @param msg the message to answer
     */
    async getDpStatistics(msg: ioBroker.Message): Promise<void> {
        const toTs = (value: unknown): number | undefined => {
            if (value === undefined || value === null || value === '') {
                return undefined;
            }
            const ts = typeof value === 'number' ? value : new Date(value as string).getTime();
            return isFinite(ts) ? ts : undefined;
        };

        try {
            const collected = await this.collectStatistics(toTs(msg.message?.start), toTs(msg.message?.end));
            // the file paths are only needed by the cleanup and would only bloat the answer
            const stats: DatapointStat[] = collected.map(({ paths: _paths, ...stat }) => stat);
            this.sendTo(
                msg.from,
                msg.command,
                { success: true, result: stats, summary: summarize(stats) },
                msg.callback,
            );
        } catch (err) {
            this.log.error(`Cannot collect statistics: ${err}`);
            this.sendTo(msg.from, msg.command, { error: err.message }, msg.callback);
        }
    }

    /**
     * A day directory without files is of no use any more
     *
     * @param dirs the directories that may be empty
     */
    async removeEmptyDays(dirs: Iterable<string>): Promise<void> {
        for (const dir of dirs) {
            try {
                if (!(await fs.promises.readdir(dir)).length) {
                    await fs.promises.rmdir(dir);
                }
            } catch {
                // the directory is used again or is already gone
            }
        }
    }

    /**
     * Answer `cleanupOrphaned`: remove the stored values of datapoints nobody logs any more.
     *
     * Without `confirm: true` nothing is deleted and the answer only reports what a confirmed run
     * would remove, so the GUI can show the list and the counts before anything is lost. The same
     * collection feeds both, so the preview and the deletion cannot disagree about what is
     * orphaned.
     *
     * @param msg the message to answer
     */
    async cleanupOrphaned(msg: ioBroker.Message): Promise<void> {
        const scope: CleanupScope = msg.message?.scope || {};
        const confirmed = msg.message?.confirm === true;

        try {
            const victims = selectForCleanup(await this.collectStatistics(), scope);
            const preview = {
                datapoints: victims.length,
                values: victims.reduce((sum, victim) => sum + victim.count, 0),
                bytes: victims.reduce((sum, victim) => sum + victim.bytes, 0),
                items: victims.map(({ paths: _paths, ...stat }) => stat),
            };

            if (!confirmed) {
                this.sendTo(msg.from, msg.command, { success: true, dryRun: true, ...preview }, msg.callback);
                return;
            }

            const failed: string[] = [];
            const dirs = new Set<string>();
            for (const victim of victims) {
                let ok = true;
                for (const path of victim.paths) {
                    try {
                        await fs.promises.unlink(path);
                        dirs.add(path.substring(0, path.lastIndexOf('/')));
                    } catch (err) {
                        if (err.code !== 'ENOENT') {
                            this.log.warn(`Cannot delete file "${path}": ${err}`);
                            ok = false;
                        }
                    }
                }
                // the values in RAM would recreate the files on the next flush
                const entry = this.history[victim.id];
                if (entry) {
                    if (entry.config?.enabled) {
                        entry.list = [];
                    } else {
                        delete this.history[victim.id];
                    }
                }
                if (!ok) {
                    failed.push(victim.id);
                }
            }

            await this.removeEmptyDays(dirs);

            const removed = victims.filter(victim => !failed.includes(victim.id));
            if (this.isOwnDirectory && removed.length) {
                const message = removed.map(({ id }) => id);
                getPair(this)?.changeRecords?.({ command: 'deleteDatapoints', message });
            }
            const deleted = {
                datapoints: removed.length,
                values: removed.reduce((sum, victim) => sum + victim.count, 0),
                bytes: removed.reduce((sum, victim) => sum + victim.bytes, 0),
            };
            this.log.info(
                `Cleanup removed ${deleted.values} values of ${deleted.datapoints} datapoint(s) that are not logged any more`,
            );
            this.sendTo(
                msg.from,
                msg.command,
                { success: true, dryRun: false, ...preview, deleted, failed },
                msg.callback,
            );
        } catch (err) {
            this.log.error(`Cleanup failed: ${err}`);
            this.sendTo(msg.from, msg.command, { error: err.message }, msg.callback);
        }
    }
}

// If started as allInOne/compact mode => return function to create instance
if (require.main !== module) {
    // Export the constructor in compact mode
    module.exports = (options: Partial<AdapterOptions> | undefined) => new HistoryAdapter(options);
} else {
    // otherwise start the instance directly
    (() => new HistoryAdapter())();
}
