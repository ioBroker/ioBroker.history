"use strict";
var __importDefault = (this && this.__importDefault) || function (mod) {
    return (mod && mod.__esModule) ? mod : { "default": mod };
};
Object.defineProperty(exports, "__esModule", { value: true });
exports.HistoryRecordStore = void 0;
exports.getChange = getChange;
exports.getDays = getDays;
/**
 * In a redundant pair of js-controller both instances record by themselves, into files of their own. js-controller
 * remembers when a host was off, and gets the values of this time from the instance on the other host. This is the access
 * to the values of this host for it.
 */
const node_fs_1 = __importDefault(require("node:fs"));
const node_path_1 = __importDefault(require("node:path"));
const getHistory_1 = require("./getHistory");
const historyFile_1 = require("./historyFile");
/** Messages that change values. The instance on the slave does not get them */
const CHANGING_COMMANDS = ['update', 'delete', 'deleteAll', 'deleteRange', 'storeState'];
/** Name of the file of a datapoint */
const FILE_NAME = /^history\.(.+)\.json$/;
/** Name of the directory of a day */
const DAY_NAME = /^\d{8}$/;
/** Quality of the `null` an instance writes at its start and its end */
const MARKER_QUALITY = 0x40;
/** An instance writes it some milliseconds after it has asked js-controller for the missing values */
const MARKER_DELAY = 10_000;
/** The other host gets whole days, so their files are not read again and again. This is the limit for very large ones */
const MAX_VALUES = 20_000;
/**
 * Get what the other host has to do if this one gets a message that changes values
 *
 * @param command the command
 * @param message its data. A value to store that has no time gets the current one, so it is the same on both hosts
 * @param now the current time
 * @returns the change, or null if the other host does not need it
 */
function getChange(command, message, now = Date.now()) {
    if (!CHANGING_COMMANDS.includes(command)) {
        return null;
    }
    if (command === 'storeState' && message && typeof message === 'object') {
        const items = Array.isArray(message) ? message : [message];
        for (const state of items.flatMap(item => item?.state ?? [])) {
            if (state && typeof state === 'object') {
                state.ts ??= now;
            }
        }
    }
    return { command, message: structuredClone(message) };
}
/**
 * Get the days that have a directory
 *
 * @param storeDir directory with the files
 */
function getDays(storeDir) {
    try {
        return node_fs_1.default.readdirSync(storeDir).filter(name => DAY_NAME.test(name));
    }
    catch {
        // it does not exist yet
        return [];
    }
}
/**
 * Get when a day starts and when the next one does
 *
 * @param day name of its directory
 */
function getLimits(day) {
    const [year, month, date] = [day.substring(0, 4), day.substring(4, 6), day.substring(6)].map(Number);
    return [new Date(year, month - 1, date).getTime(), new Date(year, month - 1, date + 1).getTime()];
}
/** Reading many files takes some time, and the instance has something else to do meanwhile */
const pause = () => new Promise(resolve => setImmediate(resolve));
const byTime = (a, b) => a.ts - b.ts;
/** At its start an instance stores `null` and the current value with the same time */
const getKey = ({ ts, val }) => `${ts}${val === null ? 'n' : ''}`;
/** The values in the files, and the ones that are not in them yet */
class HistoryRecordStore {
    #host;
    /** The last file that was read for the other host. A large one is needed for several requests */
    #lastFile = null;
    /**
     * @param host the adapter
     */
    constructor(host) {
        this.#host = host;
    }
    /** Get all datapoints. Nobody knows the real ID of a file, so it is the part of the name that stands for it */
    async getSeries() {
        const ids = new Set();
        for (const day of getDays(this.#host.storeDir)) {
            const files = await node_fs_1.default.promises.readdir(`${this.#host.storeDir}${day}`).catch(() => []);
            for (const file of files) {
                const id = FILE_NAME.exec(file)?.[1];
                id && ids.add(id);
            }
        }
        for (const [id, { list }] of Object.entries(this.#host.getBuffers())) {
            list?.length && ids.add((0, getHistory_1.getSafeId)(id));
        }
        return [...ids].sort().map(id => ({ id }));
    }
    /**
     * Get values for the other host
     *
     * @param id ID of the series
     * @param start time of the first one
     * @param end time of the last one
     * @param limit number of values. There are more if the last day has more
     */
    async read(id, start, end, limit) {
        const names = this.#getNames(id);
        const result = [];
        const isMissing = ({ ts }) => ts >= start && ts <= end;
        const known = [...getDays(this.#host.storeDir), ...this.#getBuffer(names).map(({ ts }) => (0, getHistory_1.ts2day)(ts))];
        const [first, last] = [(0, getHistory_1.ts2day)(start), (0, getHistory_1.ts2day)(end)];
        const days = [...new Set(known)].filter(day => day >= first && day <= last).sort();
        for (const day of days) {
            // they can be written into the file at any time, so both have to be read at once
            const buffer = this.#getBuffer(names, day);
            const stored = this.#readForOther(id, day);
            if (!buffer.length && !stored.length) {
                continue;
            }
            for (const entry of [...stored, ...buffer].filter(isMissing).sort(byTime)) {
                result.push(entry);
            }
            if (result.length >= limit) {
                break;
            }
            await pause();
        }
        const max = Math.max(limit, MAX_VALUES);
        if (result.length > max) {
            // the next request starts with the time of the last one
            const { ts } = result[max - 1];
            const next = result.findIndex((entry, i) => i >= max && entry.ts > ts);
            result.length = next < 0 ? result.length : next;
        }
        return result;
    }
    /**
     * Store values of the other host
     *
     * @param series the series
     * @param values its values
     */
    async write(series, values) {
        const { id } = series;
        const names = this.#getNames(id);
        const days = new Map();
        for (const value of values) {
            const day = (0, getHistory_1.ts2day)(value.ts);
            days.get(day)?.push(value) ?? days.set(day, [value]);
        }
        for (const [day, entries] of days) {
            // without a pause between reading and writing, as the instance adds its own values to the same file
            const own = this.#readOwn(id, day);
            const known = new Set([...own, ...this.#getBuffer(names, day)].map(getKey));
            const missing = entries.filter(entry => !known.has(getKey(entry)));
            if (missing.length) {
                node_fs_1.default.mkdirSync(`${this.#host.storeDir}${day}`, { recursive: true });
                (0, historyFile_1.writeEntries)((0, getHistory_1.getFilenameForID)(this.#host.storeDir, day, id), [...own, ...missing].sort(byTime));
            }
            await pause();
        }
    }
    /** Until when everything is in the files */
    getStoredUntil() {
        let oldest = Date.now() + 1;
        for (const { list } of Object.values(this.#host.getBuffers())) {
            for (const { ts } of list ?? []) {
                if (ts < oldest) {
                    oldest = ts;
                }
            }
        }
        return oldest - 1;
    }
    /** A new directory gets everything from the other host, also on the master */
    isNew() {
        return this.#host.isNew;
    }
    /**
     * Remove the `null` this instance has written at its end and its start. There are values for this time now
     *
     * @param series the series
     * @param start start of the time
     * @param end end of the time
     */
    async beforeFill(series, start, end) {
        const { id } = series;
        const last = end + MARKER_DELAY;
        const isMarker = ({ ts, val, q }) => val === null && q === MARKER_QUALITY && ts >= start && ts <= last;
        for (const name of this.#getNames(id)) {
            const buffer = this.#host.getBuffers()[name];
            buffer.list = buffer.list?.filter(entry => !isMarker(entry));
        }
        const [firstDay, lastDay] = [(0, getHistory_1.ts2day)(start), (0, getHistory_1.ts2day)(last)];
        for (const day of getDays(this.#host.storeDir).filter(name => name >= firstDay && name <= lastDay)) {
            const entries = this.#readOwn(id, day);
            const others = entries.filter(entry => !isMarker(entry));
            if (others.length < entries.length) {
                const file = (0, getHistory_1.getFilenameForID)(this.#host.storeDir, day, id);
                others.length ? (0, historyFile_1.writeEntries)(file, others) : node_fs_1.default.rmSync(file, { force: true });
            }
            entries.length && (await pause());
        }
    }
    /**
     * Do what the other host was told with a message
     *
     * @param change the message
     * @param change.command its command
     * @param change.message its data
     */
    applyChange(change) {
        return this.#host.process(change);
    }
    /**
     * Get the IDs of the datapoints that use the same files. It is only one, unless they differ in a character that a
     * file name cannot have
     *
     * @param id ID of the series
     */
    #getNames(id) {
        return Object.keys(this.#host.getBuffers()).filter(name => (0, getHistory_1.getSafeId)(name) === id);
    }
    /**
     * Get the values that are not in the files yet
     *
     * @param names IDs of the datapoints
     * @param day only the ones of this day
     */
    #getBuffer(names, day) {
        const buffers = this.#host.getBuffers();
        const entries = names.flatMap(name => buffers[name]?.list ?? []);
        if (!day) {
            return entries;
        }
        const [start, end] = getLimits(day);
        return entries.filter(({ ts }) => ts >= start && ts < end);
    }
    /**
     * Read the file of a day to change it
     *
     * @param id ID of the series
     * @param day the day
     */
    #readOwn(id, day) {
        const file = (0, getHistory_1.getFilenameForID)(this.#host.storeDir, day, id);
        try {
            return (0, historyFile_1.readEntries)(file, day);
        }
        catch (e) {
            // the other host has the values of this day too
            this.#host.log.warn(`Cannot read file ${file}: ${e}`);
            return [];
        }
    }
    /**
     * Read the file of a day for the other host
     *
     * @param id ID of the series
     * @param day the day
     */
    #readForOther(id, day) {
        const file = (0, getHistory_1.getFilenameForID)(this.#host.storeDir, day, id);
        const stat = node_fs_1.default.statSync(file, { throwIfNoEntry: false });
        if (!stat) {
            return [];
        }
        const { mtimeMs, size } = stat;
        const last = this.#lastFile;
        if (last?.file !== node_path_1.default.resolve(file) || last.mtimeMs !== mtimeMs || last.size !== size) {
            this.#lastFile = { file: node_path_1.default.resolve(file), mtimeMs, size, entries: this.#readOwn(id, day) };
        }
        return this.#lastFile.entries;
    }
}
exports.HistoryRecordStore = HistoryRecordStore;
//# sourceMappingURL=recordStore.js.map