import assert from 'node:assert';
import fs from 'node:fs';
import Module from 'node:module';
import os from 'node:os';
import path from 'node:path';
import { getFilenameForID, ts2day } from '../src/lib/getHistory';
import { planReplay, removeUnstable } from '../src/lib/redundancy';
import type { PairInfo, RecordStore, RememberedChanges } from '../src/lib/redundancy';
import type { IobDataEntry } from '../src/lib/types';

// Without a pair, the values that are only in RAM are lost if the host fails: up to 960 per datapoint, or the ones of
// 10 minutes. In a redundant pair the other host has remembered them and stores what is missing in the files.

const ID = 'javascript.0.test';
const MINUTE = 60_000;
const SECOND = 1_000;

/** A change of a state. Without `lc` the value is a new one */
function change(ts: number, val: ioBroker.StateValue, lc = ts): ioBroker.State {
    return { val, ts, lc, ack: true, q: 0, from: 'system.adapter.javascript.0' };
}

describe('Test redundancy: what is missing', function () {
    const now = Date.now();
    const states = [1, 2, 3, 4].map(i => change(now - 20 * MINUTE + i * MINUTE, i));

    it('is everything after the last stored value', function () {
        assert.deepStrictEqual(planReplay({ since: now - 20 * MINUTE, states }, states[1].ts, 11 * MINUTE, now), {
            before: states[1],
            missing: states.slice(2),
            gapEnd: null,
        });
        assert.deepStrictEqual(planReplay({ since: now - 20 * MINUTE, states }, null, 11 * MINUTE, now), {
            before: null,
            missing: states,
            gapEnd: null,
        });
    });

    it('is not known if the slave has just started', function () {
        const since = now - 5 * MINUTE;
        const remembered = { since, states: [change(now - MINUTE, 1)] };
        assert.strictEqual(planReplay(remembered, now - 6 * MINUTE, 11 * MINUTE, now).gapEnd, since);
        assert.strictEqual(planReplay(remembered, null, 11 * MINUTE, now).gapEnd, since);
        assert.strictEqual(planReplay(remembered, now - 4 * MINUTE, 11 * MINUTE, now).gapEnd, null);
    });

    it('does not have values that were not stable', function () {
        const list = [
            change(0, 1),
            // stable
            change(10, 2),
            change(12, 3),
            // the same value again
            change(14, 3, 12),
            change(18, 3, 12),
            change(30, 4),
            change(33, 5),
        ];
        assert.deepStrictEqual(
            removeUnstable(list, 5).map(({ ts, val }) => [ts, val]),
            [
                [0, 1],
                [12, 3],
                [18, 3],
                [33, 5],
            ],
        );
        assert.deepStrictEqual(removeUnstable([], 5), []);
    });
});

// The adapter on real files: adapter-core is replaced, so no js-controller is needed. It runs against `build/main.js`

class FakeAdapter {
    namespace = 'history.0';
    config: Record<string, unknown> = {};
    log = {
        silly() {},
        debug() {},
        info() {},
        warn(_text: string): void {},
        error: (text: string): void => assert.fail(text),
    };
    redundancy?: PairInfo;
    states: Record<string, ioBroker.State> = {};
    custom: Record<string, Record<string, unknown>> = {};
    constructor(
        public options: {
            ready: () => Promise<void>;
            stateChange: (id: string, state: ioBroker.State) => void;
            objectChange: (id: string, obj: unknown) => void;
            unload: (callback: () => void) => void;
            message: (msg: unknown) => void;
        },
    ) {}
    getForeignObjectAsync(): Promise<unknown> {
        return Promise.resolve({ common: { defaultHistory: 'history.0' } });
    }
    getObjectView(_design: string, _search: string, _params: unknown, callback: (e: null, doc: unknown) => void): void {
        const rows = Object.entries(this.custom).map(([id, custom]) => ({ id, value: { 'history.0': { ...custom } } }));
        setImmediate(() => callback(null, { rows }));
    }
    getForeignState(id: string, callback: (e: null, state: ioBroker.State) => void): void {
        setImmediate(() => callback(null, structuredClone(this.states[id])));
    }
    subscribeForeignStates(): void {}
    unsubscribeForeignStates(): void {}
    subscribeForeignObjects(): void {}
    sendTo(_from: string, _command: string, _message: unknown, callback: () => void): void {
        callback();
    }
}

interface TestAdapter extends FakeAdapter {
    history: Record<string, { list: IobDataEntry[]; remembered?: RememberedChanges }>;
    storingRemembered: Promise<void> | null;
}

function loadAdapterFactory(): (options: unknown) => TestAdapter {
    const stubs: Record<string, unknown> = {
        '@iobroker/adapter-core': { Adapter: FakeAdapter, getAbsoluteDefaultDataDir: () => os.tmpdir() },
    };
    const mainPath = require.resolve('../build/main.js');
    const moduleWithLoad = Module as unknown as { _load: (request: string, ...rest: unknown[]) => unknown };
    const originalLoad = moduleWithLoad._load;
    delete require.cache[mainPath];
    moduleWithLoad._load = function (this: unknown, request: string, ...rest: unknown[]): unknown {
        return Object.prototype.hasOwnProperty.call(stubs, request)
            ? stubs[request]
            : originalLoad.call(this, request, ...rest);
    };
    try {
        return require(mainPath);
    } finally {
        moduleWithLoad._load = originalLoad;
        delete require.cache[mainPath];
    }
}

describe('Test redundancy: takeover', function () {
    let createAdapter: (options: unknown) => TestAdapter;
    let storeDir: string;
    let adapter: TestAdapter;
    let now: number;
    /** What the former master has stored */
    let former: [ts: number, val: number | null][];

    before(function () {
        createAdapter = loadAdapterFactory();
    });

    beforeEach(function () {
        storeDir = `${fs.mkdtempSync(path.join(os.tmpdir(), 'history-pair-'))}`.replace(/\\/g, '/');
        now = Date.now();
        former = [];
    });

    afterEach(async function () {
        await new Promise<void>(resolve => adapter.options.unload(resolve));
        fs.rmSync(storeDir, { recursive: true, force: true });
    });

    /** Store what js-controller has copied from the former master */
    function writeFiles(values: [ts: number, val: number | null][]): void {
        former = values.filter(([ts]) => ts2day(ts) >= ts2day(now - 24 * 60 * MINUTE));
        const files = new Map<string, { ts: number; val: number | null; q: number }[]>();
        for (const [ts, val] of values) {
            const file = getFilenameForID(`${storeDir}/`, ts2day(ts), ID);
            files.set(file, [...(files.get(file) || []), { ts, val, q: val === null ? 0x40 : 0 }]);
        }
        for (const [file, entries] of files) {
            fs.mkdirSync(path.dirname(file), { recursive: true });
            fs.writeFileSync(file, JSON.stringify(entries));
        }
    }

    /**
     * Start the adapter on a host that becomes the master
     *
     * @param remembered what js-controller has remembered, null on a host without a pair
     * @param settings settings of the datapoint
     * @param config settings of the instance
     */
    async function start(
        remembered: RememberedChanges | null,
        settings: Record<string, unknown> = {},
        config: Record<string, unknown> = {},
    ): Promise<void> {
        adapter = createAdapter({});
        adapter.config = { storeDir, writeNulls: true, maxLength: 960, ...config };
        adapter.custom = { [ID]: { enabled: true, ...settings } };
        adapter.states = { [ID]: change(now - 30 * MINUTE, 100) };
        const steps: string[] = [];
        if (remembered) {
            adapter.redundancy = {
                rememberChanges: () => Promise.resolve(void steps.push('remember')),
                whenActive: () => Promise.resolve(void steps.push('active')),
                takeChanges: () => {
                    steps.push('take');
                    return { [ID]: remembered };
                },
            };
        }
        await adapter.options.ready();
        await new Promise(resolve => setImmediate(resolve));
        await adapter.storingRemembered;
        for (let i = 0; i < 5; i++) {
            await new Promise(resolve => setImmediate(resolve));
        }
        assert.deepStrictEqual(steps, remembered ? ['remember', 'active', 'take'] : []);
    }

    const getEntries = (): IobDataEntry[] =>
        [ts2day(now - 24 * 60 * MINUTE), ts2day(now)]
            .map(day => getFilenameForID(`${storeDir}/`, day, ID))
            .flatMap(file => (fs.existsSync(file) ? JSON.parse(fs.readFileSync(file, 'utf8')) : []));
    /** What was stored since the start: in the files, and still in RAM */
    const getList = (): [ts: number, val: unknown][] => {
        const entries = getEntries();
        for (const [ts, val] of former) {
            const index = entries.findIndex(entry => entry.ts === ts && entry.val === val);
            assert.ok(index >= 0, 'a value of the former master is lost');
            entries.splice(index, 1);
        }
        return [...entries, ...adapter.history[ID].list].map(({ ts, val }) => [ts, val]);
    };
    /** Changes every second until now */
    const getChanges = (count: number): ioBroker.State[] =>
        Array.from({ length: count }, (_, i) => change(now - (count - i) * SECOND, i));

    it('stores what the former master had only in RAM, and no null', async function () {
        const states = getChanges(100);
        writeFiles(states.slice(0, 40).map(({ ts, val }) => [ts, val as number]));
        await start({ since: now - 20 * MINUTE, states });
        assert.deepStrictEqual(
            getList(),
            states.slice(40).map(({ ts }, i) => [ts, i + 40]),
        );
        assert.strictEqual(adapter.history[ID].list.length, 0, 'they are in the file, not only in RAM');
        // the next one comes after them
        adapter.options.stateChange(ID, change(now + SECOND, 7));
        assert.deepStrictEqual(getList().at(-1), [now + SECOND, 7]);
        await new Promise<void>(resolve => adapter.options.unload(resolve));
        const file = getFilenameForID(`${storeDir}/`, ts2day(now), ID);
        const stored = JSON.parse(fs.readFileSync(file, 'utf8')).map(({ val }: IobDataEntry) => val);
        assert.deepStrictEqual(stored.slice(-9), [93, 94, 95, 96, 97, 98, 99, 7, null]);
    });

    it('starts with a null on a host without a pair, as always', async function () {
        writeFiles([[now - MINUTE, 1]]);
        await start(null);
        assert.deepStrictEqual(
            getList().map(([, val]) => val),
            [null],
        );
    });

    it('finds the last value in the file of yesterday', async function () {
        const midnight = new Date(now).setHours(0, 0, 0, 0);
        writeFiles([[midnight - SECOND, 1]]);
        const states = [change(midnight - SECOND, 1), change(midnight - 1, 2), change(midnight, 3)];
        await start({ since: midnight - MINUTE, states });
        assert.deepStrictEqual(getList().slice(-2), [
            [midnight - 1, 2],
            [midnight, 3],
        ]);
    });

    it('does not lose values that arrive while the files are read', async function () {
        adapter = createAdapter({});
        adapter.config = { storeDir, writeNulls: true };
        adapter.custom = { [ID]: { enabled: true } };
        adapter.redundancy = {
            takeChanges: () => ({ [ID]: { since: now - 20 * MINUTE, states: [change(now - 2, 1)] } }),
        };
        await adapter.options.ready();
        while (!adapter.storingRemembered) {
            await new Promise(resolve => setImmediate(resolve));
        }
        adapter.options.stateChange(ID, change(now - 1, 2));
        let answered: unknown[] | null = null;
        adapter.sendTo = (): void => void (answered = getList());
        adapter.options.message({ command: 'features', callback: {} });
        assert.strictEqual(answered, null, 'it does not answer without them');
        await adapter.storingRemembered;
        await new Promise(resolve => setImmediate(resolve));
        assert.deepStrictEqual(answered, [
            [now - 2, 1],
            [now - 1, 2],
        ]);
    });

    it('uses the same filter as the former master', async function () {
        const states = [
            change(now - 9 * SECOND, 1),
            change(now - 8 * SECOND, 1, now - 9 * SECOND),
            change(now - 7 * SECOND, 1, now - 9 * SECOND),
            change(now - 6 * SECOND, 1.2),
            change(now - 5 * SECOND, 2),
        ];
        writeFiles([[states[0].ts, 1]]);
        await start({ since: now - 20 * MINUTE, states }, { changesOnly: true, changesMinDelta: 0.5 });
        assert.deepStrictEqual(getList(), [
            // the last one before the change
            [states[3].ts, 1.2],
            [states[4].ts, 2],
        ]);
    });

    it('uses the debounce time of the values, not the one of the takeover', async function () {
        const states = [9, 5, 4.5, 4, 0.1].map((age, i) => change(now - age * SECOND, i));
        await start({ since: now - 20 * MINUTE, states }, { debounceTime: 1_000 });
        assert.deepStrictEqual(
            getList().map(([, val]) => val),
            [0, 3],
        );
        await new Promise(resolve => setTimeout(resolve, 1_100));
        assert.deepStrictEqual(
            getList().map(([, val]) => val),
            [0, 3, 4],
        );
    });

    it('goes on after the null of a master that has ended properly', async function () {
        const end = now - 3 * SECOND;
        writeFiles([
            [now - 40 * MINUTE, 100],
            [end, null],
        ]);
        await start({ since: now - 20 * MINUTE, states: [] }, { changesOnly: true });
        const [[ts, val], ...others] = getList();
        assert.deepStrictEqual([val, others], [100, []]);
        assert.ok(ts >= now && ts <= Date.now());
    });

    it('only stores the next change if there is one after the null', async function () {
        const end = now - 3 * SECOND;
        writeFiles([[end, null]]);
        // the same value again
        const states = [change(now - MINUTE, 5), change(end + SECOND, 5, now - MINUTE)];
        await start({ since: now - 20 * MINUTE, states }, { changesOnly: true });
        assert.deepStrictEqual(getList(), [[end + SECOND, 5]]);
    });

    it('marks the time in which values may be lost, as the slave had just started', async function () {
        const since = now - MINUTE;
        writeFiles([[now - 5 * MINUTE, 1]]);
        await start({ since, states: [change(now - SECOND, 2)] });
        assert.deepStrictEqual(getList(), [
            [since, null],
            [now - SECOND, 2],
        ]);
    });
});

// Both hosts write into files of their own. js-controller gets the values of the time a host was off from the other one

describe('Test redundancy: files on each host', function () {
    interface PairAdapter extends TestAdapter {
        store: RecordStore;
        changes: { command: string; message: unknown }[];
        steps: string[];
        logs: string[];
        cleanupOrphaned(msg: unknown): Promise<void>;
    }

    let createAdapter: (options: unknown) => TestAdapter;
    let baseDir: string;
    let now: number;
    let started: PairAdapter[];

    before(function () {
        createAdapter = loadAdapterFactory();
    });

    beforeEach(function () {
        baseDir = `${fs.mkdtempSync(path.join(os.tmpdir(), 'history-sync-'))}`.replace(/\\/g, '/');
        now = Date.now();
        started = [];
    });

    afterEach(async function () {
        for (const adapter of started) {
            await stop(adapter);
        }
        fs.rmSync(baseDir, { recursive: true, force: true });
    });

    const stop = (adapter: TestAdapter): Promise<void> => new Promise(resolve => adapter.options.unload(resolve));
    const dirOf = (host: string): string => `${baseDir}/${host}/`;

    /**
     * Start the instance on one of the hosts
     *
     * @param host its name
     * @param settings settings of the datapoint
     * @param ids the datapoints
     */
    async function start(host: 'a' | 'b', settings: object = {}, ids = [ID]): Promise<PairAdapter> {
        const adapter = createAdapter({}) as PairAdapter;
        fs.mkdirSync(dirOf(host), { recursive: true });
        adapter.config = { storeDir: dirOf(host), writeNulls: true, maxLength: 5, storeAck: true };
        adapter.custom = Object.fromEntries(ids.map(id => [id, { enabled: true, maxLength: 5, ...settings }]));
        adapter.states = Object.fromEntries(ids.map(id => [id, change(now - 30 * MINUTE, 100)]));
        adapter.steps = [];
        adapter.changes = [];
        adapter.logs = [];
        adapter.log = {
            silly() {},
            debug() {},
            info() {},
            warn: text => void adapter.logs.push(text),
            error: assert.fail,
        };
        adapter.redundancy = {
            role: host === 'a' ? 'master' : 'slave',
            receiveCommands: () => void adapter.steps.push('receiveCommands'),
            rememberChanges: () => Promise.resolve(void adapter.steps.push('rememberChanges')),
            whenActive: () => Promise.resolve(void adapter.steps.push('whenActive')),
            takeChanges: () => assert.fail('it has its own files'),
            isHostSpecific: () => false,
            syncRecords: store => void (adapter.store = store),
            changeRecords: item => void adapter.changes.push(structuredClone(item) as PairAdapter['changes'][0]),
        };
        started.push(adapter);
        await adapter.options.ready();
        await settle();
        assert.ok(adapter.store);
        assert.deepStrictEqual(adapter.steps, host === 'a' ? [] : ['receiveCommands']);
        return adapter;
    }

    const settle = async (): Promise<void> => {
        for (let i = 0; i < 10; i++) {
            await new Promise(resolve => setImmediate(resolve));
        }
    };

    /** Do what js-controller does with everything one host is missing */
    async function sync(from: PairAdapter, to: PairAdapter, start = 0, end = Date.now(), limit = 3): Promise<number> {
        const json = <T>(value: T): T => JSON.parse(JSON.stringify(value)) as T;
        let requests = 0;
        for (const series of json(await from.store.getSeries())) {
            let first = start;
            for (let isFirst = true; first <= end; isFirst = false) {
                requests++;
                const values = json(await from.store.read(series.id, first, end, limit));
                if (values.length) {
                    isFirst && (await to.store.beforeFill!(series, start, end));
                    await to.store.write(series, values);
                }
                if (values.length < limit) {
                    break;
                }
                const last = values.at(-1)!.ts;
                first = last > first ? last : first + 1;
            }
        }
        return requests;
    }

    const send = (adapter: TestAdapter, states: ioBroker.State[], id = ID): void =>
        states.forEach(state => adapter.options.stateChange(id, structuredClone(state)));
    /** Everything a host has, in files and in memory */
    const getAll = (host: 'a' | 'b', adapter?: TestAdapter, id = ID): IobDataEntry[] => {
        const days = fs.readdirSync(dirOf(host)).sort();
        const files = days.map(day => getFilenameForID(dirOf(host), day, id)).filter(file => fs.existsSync(file));
        const stored = files.flatMap(file => JSON.parse(fs.readFileSync(file, 'utf8')) as IobDataEntry[]);
        return [...stored, ...(adapter?.history[id]?.list ?? [])].sort((a, b) => a.ts - b.ts);
    };
    const values = (list: IobDataEntry[]): unknown[] => list.map(({ val }) => val).filter(val => val !== null);
    const nulls = (list: IobDataEntry[]): number => list.filter(({ val }) => val === null).length;

    it('gives the other host everything, also what is only in the memory', async function () {
        const a = await start('a');
        assert.strictEqual(a.store.isNew!(), true);
        // over several days, the last ones are not in the files yet
        const day = 24 * 60 * MINUTE;
        const states = Array.from({ length: 13 }, (_, i) => change(now - (13 - i) * (day / 4), i));
        send(a, states);
        assert.ok(a.history[ID].list.length);
        const b = await start('b');
        await sync(a, b);
        assert.deepStrictEqual(getAll('b', b), getAll('a', a));
        assert.deepStrictEqual(
            values(getAll('b', b)),
            Array.from({ length: 13 }).map((_, i) => i),
        );
        // nothing changes if it is done again
        await sync(a, b);
        assert.deepStrictEqual(getAll('b', b), getAll('a', a));
        assert.deepStrictEqual(fs.readdirSync(dirOf('b')).length, 4);
        await stop(b);
        const next = await start('b');
        assert.strictEqual(next.store.isNew!(), false);
    });

    it('fills the time a host was off, without its own end and start', async function () {
        const at = (seconds: number): number => now + seconds * SECOND;
        const a = await start('a');
        let b = await start('b');
        send(a, [change(at(1), 1), change(at(2), 2)]);
        send(b, [change(at(1), 1), change(at(2), 2)]);
        await stop(b);
        send(a, [change(at(3), 3), change(at(4), 4)]);
        b = await start('b');
        send(a, [change(at(5), 5)]);
        send(b, [change(at(5), 5)]);
        assert.strictEqual(nulls(getAll('b', b)), 3);
        await sync(a, b, now, at(4.5));
        assert.deepStrictEqual(values(getAll('b', b)), [1, 2, 3, 4, 5]);
        assert.strictEqual(nulls(getAll('b', b)), nulls(getAll('a', a)), 'only the start of the other host is left');
        assert.deepStrictEqual(b.logs, []);
    });

    it('tells until when everything is in the files', async function () {
        const a = await start('a');
        a.history[ID].list.length = 0;
        assert.ok(a.store.getStoredUntil() >= now);
        send(a, [change(now - 7, 1), change(now - 9, 2)]);
        assert.strictEqual(a.store.getStoredUntil(), now - 10);
    });

    it('reads a large file only once, and gives a limited number of values', async function () {
        const a = await start('a');
        const midnight = new Date(now - 48 * 60 * MINUTE).setHours(0, 0, 0, 0);
        const count = 50_000;
        // two of them have the same time where the first part ends
        const entries = Array.from({ length: count }, (_, i) => ({
            ts: midnight + (i === 20_000 ? i - 1 : i),
            val: i,
        }));
        const file = getFilenameForID(dirOf('a'), ts2day(midnight), ID);
        fs.mkdirSync(path.dirname(file), { recursive: true });
        fs.writeFileSync(file, JSON.stringify(entries));
        assert.strictEqual((await a.store.read(ID, 0, now, 2_000)).length, 20_001);
        const b = await start('b');
        assert.strictEqual(await sync(a, b, 0, midnight + count, 2_000), 4);
        assert.strictEqual(values(getAll('b', b)).length, count);
    });

    it('keeps the values of a damaged file of this host, and of a name that has other characters', async function () {
        const id = 'javascript.0.a/b*c';
        const a = await start('a', {}, [id]);
        const b = await start('b', {}, [id]);
        const states = [1, 2, 3, 4, 5, 6, 7].map(i => change(now + i, i));
        send(a, states, id);
        send(b, states, id);
        const file = getFilenameForID(dirOf('b'), ts2day(now), id);
        fs.writeFileSync(file, '[{"ts":');
        await sync(a, b, 0, now + 10);
        assert.deepStrictEqual(values(getAll('b', b, id)), [1, 2, 3, 4, 5, 6, 7]);
        assert.ok(b.logs.length && b.logs.every(text => text.includes('Cannot read file')));
        assert.deepStrictEqual(await a.store.getSeries(), [{ id: 'javascript.0.a~b~c' }]);
    });

    it('does the changes of the messages on both hosts', async function () {
        const a = await start('a');
        const b = await start('b');
        const ts = now - 50 * SECOND;
        const tell = async (command: string, message: unknown): Promise<unknown[]> => {
            await new Promise<void>(resolve => {
                a.sendTo = () => resolve();
                a.options.message({ command, message, from: 'test', callback: {} });
            });
            for (const item of a.changes.splice(0)) {
                await b.store.applyChange!(item);
            }
            const list = getAll('a', a).filter(({ val }) => val !== null);
            assert.deepStrictEqual(
                getAll('b', b).filter(({ val }) => val !== null),
                list,
            );
            return values(list);
        };
        const state = (offset: number, val: number): object => ({
            ts: ts + offset,
            val,
            ack: true,
            from: 'test',
            q: 0,
        });
        const states = [state(0, 1), state(1_000, 2), state(2_000, 3)];
        assert.deepStrictEqual(await tell('storeState', { id: ID, state: states }), [1, 2, 3]);
        // without a time both hosts must use the same one
        assert.deepStrictEqual(await tell('storeState', { id: ID, state: { val: 4 } }), [1, 2, 3, 4]);
        assert.deepStrictEqual(await tell('update', { id: ID, state: { ts, val: 7 } }), [7, 2, 3, 4]);
        assert.deepStrictEqual(await tell('delete', { id: ID, state: { ts } }), [2, 3, 4]);
        assert.deepStrictEqual(await tell('deleteRange', [{ id: ID, start: ts, end: ts + 1_500 }]), [3, 4]);
        assert.deepStrictEqual(await tell('deleteAll', [{ id: ID }]), []);
        assert.deepStrictEqual(await tell('getEnabledDPs', {}), []);
        assert.deepStrictEqual(b.changes, [], 'they do not come back');
        assert.deepStrictEqual(b.logs, []);
    });

    it('removes the datapoints of a cleanup on both hosts', async function () {
        const old = 'javascript.0.old';
        const day = ts2day(now - 72 * 60 * MINUTE);
        for (const host of ['a', 'b']) {
            const file = getFilenameForID(dirOf(host), day, old);
            fs.mkdirSync(path.dirname(file), { recursive: true });
            fs.writeFileSync(file, JSON.stringify([{ ts: now - 72 * 60 * MINUTE, val: 1 }]));
        }
        const a = await start('a');
        const b = await start('b');
        Object.assign(a, { getObjectViewAsync: () => Promise.resolve({ rows: [{ id: ID, value: { common: {} } }] }) });
        await a.cleanupOrphaned({
            command: 'cleanupOrphaned',
            message: { confirm: true },
            from: 'test',
            callback() {},
        });
        assert.deepStrictEqual(a.changes, [{ command: 'deleteDatapoints', message: [old] }]);
        await b.store.applyChange!(a.changes[0]);
        for (const host of ['a', 'b']) {
            assert.strictEqual(fs.existsSync(`${dirOf(host)}${day}`), false);
        }
    });

    it('works as before if both hosts have the same directory', async function () {
        const adapter = createAdapter({}) as PairAdapter;
        started.push(adapter);
        const steps: string[] = [];
        adapter.config = { storeDir: `${dirOf('a')}`, writeNulls: false };
        adapter.custom = { [ID]: { enabled: true } };
        fs.mkdirSync(dirOf('a'));
        // an older js-controller cannot keep the files of both hosts the same
        adapter.redundancy = {
            role: 'slave',
            rememberChanges: () => Promise.resolve(void steps.push('remember')),
            whenActive: () => Promise.resolve(void steps.push('active')),
            takeChanges: () => (steps.push('take'), {}),
        };
        await adapter.options.ready();
        await settle();
        assert.deepStrictEqual(steps, ['remember', 'active', 'take']);
        adapter.options.message({
            command: 'storeState',
            message: { id: ID, state: { ts: now, val: 1 } },
            callback() {},
        });
        assert.deepStrictEqual(values(getAll('a', adapter)), [1]);
    });
});
