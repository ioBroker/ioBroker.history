import assert from 'node:assert';

/** Signature of the harness `sendTo` wrapper handed to the test cases */
type SendTo = (target: string, command: string, message: any, callback: (result: any) => void) => void;

/** Shape of the test state objects that are created with a per-datapoint history config */
interface TestStateObject {
    type: 'state';
    common: {
        type: string;
        role: string;
        custom: Record<string, Record<string, unknown>>;
    };
}

let now: number;
let preInitTime: number;
// The harness exposes the Objects/States DB clients as `any`
let objects: any = null;
let states: any = null;

export async function preInit(_objects: any, _states: any, adapterShortName: string): Promise<void> {
    objects = _objects;
    states = _states;
    preInitTime = Date.now();

    const instanceName = `${adapterShortName}.0`;
    let obj: TestStateObject = {
        common: {
            type: 'number',
            role: 'state',
            custom: {},
        },
        type: 'state',
    };
    obj.common.custom[instanceName] = {
        enabled: true,
        changesOnly: true,
        debounce: 0,
        retention: 31536000,
        maxLength: 3,
        changesMinDelta: 0.5,
    };
    await objects.setObjectAsync(`${instanceName}.testValue`, obj);
    obj = {
        common: {
            type: 'number',
            role: 'state',
            custom: {},
        },
        type: 'state',
    };
    obj.common.custom[instanceName] = {
        enabled: true,
        changesOnly: true,
        changesRelogInterval: 10,
        debounceTime: 500,
        retention: 31536000,
        maxLength: 3,
        changesMinDelta: 0.5,
        ignoreBelowNumber: -1,
        ignoreAboveNumber: 100,
        ignoreZero: true,
        aliasId: `${instanceName}.testValueDebounce alias`,
    };
    await objects.setObjectAsync(`${instanceName}.testValueDebounce`, obj);
    obj = {
        common: {
            type: 'number',
            role: 'state',
            custom: {},
        },
        type: 'state',
    };
    obj.common.custom[instanceName] = {
        enabled: true,
        changesOnly: true,
        changesRelogInterval: 10,
        debounceTime: 500,
        retention: 31536000,
        maxLength: 0,
        changesMinDelta: 0.5,
        disableSkippedValueLogging: true,
        ignoreBelowZero: true,
        ignoreAboveNumber: 100,
        storageType: 'Number',
    };
    await objects.setObjectAsync(`${instanceName}.testValueDebounceRaw`, obj);
    obj = {
        common: {
            type: 'number',
            role: 'state',
            custom: {},
        },
        type: 'state',
    };
    obj.common.custom[instanceName] = {
        enabled: true,
        changesOnly: true,
        changesRelogInterval: 10,
        debounceTime: 0,
        blockTime: 1500,
        retention: 31536000,
        maxLength: 3,
        changesMinDelta: 0.5,
        ignoreBelowNumber: -1,
        ignoreAboveNumber: 100,
    };
    await objects.setObjectAsync(`${instanceName}.testValueBlocked`, obj);
    obj = {
        common: {
            type: 'number',
            role: 'state',
            custom: {},
        },
        type: 'state',
    };
    obj.common.custom[instanceName] = {
        enabled: true,
        changesOnly: true,
        changesRelogInterval: 2,
        debounceTime: 0,
        blockTime: 0,
        retention: 31536000,
        maxLength: 3,
    };
    await objects.setObjectAsync(`${instanceName}.testValueRelogStart`, obj);
    // set before the adapter starts and never updated: only the timed relog writes this value
    await states.setStateAsync(`${instanceName}.testValueRelogStart`, { val: 7, ack: true });
}

export function register(
    it: Mocha.TestFunction,
    sendTo: SendTo,
    adapterShortName: string,
    writeNulls: boolean,
    assumeExistingData: number,
    additionalActiveObjects: number,
): void {
    const instanceName = `${adapterShortName}.0`;
    if (writeNulls) adapterShortName += '-writeNulls';
    if (assumeExistingData) adapterShortName += '-existing';

    it(`Test ${adapterShortName}: Setup test objects after start`, function (done) {
        this.timeout(5000);

        objects.setObject(
            `${instanceName}.testValue2`,
            {
                common: {
                    type: 'number',
                    role: 'state',
                },
                type: 'state',
            },
            function () {
                sendTo(
                    instanceName,
                    'enableHistory',
                    {
                        id: `${instanceName}.testValue2`,
                        options: {
                            changesOnly: true,
                            debounce: 0,
                            retention: 31536000,
                            maxLength: 0,
                            changesMinDelta: 0.5,
                            aliasId: `${instanceName}.testValue2-alias`,
                        },
                    },
                    function (result) {
                        assert.strictEqual(result.error, undefined);
                        assert.strictEqual(result.success, true);
                        // wait till adapter receives the new settings
                        setTimeout(function () {
                            done();
                        }, 2000);
                    },
                );
            },
        );
    });

    it(`Test ${adapterShortName}: Check Enabled Points after Enable`, function (done) {
        this.timeout(5000);

        sendTo(instanceName, 'getEnabledDPs', {}, function (result) {
            console.log(JSON.stringify(result));
            assert.strictEqual(Object.keys(result).length, 6 + additionalActiveObjects);
            assert.strictEqual(result[`${instanceName}.testValue`].enabled, true);
            done();
        });
    });

    it(`Test ${adapterShortName}: Timed relog starts without an update of the state`, function (done) {
        this.timeout(15000);

        // the relog interval is 2 s, the first relog comes 1 to 2 s after the start
        setTimeout(() => {
            sendTo(
                instanceName,
                'getHistory',
                {
                    id: `${instanceName}.testValueRelogStart`,
                    options: {
                        start: preInitTime,
                        end: Date.now(),
                        count: 500,
                        aggregate: 'none',
                        removeBorderValues: true,
                    },
                },
                function (result) {
                    console.log(JSON.stringify(result.result, null, 2));
                    const relogged = result.result.filter((state: any) => state.val === 7);
                    assert.ok(relogged.length >= 2, `Expected at least 2 relogged values, got ${relogged.length}`);
                    done();
                },
            );
        }, 5000);
    });
    it(`Test ${adapterShortName}: Write values into DB`, function (done) {
        this.timeout(25000);
        now = Date.now();

        states.setState(`${instanceName}.testValue`, { val: 1, ts: now + 1000 }, function (err) {
            if (err) {
                console.log(err);
            }
            setTimeout(function () {
                states.setState(`${instanceName}.testValue`, { val: 2, ts: now + 10000 }, function (err) {
                    if (err) {
                        console.log(err);
                    }
                    setTimeout(function () {
                        states.setState(`${instanceName}.testValue`, { val: 2, ts: now + 13000 }, function (err) {
                            if (err) {
                                console.log(err);
                            }
                            setTimeout(function () {
                                states.setState(
                                    `${instanceName}.testValue`,
                                    { val: 2, ts: now + 15000 },
                                    function (err) {
                                        if (err) {
                                            console.log(err);
                                        }
                                        setTimeout(function () {
                                            states.setState(
                                                `${instanceName}.testValue`,
                                                { val: 2.2, ts: now + 16000 },
                                                function (err) {
                                                    if (err) {
                                                        console.log(err);
                                                    }
                                                    setTimeout(function () {
                                                        states.setState(
                                                            `${instanceName}.testValue`,
                                                            { val: 2.5, ts: now + 17000 },
                                                            function (err) {
                                                                if (err) {
                                                                    console.log(err);
                                                                }
                                                                setTimeout(function () {
                                                                    states.setState(
                                                                        `${instanceName}.testValue`,
                                                                        { val: '+003.00', ts: now + 19000 },
                                                                        function (err) {
                                                                            if (err) {
                                                                                console.log(err);
                                                                            }
                                                                            setTimeout(function () {
                                                                                states.setState(
                                                                                    `${instanceName}.testValue2`,
                                                                                    { val: 1, ts: now + 12000 },
                                                                                    function (err) {
                                                                                        if (err) {
                                                                                            console.log(err);
                                                                                        }
                                                                                        setTimeout(function () {
                                                                                            states.setState(
                                                                                                `${instanceName}.testValue2`,
                                                                                                {
                                                                                                    val: 3,
                                                                                                    ts: now + 19000,
                                                                                                },
                                                                                                function (err) {
                                                                                                    if (err) {
                                                                                                        console.log(
                                                                                                            err,
                                                                                                        );
                                                                                                    }
                                                                                                    setTimeout(
                                                                                                        done,
                                                                                                        1000,
                                                                                                    );
                                                                                                },
                                                                                            );
                                                                                        }, 100);
                                                                                    },
                                                                                );
                                                                            }, 100);
                                                                        },
                                                                    );
                                                                }, 100);
                                                            },
                                                        );
                                                    }, 100);
                                                },
                                            );
                                        }, 100);
                                    },
                                );
                            }, 100);
                        });
                    }, 100);
                });
            }, 100);
        });
    });

    it(`Test ${adapterShortName}: Read values from DB using GetHistory`, function (done) {
        this.timeout(25000);

        sendTo(
            instanceName,
            'getHistory',
            {
                id: `${instanceName}.testValue`,
                options: {
                    start: now,
                    end: now + 30000,
                    count: 50,
                    aggregate: 'none',
                },
            },
            function (result) {
                console.log(JSON.stringify(result.result, null, 2));
                assert.ok(result.result.length >= 4, `Expected at least 4 entries, got ${result.result.length}`);
                var found = 0;
                for (var i = 0; i < result.result.length; i++) {
                    if (result.result[i].val >= 1 && result.result[i].val <= 3) found++;
                }
                assert.strictEqual(found, 5); // additionally null value by start of adapter.

                sendTo(
                    instanceName,
                    'getHistory',
                    {
                        id: `${instanceName}.testValue`,
                        options: {
                            start: now,
                            end: now + 30000,
                            count: 2,
                            aggregate: 'none',
                        },
                    },
                    function (result) {
                        console.log(JSON.stringify(result.result, null, 2));
                        assert.strictEqual(result.result.length, 2);
                        var found = 0;
                        for (var i = 0; i < result.result.length; i++) {
                            if (result.result[i].val >= 1 && result.result[i].val <= 3) found++;
                        }
                        assert.strictEqual(found, 2);
                        assert.strictEqual(result.result[0].id, undefined);

                        const latestTs = result.result[result.result.length - 1].ts;

                        sendTo(
                            instanceName,
                            'getHistory',
                            {
                                id: `${instanceName}.testValue`,
                                options: {
                                    start: now,
                                    end: now + 30000,
                                    count: 2,
                                    aggregate: 'none',
                                    addId: true,
                                    returnNewestEntries: true,
                                },
                            },
                            function (result) {
                                console.log(JSON.stringify(result.result, null, 2));
                                assert.strictEqual(result.result.length, 2);
                                var found = 0;
                                for (var i = 0; i < result.result.length; i++) {
                                    if (result.result[i].val >= 2.5 && result.result[i].val <= 3) found++;
                                }
                                assert.strictEqual(found, 2);
                                assert.ok(
                                    result.result[0].ts >= latestTs,
                                    `Expected ${result.result[0].ts} >= ${latestTs}`,
                                );
                                assert.strictEqual(result.result[0].id, `${instanceName}.testValue`);
                                done();
                            },
                        );
                    },
                );
            },
        );
    });

    it(`Test ${adapterShortName}: Read average from DB using GetHistory`, function (done) {
        this.timeout(25000);

        sendTo(
            instanceName,
            'getHistory',
            {
                id: `${instanceName}.testValue`,
                options: {
                    start: now + 100,
                    end: now + 30001,
                    count: 2,
                    aggregate: 'average',
                    ignoreNull: true,
                    addId: true,
                },
            },
            function (result) {
                console.log(JSON.stringify(result.result, null, 2));
                if (instanceName !== 'influxdb.0') {
                    assert.strictEqual(result.result.length, 4);
                    assert.strictEqual(result.result[1].val, 1.5);
                    assert.strictEqual(result.result[2].val, 2.57);
                    assert.strictEqual(result.result[3].val, 2.57);
                } else {
                    assert.ok(
                        result.result.length >= 4 && result.result.length <= 5,
                        `Expected length within 4..5, got ${result.result.length}`,
                    );
                    assert.ok(
                        result.result[1].val >= 1 && result.result[1].val <= 1.5,
                        `Expected ${result.result[1].val} within 1..1.5`,
                    );
                    assert.ok(
                        result.result[2].val >= 2 && result.result[2].val <= 3,
                        `Expected ${result.result[2].val} within 2..3`,
                    );
                    assert.ok(
                        result.result[3].val >= 2 && result.result[3].val <= 3,
                        `Expected ${result.result[3].val} within 2..3`,
                    );
                }
                assert.strictEqual(result.result[0].id, `${instanceName}.testValue`);
                done();
            },
        );
    });

    it(`Test ${adapterShortName}: Read average from DB using parallel GetHistory requests`, async function () {
        this.timeout(60000);

        const results = await Promise.all(
            [0, 1, 2, 3, 4].map(
                () =>
                    new Promise<any>(resolve =>
                        sendTo(
                            instanceName,
                            'getHistory',
                            {
                                id: `${instanceName}.testValue`,
                                options: {
                                    start: now + 100,
                                    end: now + 30001,
                                    count: 2,
                                    aggregate: 'average',
                                    ignoreNull: true,
                                },
                            },
                            resolve,
                        ),
                    ),
            ),
        );
        for (const result of results) {
            assert.ok(!result.error, `Unexpected error: ${result.error}`);
            assert.strictEqual(result.result.length, 4);
            assert.strictEqual(result.result[1].val, 1.5);
            assert.strictEqual(result.result[2].val, 2.57);
        }
    });

    it(`Test ${adapterShortName}: Read minmax values from DB using GetHistory`, function (done) {
        this.timeout(10000);

        sendTo(
            instanceName,
            'getHistory',
            {
                id: `${instanceName}.testValue`,
                options: {
                    start: now - 30000,
                    end: now + 30000,
                    count: 4,
                    aggregate: 'minmax',
                    addId: true,
                },
            },
            result => {
                console.log(JSON.stringify(result.result, null, 2));
                assert.ok(result.result.length >= 4, `Expected at least 4 entries, got ${result.result.length}`);
                assert.strictEqual(result.result[0].id, `${instanceName}.testValue`);
                done();
            },
        );
    });

    it(`Test ${adapterShortName}: Read values from DB using GetHistory for aliased testValue2`, function (done) {
        this.timeout(25000);

        sendTo(
            instanceName,
            'getHistory',
            {
                id: `${instanceName}.testValue2`,
                options: {
                    start: now,
                    end: now + 30000,
                    count: 50,
                    aggregate: 'none',
                },
            },
            function (result) {
                console.log(JSON.stringify(result.result, null, 2));
                assert.strictEqual(result.result.length, 2);

                sendTo(
                    instanceName,
                    'getHistory',
                    {
                        id: `${instanceName}.testValue2-alias`,
                        options: {
                            start: now,
                            end: now + 30000,
                            count: 50,
                            aggregate: 'none',
                        },
                    },
                    function (result2) {
                        console.log(JSON.stringify(result2.result, null, 2));
                        assert.strictEqual(result2.result.length, 2);
                        for (var i = 0; i < result2.result.length; i++) {
                            assert.strictEqual(result2.result[i].val, result.result[i].val);
                        }

                        done();
                    },
                );
            },
        );
    });

    function delay(ms: number): Promise<void> {
        return new Promise(resolve => setTimeout(resolve, ms));
    }

    async function logSampleData(stateId: string, waitMultiplier?: number): Promise<void> {
        if (!waitMultiplier) waitMultiplier = 1;
        await states.setStateAsync(stateId, { val: 1 }); // expect logged
        await delay(600 * waitMultiplier);
        await states.setStateAsync(stateId, { val: 2 }); // Expect not logged debounce
        await delay(20 * waitMultiplier);
        await states.setStateAsync(stateId, { val: 2.1 }); // Expect not logged debounce
        await delay(20 * waitMultiplier);
        await states.setStateAsync(stateId, { val: 1.5 }); // Expect not logged debounce
        await delay(20 * waitMultiplier);
        await states.setStateAsync(stateId, { val: 2.3 }); // Expect not logged debounce
        await delay(20 * waitMultiplier);
        await states.setStateAsync(stateId, { val: 2.5 }); // Expect not logged debounce
        await delay(600 * waitMultiplier);
        await states.setStateAsync(stateId, { val: 2.9 }); // Expect logged skipped
        await delay(600 * waitMultiplier);
        await states.setStateAsync(stateId, { val: 3.0 }); // Expect logged
        await delay(600 * waitMultiplier);
        await states.setStateAsync(stateId, { val: 4 }); // Expect logged
        await delay(600 * waitMultiplier);
        await states.setStateAsync(stateId, { val: 4.4 }); // expect logged skipped
        await delay(600 * waitMultiplier);
        await states.setStateAsync(stateId, { val: 5 }); // expect logged
        await delay(20 * waitMultiplier);
        await states.setStateAsync(stateId, { val: 5 }); // expect not logged debounce
        await delay(600 * waitMultiplier);
        await states.setStateAsync(stateId, { val: 5 }); // expect logged skipped
        await delay(600 * waitMultiplier);
        await states.setStateAsync(stateId, { val: 6 }); // expect logged
        await delay(10100);
        for (let i = 1; i < 10; i++) {
            await states.setStateAsync(stateId, { val: 6 + i * 0.05 }); // expect logged skipped
            await delay(70 * waitMultiplier);
        }
        await states.setStateAsync(stateId, { val: 7 }); // expect logged
        await delay(5000);
        await states.setStateAsync(stateId, { val: -5 }); // expect not logged, too low
        await states.setStateAsync(stateId, { val: 101 }); // expect not logged, too high
        await delay(7000);
    }

    it(`Test ${adapterShortName}: Write debounced Raw values into DB`, async function () {
        this.timeout(45000);
        now = Date.now();

        try {
            await logSampleData(`${instanceName}.testValueDebounceRaw`);
        } catch (err) {
            console.log(err);
            assert.ok(!err, `Unexpected error: ${err}`);
        }

        return new Promise<void>(resolve => {
            sendTo(
                instanceName,
                'getHistory',
                {
                    id: `${instanceName}.testValueDebounceRaw`,
                    options: {
                        start: now,
                        end: Date.now(),
                        count: 50,
                        aggregate: 'none',
                    },
                },
                function (result) {
                    console.log(JSON.stringify(result.result, null, 2));
                    assert.ok(result.result.length >= 9, `Expected at least 9 entries, got ${result.result.length}`);
                    assert.strictEqual(result.result[0].val, 1);
                    assert.strictEqual(result.result[1].val, 2.5);
                    assert.strictEqual(result.result[2].val, 3.0);
                    assert.strictEqual(result.result[3].val, 4);
                    assert.strictEqual(result.result[4].val, 5);
                    assert.strictEqual(result.result[5].val, 6);
                    assert.strictEqual(result.result[6].val, 6);
                    assert.strictEqual(result.result[7].val, 7);
                    assert.strictEqual(result.result[8].val, 7);

                    setTimeout(resolve, 2000);
                },
            );
        });
    });

    it(`Test ${adapterShortName}: Write debounced values into DB`, async function () {
        this.timeout(45000);
        now = Date.now();

        try {
            await logSampleData(`${instanceName}.testValueDebounce`);
        } catch (err) {
            console.log(err);
            assert.ok(!err, `Unexpected error: ${err}`);
        }

        return new Promise<void>(resolve => {
            sendTo(
                instanceName,
                'getHistory',
                {
                    id: `${instanceName}.testValueDebounce alias`,
                    options: {
                        start: now,
                        end: Date.now(),
                        count: 50,
                        aggregate: 'none',
                    },
                },
                function (result) {
                    console.log(JSON.stringify(result.result, null, 2));
                    assert.ok(result.result.length >= 12, `Expected at least 12 entries, got ${result.result.length}`);

                    const expectedVals = [1, 2.5, 3, 4, 5, 5, 6, 7, 7];
                    let expectedId = 0;
                    for (let i = 0; i < result.result.length; i++) {
                        console.log(
                            `${i}: check ${result.result[i].val} vs ${expectedVals[expectedId]} (${expectedId})`,
                        );
                        assert.ok(
                            result.result[i].val <= expectedVals[expectedId],
                            `Expected ${result.result[i].val} <= ${expectedVals[expectedId]}`,
                        );
                        if (result.result[i].val === expectedVals[expectedId] && expectedId < expectedVals.length - 1) {
                            expectedId++;
                        }
                    }
                    assert.strictEqual(expectedId, expectedVals.length - 1);

                    resolve();
                },
            );
        });
    });

    it(`Test ${adapterShortName}: Read percentile 50+95 values from DB using GetHistory`, function (done) {
        this.timeout(15000);

        sendTo(
            instanceName,
            'getHistory',
            {
                id: `${instanceName}.testValueDebounce alias`,
                options: {
                    start: now,
                    end: Date.now(),
                    count: 1,
                    aggregate: 'percentile',
                    percentile: 50,
                    removeBorderValues: true,
                    addId: true,
                },
            },
            result => {
                console.log(JSON.stringify(result.result, null, 2));
                if (instanceName !== 'influxdb.0') {
                    assert.strictEqual(result.result.length, 1);
                    assert.strictEqual(result.result[0].val, 5);
                    assert.strictEqual(result.result[0].id, `${instanceName}.testValueDebounce alias`);
                } else {
                    const val = result.result[1] ? result.result[1].val : result.result[0].val;
                    if (process.env.INFLUXDB2) {
                        assert.ok(
                            result.result.length >= 1 && result.result.length <= 3,
                            `Expected length within 1..3, got ${result.result.length}`,
                        );
                        assert.ok(val >= 5 && val <= 7, `Expected ${val} within 5..7`);
                    } else {
                        assert.ok(
                            result.result.length >= 1 && result.result.length <= 2,
                            `Expected length within 1..2, got ${result.result.length}`,
                        );
                        assert.ok(val >= 5 && val <= 7, `Expected ${val} within 5..7`);
                    }
                    assert.strictEqual(result.result[0].id, `${instanceName}.testValueDebounce alias`);
                }

                sendTo(
                    instanceName,
                    'getHistory',
                    {
                        id: `${instanceName}.testValueDebounce alias`,
                        options: {
                            start: now,
                            end: Date.now(),
                            count: 1,
                            aggregate: 'percentile',
                            percentile: 95,
                            removeBorderValues: true,
                            addId: true,
                        },
                    },
                    result => {
                        console.log(JSON.stringify(result.result, null, 2));
                        if (instanceName !== 'influxdb.0') {
                            assert.strictEqual(result.result.length, 1);
                            assert.strictEqual(result.result[0].val, 7);
                        } else {
                            assert.ok(
                                result.result.length >= 1 && result.result.length <= 3,
                                `Expected length within 1..3, got ${result.result.length}`,
                            );
                            assert.strictEqual(result.result[result.result.length - 1].val, 7);
                            assert.strictEqual(result.result[0].id, `${instanceName}.testValueDebounce alias`);
                        }

                        assert.strictEqual(result.result[0].id, `${instanceName}.testValueDebounce alias`);
                        done();
                    },
                );
            },
        );
    });

    it(`Test ${adapterShortName}: Read integral from DB using GetHistory`, function (done) {
        this.timeout(25000);

        sendTo(
            instanceName,
            'getHistory',
            {
                id: `${instanceName}.testValueDebounce`,
                options: {
                    start: now,
                    end: Date.now(),
                    count: 5,
                    aggregate: 'integral',
                    integralUnit: 5,
                    removeBorderValues: true,
                    addId: true,
                },
            },
            function (result) {
                console.log(JSON.stringify(result.result, null, 2));
                if (instanceName !== 'influxdb.0') {
                    assert.strictEqual(result.result.length, 5);
                } else {
                    assert.ok(
                        result.result.length >= 3 && result.result.length <= 5,
                        `Expected length within 3..5, got ${result.result.length}`,
                    );
                }
                assert.strictEqual(result.result[0].id, `${instanceName}.testValueDebounce alias`);
                done();
            },
        );
    });

    it(`Test ${adapterShortName}: Read linear integral from DB using GetHistory`, function (done) {
        this.timeout(25000);

        sendTo(
            instanceName,
            'getHistory',
            {
                id: `${instanceName}.testValueDebounce`,
                options: {
                    start: now,
                    end: Date.now(),
                    count: 5,
                    aggregate: 'integral',
                    integralUnit: 5,
                    integralInterpolation: 'linear',
                    removeBorderValues: true,
                    addId: true,
                },
            },
            function (result) {
                console.log(JSON.stringify(result.result, null, 2));
                if (instanceName !== 'influxdb.0') {
                    assert.strictEqual(result.result.length, 5);
                } else {
                    assert.ok(
                        result.result.length >= 3 && result.result.length <= 6,
                        `Expected length within 3..6, got ${result.result.length}`,
                    );
                }
                assert.strictEqual(result.result[0].id, `${instanceName}.testValueDebounce alias`);
                done();
            },
        );
    });

    it(`Test ${adapterShortName}: Write with 1s block values into DB`, async function () {
        this.timeout(45000);
        now = Date.now();

        try {
            await logSampleData(`${instanceName}.testValueBlocked`, 1.5);
        } catch (err) {
            console.log(err);
            assert.ok(!err, `Unexpected error: ${err}`);
        }

        return new Promise<void>(resolve => {
            sendTo(
                instanceName,
                'getHistory',
                {
                    id: `${instanceName}.testValueBlocked`,
                    options: {
                        start: now,
                        end: Date.now(),
                        count: 50,
                        aggregate: 'none',
                    },
                },
                function (result) {
                    console.log(JSON.stringify(result.result, null, 2));
                    assert.ok(result.result.length >= 9, `Expected at least 9 entries, got ${result.result.length}`);
                    assert.strictEqual(result.result[0].val, 1);
                    assert.ok(result.result[1].val >= 2.3, `Expected ${result.result[1].val} to be at least 2.3`);
                    assert.strictEqual(result.result[2].val, 4);
                    assert.strictEqual(result.result[3].val, 5);
                    assert.strictEqual(result.result[4].val, 6);
                    assert.strictEqual(result.result[5].val, 6);
                    assert.strictEqual(result.result[6].val, 6.45);
                    assert.strictEqual(result.result[7].val, 7);
                    assert.strictEqual(result.result[8].val, 7);

                    resolve();
                },
            );
        });
    });

    it(`Test ${adapterShortName}: Tests with more sample data`, async function () {
        this.timeout(60000);
        const nowSampleI1 = Date.now() - 29 * 60 * 60 * 1000;
        const nowSampleI21 = Date.now() - 28 * 60 * 60 * 1000;
        const nowSampleI22 = Date.now() - 27 * 60 * 60 * 1000;
        const nowSampleI23 = Date.now() - 26 * 60 * 60 * 1000;
        const nowSampleI24 = Date.now() - 25 * 60 * 60 * 1000;

        return new Promise<void>(resolve => {
            sendTo(
                instanceName,
                'storeState',
                {
                    id: `${instanceName}.testValue`,
                    state: [
                        { val: 2.064, ack: true, ts: nowSampleI1 }, //
                        { val: 2.116, ack: true, ts: nowSampleI1 + 6 * 60 * 1000 },
                        { val: 2.028, ack: true, ts: nowSampleI1 + 12 * 60 * 1000 },
                        { val: 2.126, ack: true, ts: nowSampleI1 + 18 * 60 * 1000 },
                        { val: 2.041, ack: true, ts: nowSampleI1 + 24 * 60 * 1000 },
                        { val: 2.051, ack: true, ts: nowSampleI1 + 30 * 60 * 1000 },

                        { val: -2, ack: true, ts: nowSampleI21 }, // 10s none = 50.0
                        { val: 10, ack: true, ts: nowSampleI21 + 10 * 1000 },
                        { val: 7, ack: true, ts: nowSampleI21 + 20 * 1000 },
                        { val: 17, ack: true, ts: nowSampleI21 + 30 * 1000 },
                        { val: 15, ack: true, ts: nowSampleI21 + 40 * 1000 },
                        { val: 4, ack: true, ts: nowSampleI21 + 50 * 1000 },

                        { val: 19, ack: true, ts: nowSampleI22 }, // 10s none = 43
                        { val: 4, ack: true, ts: nowSampleI22 + 10 * 1000 },
                        { val: -3, ack: true, ts: nowSampleI22 + 20 * 1000 },
                        { val: 19, ack: true, ts: nowSampleI22 + 30 * 1000 },
                        { val: 13, ack: true, ts: nowSampleI22 + 40 * 1000 },
                        { val: 1, ack: true, ts: nowSampleI22 + 50 * 1000 },

                        { val: -2, ack: true, ts: nowSampleI23 }, // 10s linear = 25
                        { val: 7, ack: true, ts: nowSampleI23 + 20 * 1000 },
                        { val: 4, ack: true, ts: nowSampleI23 + 50 * 1000 },

                        { val: 4, ack: true, ts: nowSampleI24 + 10 * 1000 }, // 10s linear = 32.5
                        { val: -3, ack: true, ts: nowSampleI24 + 20 * 1000 },
                        { val: 19, ack: true, ts: nowSampleI24 + 30 * 1000 },
                        { val: 1, ack: true, ts: nowSampleI24 + 50 * 1000 },
                    ],
                },
                function (result) {
                    assert.strictEqual(result.success, true);

                    setTimeout(() => {
                        sendTo(
                            instanceName,
                            'getHistory',
                            {
                                id: `${instanceName}.testValue`,
                                options: {
                                    start: nowSampleI1,
                                    end: nowSampleI1 + 30 * 60 * 1000,
                                    count: 1,
                                    aggregate: 'integral',
                                    removeBorderValues: true,
                                    integralUnit: 1,
                                    integralInterpolation: 'none',
                                },
                            },
                            function (result) {
                                console.log(`Sample I1-1: ${JSON.stringify(result.result, null, 2)}`);
                                if (instanceName !== 'influxdb.0') {
                                    assert.strictEqual(result.result.length, 1);
                                    if (assumeExistingData) {
                                        assert.ok(
                                            result.result[0].val >= 3700 && result.result[0].val <= 3755,
                                            `Expected ${result.result[0].val} within 3700..3755`,
                                        );
                                    } else {
                                        assert.ok(
                                            result.result[0].val >= 3700 && result.result[0].val <= 3800,
                                            `Expected ${result.result[0].val} within 3700..3800`,
                                        );
                                    }
                                } else {
                                    if (assumeExistingData) {
                                        assert.ok(
                                            result.result.length >= 2 && result.result.length <= 3,
                                            `Expected length within 2..3, got ${result.result.length}`,
                                        );
                                        if (process.env.INFLUXDB2) {
                                            //expect((result.result[0].val + result.result[1].val)).to.be.within(3780, 4000);
                                        } else {
                                            //expect(result.result[0].val).to.be.within(2980, 3000);
                                        }
                                    } else {
                                        assert.strictEqual(result.result.length, 2);
                                        if (process.env.INFLUXDB2) {
                                            const sum = result.result[0].val + result.result[1].val;
                                            assert.ok(sum >= 2980 && sum <= 3000, `Expected ${sum} within 2980..3000`);
                                        } else {
                                            assert.strictEqual(
                                                parseFloat((result.result[0].val + result.result[1].val).toFixed(2)),
                                                3732.66,
                                            );
                                        }
                                    }
                                }
                                // Result Influxdb1 Doku = 3732.66

                                sendTo(
                                    instanceName,
                                    'getHistory',
                                    {
                                        id: `${instanceName}.testValue`,
                                        options: {
                                            start: nowSampleI1,
                                            end: nowSampleI1 + 30 * 60 * 1000,
                                            count: 1,
                                            aggregate: 'integral',
                                            removeBorderValues: true,
                                            integralUnit: 60,
                                            integralInterpolation: 'none',
                                        },
                                    },
                                    function (result) {
                                        console.log(`Sample I1-60: ${JSON.stringify(result.result, null, 2)}`);
                                        if (instanceName !== 'influxdb.0') {
                                            assert.strictEqual(result.result.length, 1);
                                            if (assumeExistingData) {
                                                assert.ok(
                                                    result.result[0].val < 62.25,
                                                    `Expected ${result.result[0].val} < 62.25`,
                                                );
                                            } else {
                                                assert.strictEqual(result.result[0].val, 62.25);
                                            }
                                        } else {
                                            if (assumeExistingData) {
                                                assert.strictEqual(result.result.length, 3);
                                                //expect(result.result[1].val).to.be.within(40, 65);
                                            } else {
                                                assert.strictEqual(result.result.length, 2);
                                                if (process.env.INFLUXDB2) {
                                                    const sum = parseFloat(
                                                        (result.result[0].val + result.result[1].val).toFixed(2),
                                                    );
                                                    assert.ok(sum >= 49 && sum <= 50, `Expected ${sum} within 49..50`);
                                                } else {
                                                    assert.strictEqual(
                                                        parseFloat(
                                                            (result.result[0].val + result.result[1].val).toFixed(2),
                                                        ),
                                                        62.21,
                                                    );
                                                }
                                            }
                                        }
                                        // Result Influxdb1 Doku = 62.211

                                        sendTo(
                                            instanceName,
                                            'getHistory',
                                            {
                                                id: `${instanceName}.testValue`,
                                                options: {
                                                    start: nowSampleI21,
                                                    end: nowSampleI21 + 60 * 1000,
                                                    count: 1,
                                                    aggregate: 'integral',
                                                    removeBorderValues: true,
                                                    integralUnit: 10,
                                                    integralInterpolation: 'none',
                                                },
                                            },
                                            function (result) {
                                                console.log(`Sample I21: ${JSON.stringify(result.result, null, 2)}`);
                                                if (instanceName !== 'influxdb.0') {
                                                    assert.strictEqual(result.result.length, 1);
                                                    assert.strictEqual(result.result[0].val, 51);
                                                } else {
                                                    assert.ok(
                                                        result.result.length >= 1 && result.result.length <= 2,
                                                        `Expected length within 1..2, got ${result.result.length}`,
                                                    );
                                                    const sum =
                                                        result.result[0].val +
                                                        (result.result[1] ? result.result[1].val : 0);
                                                    assert.ok(sum >= 30 && sum <= 50, `Expected ${sum} within 30..50`);
                                                }
                                                // Result Influxdb21 Doku = 50.0

                                                sendTo(
                                                    instanceName,
                                                    'getHistory',
                                                    {
                                                        id: `${instanceName}.testValue`,
                                                        options: {
                                                            start: nowSampleI22,
                                                            end: nowSampleI22 + 60 * 1000,
                                                            count: 1,
                                                            aggregate: 'integral',
                                                            removeBorderValues: true,
                                                            integralUnit: 10,
                                                            integralInterpolation: 'none',
                                                        },
                                                    },
                                                    function (result) {
                                                        console.log(
                                                            `Sample I22: ${JSON.stringify(result.result, null, 2)}`,
                                                        );
                                                        if (instanceName !== 'influxdb.0') {
                                                            assert.strictEqual(result.result.length, 1);
                                                            assert.strictEqual(result.result[0].val, 53);
                                                        } else {
                                                            assert.ok(
                                                                result.result.length >= 1 && result.result.length <= 2,
                                                                `Expected length within 1..2, got ${result.result.length}`,
                                                            );
                                                            const sum =
                                                                result.result[0].val +
                                                                (result.result[1] ? result.result[1].val : 0);
                                                            assert.ok(
                                                                sum >= 27 && sum <= 43,
                                                                `Expected ${sum} within 27..43`,
                                                            );
                                                        }
                                                        // Result Influxdb22 Doku = 43

                                                        sendTo(
                                                            instanceName,
                                                            'getHistory',
                                                            {
                                                                id: `${instanceName}.testValue`,
                                                                options: {
                                                                    start: nowSampleI23,
                                                                    end: nowSampleI23 + 60 * 1000,
                                                                    count: 1,
                                                                    aggregate: 'integral',
                                                                    removeBorderValues: true,
                                                                    integralUnit: 10,
                                                                    integralInterpolation: 'linear',
                                                                },
                                                            },
                                                            function (result) {
                                                                console.log(
                                                                    `Sample I23: ${JSON.stringify(result.result, null, 2)}`,
                                                                );
                                                                if (instanceName !== 'influxdb.0') {
                                                                    assert.strictEqual(result.result.length, 1);
                                                                    assert.strictEqual(result.result[0].val, 25.5);
                                                                } else {
                                                                    assert.ok(
                                                                        result.result.length >= 1 &&
                                                                            result.result.length <= 2,
                                                                        `Expected length within 1..2, got ${result.result.length}`,
                                                                    );
                                                                    if (process.env.INFLUXDB2) {
                                                                        //expect(result.result[0].val).to.be.equal(25.5);
                                                                    } else {
                                                                        assert.strictEqual(result.result[0].val, 34.5);
                                                                    }
                                                                }
                                                                // Result Influxdb23 Doku = 25.0

                                                                sendTo(
                                                                    instanceName,
                                                                    'getHistory',
                                                                    {
                                                                        id: `${instanceName}.testValue`,
                                                                        options: {
                                                                            start: nowSampleI24,
                                                                            end: nowSampleI24 + 60 * 1000,
                                                                            count: 1,
                                                                            aggregate: 'integral',
                                                                            removeBorderValues: true,
                                                                            integralUnit: 10,
                                                                            integralInterpolation: 'linear',
                                                                        },
                                                                    },
                                                                    function (result) {
                                                                        console.log(
                                                                            `Sample I24: ${JSON.stringify(result.result, null, 2)}`,
                                                                        );
                                                                        if (instanceName !== 'influxdb.0') {
                                                                            assert.strictEqual(result.result.length, 1);
                                                                            if (assumeExistingData) {
                                                                                assert.ok(
                                                                                    result.result[0].val >= 31 &&
                                                                                        result.result[0].val <= 32,
                                                                                    `Expected ${result.result[0].val} within 31..32`,
                                                                                );
                                                                            } else {
                                                                                assert.ok(
                                                                                    result.result[0].val >= 32 &&
                                                                                        result.result[0].val <= 33.5,
                                                                                    `Expected ${result.result[0].val} within 32..33.5`,
                                                                                );
                                                                            }
                                                                        } else {
                                                                            assert.ok(
                                                                                result.result.length >= 1 &&
                                                                                    result.result.length <= 2,
                                                                                `Expected length within 1..2, got ${result.result.length}`,
                                                                            );
                                                                            if (process.env.INFLUXDB2) {
                                                                                //expect(result.result[0].val).to.be.equal(25.5);
                                                                            } else {
                                                                                if (assumeExistingData) {
                                                                                    assert.ok(
                                                                                        result.result[0].val >= 31 &&
                                                                                            result.result[0].val <= 34,
                                                                                        `Expected ${result.result[0].val} within 31..34`,
                                                                                    );
                                                                                } else {
                                                                                    assert.ok(
                                                                                        result.result[0].val >= 32 &&
                                                                                            result.result[0].val <=
                                                                                                33.5,
                                                                                        `Expected ${result.result[0].val} within 32..33.5`,
                                                                                    );
                                                                                }
                                                                            }
                                                                        }
                                                                        // Result Influxdb24 Doku = 32.5

                                                                        sendTo(
                                                                            instanceName,
                                                                            'getHistory',
                                                                            {
                                                                                id: `${instanceName}.testValue`,
                                                                                options: {
                                                                                    start: nowSampleI22,
                                                                                    end: nowSampleI22 + 60 * 1000,
                                                                                    count: 1,
                                                                                    aggregate: 'quantile',
                                                                                    quantile: 0.8,
                                                                                },
                                                                            },
                                                                            function (result) {
                                                                                console.log(
                                                                                    `Sample I22-Quantile: ${JSON.stringify(result.result, null, 2)}`,
                                                                                );
                                                                                if (instanceName !== 'influxdb.0') {
                                                                                    assert.strictEqual(
                                                                                        result.result.length,
                                                                                        3,
                                                                                    );
                                                                                    assert.strictEqual(
                                                                                        result.result[1].val,
                                                                                        19,
                                                                                    );
                                                                                } else {
                                                                                    assert.ok(
                                                                                        result.result.length >= 3 &&
                                                                                            result.result.length <= 4,
                                                                                        `Expected length within 3..4, got ${result.result.length}`,
                                                                                    );
                                                                                    assert.ok(
                                                                                        result.result[1].val >= 4 &&
                                                                                            result.result[1].val <= 19,
                                                                                        `Expected ${result.result[1].val} within 4..19`,
                                                                                    );
                                                                                }

                                                                                resolve();
                                                                            },
                                                                        );
                                                                    },
                                                                );
                                                            },
                                                        );
                                                    },
                                                );
                                            },
                                        );
                                    },
                                );
                            },
                        );
                    }, 1000);
                },
            );
        });
    });

    it(`Test ${adapterShortName}: Read data two weeks around now GetHistory`, function (done) {
        this.timeout(25000);

        const start1week = Date.now() - 7 * 24 * 60 * 60 * 1000;

        sendTo(
            instanceName,
            'getHistory',
            {
                id: `${instanceName}.testValue`,
                options: {
                    start: start1week,
                    end: start1week + 7 * 24 * 60 * 60 * 1000,
                    step: 24 * 60 * 60 * 1000,
                    aggregate: 'integral',
                    integralUnit: 3600,
                    addId: true,
                },
            },
            function (result) {
                console.log(JSON.stringify(result.result, null, 2));
                assert.strictEqual(result.result.length, 4);
                assert.strictEqual(result.result[0].id, `${instanceName}.testValue`);
                done();
            },
        );
    });

    it(`Test ${adapterShortName}: Remove Alias-ID`, function (done) {
        this.timeout(5000);

        sendTo(
            instanceName,
            'enableHistory',
            {
                id: `${instanceName}.testValue2`,
                options: {
                    aliasId: '',
                },
            },
            function (result) {
                assert.strictEqual(result.error, undefined);
                assert.strictEqual(result.success, true);
                // wait till adapter receives the new settings
                setTimeout(function () {
                    done();
                }, 2000);
            },
        );
    });
    it(`Test ${adapterShortName}: Add Alias-ID again`, function (done) {
        this.timeout(5000);

        sendTo(
            instanceName,
            'enableHistory',
            {
                id: `${instanceName}.testValue2`,
                options: {
                    aliasId: 'this.is.a.test-value',
                },
            },
            function (result) {
                assert.strictEqual(result.error, undefined);
                assert.strictEqual(result.success, true);
                // wait till adapter receives the new settings
                setTimeout(function () {
                    done();
                }, 2000);
            },
        );
    });
    it(`Test ${adapterShortName}: Change Alias-ID`, function (done) {
        this.timeout(5000);

        sendTo(
            instanceName,
            'enableHistory',
            {
                id: `${instanceName}.testValue2`,
                options: {
                    aliasId: 'this.is.another.test-value',
                },
            },
            function (result) {
                assert.strictEqual(result.error, undefined);
                assert.strictEqual(result.success, true);
                // wait till adapter receives the new settings
                setTimeout(function () {
                    done();
                }, 2000);
            },
        );
    });

    it(`Test ${adapterShortName}: Disable Datapoint again`, function (done) {
        this.timeout(5000);

        sendTo(
            instanceName,
            'disableHistory',
            {
                id: `${instanceName}.testValue`,
            },
            function (result) {
                assert.strictEqual(result.error, undefined);
                assert.strictEqual(result.success, true);
                setTimeout(done, 2000);
            },
        );
    });
    it(`Test ${adapterShortName}: Check Enabled Points after Disable`, function (done) {
        this.timeout(5000);

        sendTo(instanceName, 'getEnabledDPs', {}, function (result) {
            console.log(JSON.stringify(result));
            assert.strictEqual(Object.keys(result).length, 5 + additionalActiveObjects);
            done();
        });
    });

    it(`Test ${adapterShortName}: Enable testValue Datapoint again`, function (done) {
        this.timeout(5000);

        sendTo(
            instanceName,
            'enableHistory',
            {
                id: `${instanceName}.testValue`,
            },
            function (result) {
                assert.strictEqual(result.error, undefined);
                assert.strictEqual(result.success, true);
                setTimeout(done, 2000);
            },
        );
    });

    it(`Test ${adapterShortName}: Check for written Null values`, function (done) {
        this.timeout(25000);

        sendTo(
            instanceName,
            'getHistory',
            {
                id: `${instanceName}.testValue`,
                options: {
                    start: preInitTime,
                    count: 500,
                    aggregate: 'none',
                },
            },
            function (result) {
                console.log(JSON.stringify(result.result, null, 2));
                assert.ok(result.result.length >= 5, `Expected at least 5 entries, got ${result.result.length}`);
                var found = 0;
                for (var i = 0; i < result.result.length; i++) {
                    if (result.result[i].val === null) found++;
                }
                if (writeNulls) {
                    assert.strictEqual(found, 3);
                } else {
                    assert.strictEqual(found, 0);
                }

                done();
            },
        );
    });

    it(`Test ${adapterShortName}: Check for written Data in general`, function (done) {
        this.timeout(25000);

        sendTo(
            instanceName,
            'getHistory',
            {
                id: `${instanceName}.testValue`,
                options: {
                    count: 500,
                    aggregate: 'none',
                },
            },
            function (result) {
                console.log(JSON.stringify(result.result, null, 2));
                const expectedMin = (writeNulls ? 3 : 0) + (assumeExistingData + 1) * 30;
                assert.ok(
                    result.result.length >= expectedMin,
                    `Expected at least ${expectedMin} entries, got ${result.result.length}`,
                );

                done();
            },
        );
    });

    it(`Test ${adapterShortName}: Read minmax values from DB using GetHistory with 1mio slices`, function (done) {
        this.timeout(20000);

        sendTo(
            instanceName,
            'getHistory',
            {
                id: `${instanceName}.testValue`,
                options: {
                    start: Date.now() - 7 * 24 * 60 * 60 * 1000,
                    end: Date.now(),
                    count: 1000000,
                    limit: 1000000,
                    aggregate: 'minmax',
                    addId: true,
                },
            },
            result => {
                console.log(JSON.stringify(result.result, null, 2));
                assert.ok(result.result.length >= 4, `Expected at least 4 entries, got ${result.result.length}`);
                assert.strictEqual(result.result[0].id, `${instanceName}.testValue`);
                done();
            },
        );
    });

    it(`Test ${adapterShortName}: storeState and getHistory for unknown Id`, function (done) {
        this.timeout(25000);

        const customNow = Date.now();
        sendTo(
            instanceName,
            'storeState',
            {
                id: `my.own.unknown.value-${customNow}`,
                state: [
                    { val: 1, ack: true, ts: customNow - 5000 },
                    { val: 2, ack: true, ts: customNow - 4000 },
                    { val: 3, ack: true, ts: customNow - 3000 },
                ],
            },
            function (result) {
                assert.strictEqual(result.success, true);
                assert.strictEqual(result.successCount, 3);

                setTimeout(() => {
                    sendTo(
                        instanceName,
                        'getHistory',
                        {
                            id: `my.own.unknown.value-${customNow}`,
                            options: {
                                start: customNow - 10000,
                                count: 500,
                                aggregate: 'none',
                            },
                        },
                        function (result) {
                            console.log(JSON.stringify(result.result, null, 2));
                            assert.strictEqual(result.result.length, 3);

                            done();
                        },
                    );
                }, 1000);
            },
        );
    });

    it(`Test ${adapterShortName}: getHistory returns the oldest or newest entries from files`, async function () {
        this.timeout(25000);

        const id = `my.own.order.value-${Date.now()}`;
        const hour = 3600000;
        const base = Date.now() - 60 * 24 * hour;
        // 1000 hourly values over ~42 days: the first 961 are moved to the day files, the rest stays in RAM
        const state = [];
        for (let i = 0; i < 1000; i++) {
            state.push({ val: i, ack: true, ts: base + i * hour });
        }
        const getHistory = (options: Record<string, any>): Promise<any> =>
            new Promise(resolve => sendTo(instanceName, 'getHistory', { id, options }, resolve));

        const stored: any = await new Promise(resolve => sendTo(instanceName, 'storeState', { id, state }, resolve));
        assert.strictEqual(stored.success, true);

        // the oldest entry, even if only one is requested
        let result = await getHistory({ start: base - 1000, end: Date.now(), aggregate: 'none', limit: 1 });
        assert.deepStrictEqual(
            result.result.map((item: any) => item.val),
            [0],
        );

        result = await getHistory({ start: base - 1000, end: Date.now(), aggregate: 'none', count: 3 });
        assert.deepStrictEqual(
            result.result.map((item: any) => item.val),
            [0, 1, 2],
        );

        // the newest entry from RAM
        result = await getHistory({
            start: base - 1000,
            end: Date.now(),
            aggregate: 'none',
            count: 1,
            returnNewestEntries: true,
        });
        assert.deepStrictEqual(
            result.result.map((item: any) => item.val),
            [999],
        );

        // the newest entries before "end" from the files
        result = await getHistory({
            start: base - 1000,
            end: base + 500 * hour + 1,
            aggregate: 'none',
            count: 2,
            returnNewestEntries: true,
        });
        assert.deepStrictEqual(
            result.result.map((item: any) => item.val),
            [499, 500],
        );
    });

    it(`Test ${adapterShortName}: storeState error for unknown Id with rules parameter`, function (done) {
        this.timeout(25000);

        const customNow2 = Date.now();
        sendTo(
            instanceName,
            'storeState',
            {
                id: `my.own.unknown.value-${customNow2}`,
                rules: true,
                state: [
                    { val: 1, ack: true, ts: customNow2 - 5000 },
                    { val: 2, ack: true, ts: customNow2 - 4000 },
                    '37',
                ],
            },
            function (result) {
                assert.ok(!result.success, `Expected success to be falsy, got ${result.success}`);
                assert.strictEqual(result.successCount, 0);
                assert.strictEqual(result.error, '3 errors happened while storing data');
                assert.ok(Array.isArray(result.errors), 'Expected result.errors to be an array');
                assert.ok(
                    result.errors[0].endsWith(
                        ` not enabled for my.own.unknown.value-${customNow2}, so can not apply the rules as requested`,
                    ),
                    `Unexpected error message: ${result.errors[0]}`,
                );
                assert.strictEqual(result.errors[2], `State "37" for my.own.unknown.value-${customNow2} is not valid`);

                done();
            },
        );
    });

    it(`Test ${adapterShortName}: Statistics and cleanup of datapoints that are not logged`, async function () {
        this.timeout(25000);

        const statsNow = Date.now();
        // an existing state without history config: its values are reachable, but nobody logs them
        const disabledId = `${instanceName}.statsValue-${statsNow}`;
        await objects.setObjectAsync(disabledId, {
            type: 'state',
            common: { type: 'number', role: 'state', read: true, write: true, name: 'stats' },
            native: {},
        });
        // a value of a state that does not exist at all
        const missingId = `my.own.orphan.value-${statsNow}`;

        const send = (command: string, message: any): Promise<any> =>
            new Promise(resolve => sendTo(instanceName, command, message, resolve));

        for (const id of [disabledId, missingId]) {
            const result = await send('storeState', {
                id,
                state: [
                    { val: 1, ack: true, ts: statsNow - 3000 },
                    { val: 2, ack: true, ts: statsNow - 2000 },
                    { val: 3, ack: true, ts: statsNow - 1000 },
                ],
            });
            assert.strictEqual(result.success, true);
        }

        const stats = await send('getDpStatistics', {});
        assert.strictEqual(stats.success, true);
        const disabled = stats.result.find((stat: any) => stat.id === disabledId);
        const missing = stats.result.find((stat: any) => stat.id === missingId);
        const active = stats.result.find((stat: any) => stat.id === `${instanceName}.testValue`);
        assert.ok(disabled, `${disabledId} is missing in the statistics`);
        assert.ok(missing, `${missingId} is missing in the statistics`);
        assert.ok(active, `${instanceName}.testValue is missing in the statistics`);
        assert.strictEqual(disabled.status, 'loggingDisabled');
        assert.strictEqual(disabled.type, 'Number');
        assert.strictEqual(disabled.count, 3);
        assert.strictEqual(disabled.firstTs, statsNow - 3000);
        assert.strictEqual(disabled.lastTs, statsNow - 1000);
        assert.strictEqual(missing.status, 'objectMissing');
        assert.strictEqual(missing.type, null);
        assert.strictEqual(active.status, 'active');
        assert.ok(active.count > 0, 'testValue has no values');
        assert.ok(active.bytes > 0 && active.files > 0, 'the files of testValue were not found');
        assert.strictEqual(stats.summary.datapoints, stats.result.length);
        assert.ok(!stats.result.some((stat: any) => 'paths' in stat), 'the file paths must not be sent');

        // without confirmation nothing is deleted
        const preview = await send('cleanupOrphaned', { scope: { objectMissing: false, loggingDisabled: true } });
        assert.strictEqual(preview.dryRun, true);
        assert.ok(preview.items.some((item: any) => item.id === disabledId));
        assert.ok(preview.items.every((item: any) => item.status === 'loggingDisabled'));
        let raw = await send('getRawEntries', { id: disabledId });
        assert.strictEqual(raw.total, 3);

        const cleanup = await send('cleanupOrphaned', {
            scope: { objectMissing: false, loggingDisabled: true },
            confirm: true,
        });
        assert.strictEqual(cleanup.dryRun, false);
        assert.deepStrictEqual(cleanup.failed, []);
        raw = await send('getRawEntries', { id: disabledId });
        assert.strictEqual(raw.total, 0);
        // the deleted state was out of scope, so its values must still be there
        raw = await send('getRawEntries', { id: missingId });
        assert.strictEqual(raw.total, 3);
    });

    it(`Test ${adapterShortName}: getRawEntries reads windows and pages without counting, over files and RAM`, async function () {
        this.timeout(25000);

        const rawNow = Date.now();
        const id = `my.own.export.value-${rawNow}`;
        // 2500 values 100 s apart, about three days: every 961st value moves the values in RAM into the day
        // files (`maxLength` is 960), so the first 1922 are on the disk and the rest is still in RAM
        const first = rawNow - 10 * 24 * 3600000;
        const state = Array.from({ length: 2500 }, (_, i) => ({ ts: first + i * 100000, val: i, ack: true }));
        const all = state.map(s => s.ts);

        const send = (command: string, message: any): Promise<any> =>
            new Promise(resolve => sendTo(instanceName, command, message, resolve));

        const stored = await send('storeState', { id, state });
        assert.strictEqual(stored.success, true);
        assert.strictEqual(stored.successCount, 2500);

        // the first request of an export: the first entry and the number of all entries
        const probe = await send('getRawEntries', { id, sort: 'asc', limit: 1 });
        assert.strictEqual(probe.total, 2500);
        assert.strictEqual(probe.truncated, false);
        assert.deepStrictEqual(
            probe.result.map((e: any) => e.ts),
            [first],
        );

        // a window: start and end are inclusive, and nothing is counted
        const window = await send('getRawEntries', {
            id,
            start: all[10],
            end: all[20],
            sort: 'asc',
            limit: 100,
            noTotal: true,
        });
        assert.strictEqual(window.error, undefined);
        assert.strictEqual(window.total, undefined);
        assert.strictEqual(window.truncated, undefined);
        assert.deepStrictEqual(
            window.result.map((e: any) => e.ts),
            all.slice(10, 21),
        );
        assert.strictEqual(window.result[0].val, 10);

        // the adapter caps the page size and says so in `limit`
        const everything = await send('getRawEntries', { id, sort: 'asc', limit: 100000, noTotal: true });
        assert.strictEqual(everything.limit, 5000);
        assert.deepStrictEqual(
            everything.result.map((e: any) => e.ts),
            all,
        );

        // pages without counting: across the border between the files and RAM, and from the newest end
        const page = await send('getRawEntries', { id, sort: 'asc', limit: 5, offset: 1920, noTotal: true });
        assert.deepStrictEqual(
            page.result.map((e: any) => e.ts),
            all.slice(1920, 1925),
        );
        const newest = await send('getRawEntries', { id, sort: 'desc', limit: 3, noTotal: true });
        assert.deepStrictEqual(
            newest.result.map((e: any) => e.ts),
            all.slice(-3).reverse(),
        );
        const open = await send('getRawEntries', { id, start: all[2495], sort: 'asc', limit: 100, noTotal: true });
        assert.deepStrictEqual(
            open.result.map((e: any) => e.ts),
            all.slice(2495),
        );
    });

    it(`Test ${adapterShortName}: A lower limit of 0 filters and the datapoint round is used by getHistory`, async function () {
        this.timeout(15000);

        const id = `${instanceName}.testValueLimitZero-${Date.now()}`;
        const send = (command: string, message: any): Promise<any> =>
            new Promise(resolve => sendTo(instanceName, command, message, resolve));

        await objects.setObjectAsync(id, { type: 'state', common: { type: 'number', role: 'state' }, native: {} });
        // the texts as the admin dialog stores them, '0' also for the migrated "ignore values below zero"
        const enabled = await send('enableHistory', {
            id,
            options: {
                changesOnly: false,
                debounceTime: 0,
                blockTime: 0,
                ignoreBelowNumber: '0',
                ignoreBelowZero: true,
                round: '1',
                aliasId: `${id}-alias`,
            },
        });
        assert.strictEqual(enabled.success, true);
        await new Promise(resolve => setTimeout(resolve, 2000));

        const start = Date.now() - 1000;
        for (const [i, val] of [-1, 0, 1.234, -0.5, 2.26].entries()) {
            await states.setStateAsync(id, { val, ack: true, ts: start + 100 + i * 100 });
        }
        await new Promise(resolve => setTimeout(resolve, 1000));

        // by the real ID: the round is looked up after the alias is resolved
        const history = await send('getHistory', { id, options: { start, end: Date.now(), aggregate: 'none' } });
        assert.deepStrictEqual(
            history.result.map((e: any) => e.val),
            [0, 1.2, 2.3],
        );

        const unrounded = await send('getHistory', {
            id: `${id}-alias`,
            options: { start, end: Date.now(), aggregate: 'none', round: 3 },
        });
        assert.deepStrictEqual(
            unrounded.result.map((e: any) => e.val),
            [0, 1.234, 2.26],
        );
    });
}
