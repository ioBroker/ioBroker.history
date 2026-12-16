import assert from 'node:assert';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { healthFindings, isCorruptError, noteStoreFailed } from '../src/lib/health';
import type { CorruptFile, HealthFinding } from '../src/lib/health';
import { readRawEntries } from '../src/lib/rawEntries';
import { getFilenameForID } from '../src/lib/getHistory';

const MINUTE = 60_000;
const NOW = Date.UTC(2026, 11, 16, 12, 0, 0);

/** Every text in every language, without a placeholder left */
function assertTexts(findings: HealthFinding[]): void {
    for (const finding of findings) {
        for (const texts of [finding.title, finding.message]) {
            assert.strictEqual(Object.keys(texts).length, 11);
            assert.ok(
                Object.values(texts).every(text => text && !/\{\w+\}/.test(text)),
                JSON.stringify(texts),
            );
        }
    }
}

describe('Findings for the system health of admin', function () {
    it('reports nothing while all is well', function () {
        assert.deepStrictEqual(healthFindings({ storeFailed: null, corruptFiles: [] }), []);
    });

    it('reports failing writes as an error, with since when and the lost values', function () {
        let failure = noteStoreFailed(
            null,
            '/opt/iobroker/iobroker-data/history/',
            new Error('EACCES: permission denied'),
            3,
            NOW - 10 * MINUTE,
        );
        failure = noteStoreFailed(
            failure,
            '/opt/iobroker/iobroker-data/history/',
            new Error('ENOSPC: no space left on device'),
            2,
            NOW,
        );
        assert.strictEqual(failure.since, NOW - 10 * MINUTE);
        assert.strictEqual(failure.lost, 5);
        assert.strictEqual(failure.error, 'ENOSPC: no space left on device');

        const [finding] = healthFindings({ storeFailed: failure, corruptFiles: [] });
        assert.strictEqual(finding.check, 'storeFailed');
        assert.strictEqual(finding.severity, 'error');
        assert.strictEqual(finding.lens, 'running');
        const since = new Date(NOW - 10 * MINUTE).toLocaleString('en', { dateStyle: 'short', timeStyle: 'short' });
        assert.strictEqual(
            finding.message.en,
            `Since ${since}, the values cannot be written to /opt/iobroker/iobroker-data/history/: ENOSPC: no space left on device. 5 values are lost.`,
        );
        assertTexts([finding]);

        // the directory could not be created: nothing lost yet
        const [noDir] = healthFindings({
            storeFailed: noteStoreFailed(null, '/x/', 'EACCES', 0, NOW),
            corruptFiles: [],
        });
        assert.ok(!noDir.message.en.includes('lost'), noDir.message.en);
        assertTexts([noDir]);
    });

    it('reports every file that cannot be read, at most 20 findings', function () {
        const corruptFiles: CorruptFile[] = [];
        for (let i = 0; i < 25; i++) {
            corruptFiles.push({
                file: `202612${10 + i}/history.javascript.0.dp.json`,
                id: 'javascript.0.dp',
                error: 'Unexpected end of JSON input',
            });
        }
        const findings = healthFindings({ storeFailed: null, corruptFiles });
        assert.strictEqual(findings.length, 20);
        assert.strictEqual(findings[0].check, 'corruptFiles');
        assert.strictEqual(findings[0].severity, 'warning');
        assert.strictEqual(findings[0].subject, '20261210/history.javascript.0.dp.json');
        assert.ok(findings[0].message.en.includes('javascript.0.dp'));
        assert.ok(findings[0].message.en.includes('Unexpected end of JSON input'));
        assertTexts(findings);
    });

    it('tells a broken file from a file system error', function () {
        let parseError: unknown;
        try {
            JSON.parse('');
        } catch (e) {
            parseError = e;
        }
        assert.ok(isCorruptError(parseError));
        assert.ok(!isCorruptError(Object.assign(new Error('EACCES: permission denied'), { code: 'EACCES' })));
    });

    describe('getRawEntries', function () {
        let storeDir: string;

        before(function () {
            storeDir = `${fs.mkdtempSync(path.join(os.tmpdir(), 'history-health-')).replace(/\\/g, '/')}/`;
        });

        after(function () {
            fs.rmSync(storeDir, { recursive: true, force: true });
        });

        it('reports a file that is not valid JSON or not a list, but not a good one', function () {
            const ts = new Date(2024, 0, 1, 12, 0, 0).getTime();
            for (const [day, content] of [
                ['20240101', '[{"ts":'],
                ['20240102', '{"ts": 1}'],
                ['20240103', JSON.stringify([{ ts: ts + 2 * 86_400_000, val: 1, ack: true }])],
            ]) {
                fs.mkdirSync(`${storeDir}${day}`, { recursive: true });
                fs.writeFileSync(getFilenameForID(storeDir, day, 'javascript.0.raw'), content);
            }
            const corrupt: string[] = [];
            const { entries } = readRawEntries({
                storeDir,
                id: 'javascript.0.raw',
                sort: 'asc',
                maxEntries: 100,
                onCorrupt: file => corrupt.push(file.substring(storeDir.length)),
            });
            assert.strictEqual(entries.length, 1);
            assert.deepStrictEqual(corrupt, [
                '20240101/history.javascript.0.raw.json',
                '20240102/history.javascript.0.raw.json',
            ]);
        });
    });
});
