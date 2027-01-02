import assert from 'node:assert';
import { MAX_TIMER_SECONDS, parseLimit, parseRelogInterval } from '../src/lib/values';

describe('Test values', function () {
    it('parseLimit keeps a limit of 0', function () {
        assert.strictEqual(parseLimit('0'), 0);
        assert.strictEqual(parseLimit(0), 0);
        assert.strictEqual(parseLimit('-0.5'), -0.5);
        assert.strictEqual(parseLimit('1,5'), 1.5);
        assert.strictEqual(parseLimit(100), 100);
    });

    it('parseLimit returns null for no number', function () {
        assert.strictEqual(parseLimit('abc'), null);
        assert.strictEqual(parseLimit(NaN), null);
        assert.strictEqual(parseLimit(Infinity), null);
    });

    it('parseRelogInterval caps the interval at the longest timer delay', function () {
        assert.ok(MAX_TIMER_SECONDS * 1000 <= 2 ** 31 - 1 && (MAX_TIMER_SECONDS + 1) * 1000 > 2 ** 31 - 1);
        assert.strictEqual(parseRelogInterval(30 * 24 * 3600), MAX_TIMER_SECONDS);
        assert.strictEqual(parseRelogInterval('2147484'), MAX_TIMER_SECONDS);
        assert.strictEqual(parseRelogInterval(MAX_TIMER_SECONDS), MAX_TIMER_SECONDS);
        assert.strictEqual(parseRelogInterval('60'), 60);
    });

    it('parseRelogInterval returns 0 for no or a negative interval', function () {
        assert.strictEqual(parseRelogInterval(''), 0);
        assert.strictEqual(parseRelogInterval(undefined), 0);
        assert.strictEqual(parseRelogInterval('abc'), 0);
        assert.strictEqual(parseRelogInterval(-5), 0);
    });
});
