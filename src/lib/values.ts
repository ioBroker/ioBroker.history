/**
 * Parsing of datapoint settings whose plain `parseFloat(x) || null` / `parseInt(x) || 0` was wrong.
 */

/**
 * Parses the "ignore values below/above" limit of a datapoint.
 *
 * A limit of `0` is a real limit. It is also what the old `ignoreBelowZero` option is migrated to.
 *
 * @param value the configured limit, a number or the text from the admin input
 * @returns the limit, or null if the value is not a number
 */
export function parseLimit(value: unknown): number | null {
    // a decimal comma from `enableHistory` via sendTo, which the admin validation does not check
    const limit = typeof value === 'number' ? value : parseFloat(String(value).replace(',', '.'));
    return Number.isFinite(limit) ? limit : null;
}

/** The longest delay of a timer (2^31 - 1 ms) in full seconds, about 24.8 days */
export const MAX_TIMER_SECONDS = 2_147_483;

/**
 * Parses the relog interval of "log changes only".
 *
 * The interval is used as the delay of a timer. A timer cannot wait longer than 2^31 - 1 ms: Node.js then
 * fires it after 1 ms instead.
 *
 * @param value the configured interval in seconds, a number or the text from the admin input
 * @returns the interval in seconds, 0 = no relog
 */
export function parseRelogInterval(value: unknown): number {
    return Math.min(Math.max(parseInt(String(value), 10) || 0, 0), MAX_TIMER_SECONDS);
}
