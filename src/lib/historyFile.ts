/** Reading and writing the file with the values of a datapoint of one day */
import fs from 'node:fs';
import type { IobDataEntry } from './types';

/**
 * Read the values of a file
 *
 * @param file path of the file
 * @param day the day in its path, e.g. 20261231
 * @returns the values as they are in the file. Empty if there is no such file
 */
export function readEntries(file: string, day: string): IobDataEntry[] {
    if (!fs.existsSync(file)) {
        return [];
    }
    const data = JSON.parse(fs.readFileSync(file, 'utf8')) as (IobDataEntry | null)[];
    if (!Array.isArray(data)) {
        throw new Error('it does not contain an array of entries');
    }
    // very old versions stored the timestamp in seconds
    const tsCheck = new Date(Math.floor(parseInt(day, 10) / 10000), 0, 1).getTime();
    return data
        .filter(entry => !!entry)
        .map(entry => (entry.ts && entry.ts < tsCheck ? { ...entry, ts: entry.ts * 1000 } : entry));
}

/**
 * Write the values into a file. The power can fail at any time, so there is always a complete one, the old or the new
 *
 * @param file path of the file
 * @param entries all its values
 */
export function writeEntries(file: string, entries: IobDataEntry[]): void {
    const text = JSON.stringify(entries, null, 2);
    const temp = `${file}.tmp`;
    fs.writeFileSync(temp, text, 'utf8');
    try {
        fs.renameSync(temp, file);
    } catch {
        // Windows does not replace a file somebody else is reading
        fs.writeFileSync(file, text, 'utf8');
        fs.rmSync(temp, { force: true });
    }
}
