"use strict";
var __importDefault = (this && this.__importDefault) || function (mod) {
    return (mod && mod.__esModule) ? mod : { "default": mod };
};
Object.defineProperty(exports, "__esModule", { value: true });
exports.readEntries = readEntries;
exports.writeEntries = writeEntries;
/** Reading and writing the file with the values of a datapoint of one day */
const node_fs_1 = __importDefault(require("node:fs"));
/**
 * Read the values of a file
 *
 * @param file path of the file
 * @param day the day in its path, e.g. 20261231
 * @returns the values as they are in the file. Empty if there is no such file
 */
function readEntries(file, day) {
    if (!node_fs_1.default.existsSync(file)) {
        return [];
    }
    const data = JSON.parse(node_fs_1.default.readFileSync(file, 'utf8'));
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
function writeEntries(file, entries) {
    const text = JSON.stringify(entries, null, 2);
    const temp = `${file}.tmp`;
    node_fs_1.default.writeFileSync(temp, text, 'utf8');
    try {
        node_fs_1.default.renameSync(temp, file);
    }
    catch {
        // Windows does not replace a file somebody else is reading
        node_fs_1.default.writeFileSync(file, text, 'utf8');
        node_fs_1.default.rmSync(temp, { force: true });
    }
}
//# sourceMappingURL=historyFile.js.map