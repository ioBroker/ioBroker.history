![Logo](admin/history.png)
# ioBroker.history

![Number of Installations](http://iobroker.live/badges/history-installed.svg)
![Number of Installations](http://iobroker.live/badges/history-stable.svg)
[![NPM version](http://img.shields.io/npm/v/iobroker.history.svg)](https://www.npmjs.com/package/iobroker.history)

![Test and Release](https://github.com/ioBroker/iobroker.history/workflows/Test%20and%20Release/badge.svg)
[![Translation status](https://weblate.iobroker.net/widgets/adapters/-/history/svg-badge.svg)](https://weblate.iobroker.net/engage/adapters/?utm_source=widget)
[![Downloads](https://img.shields.io/npm/dm/iobroker.history.svg)](https://www.npmjs.com/package/iobroker.history)

This adapter saves state history in a two-staged process.

**This adapter uses Sentry libraries to automatically report exceptions and code errors to the developers.** For more details and for information on how to disable the error reporting, see [Sentry-Plugin Documentation](https://github.com/ioBroker/plugin-sentry#plugin-sentry)! Sentry reporting is used starting with js-controller 3.0.

## Configuration
* [English description](docs/en/README.md)
* [Deutsche Beschreibung](docs/de/README.md)

## Redundant pair of js-controller
In a [redundant pair](https://github.com/ioBroker/ioBroker.js-controller/blob/master/doc/redundancy.md) the instance also runs on the second host, and writes all values into the files of this host. So nothing is missing after a takeover.

js-controller keeps the files of both hosts the same: if a host was off, the instance gets the values of this time from the other host as soon as both are there, also the ones that are only in its memory. The first time, or with an empty directory, it gets everything. `storeState`, `update`, `delete`, `deleteRange`, `deleteAll` and the cleanup of the data browser change the files on both hosts.

- The directory can be another one on each host, e.g. if only one has a second disk: admin has a field for each host in the settings of the instance for the redundancy.
- A directory on a network drive (NFS, SMB ...) that is the same on both hosts is only written by the master. The instance on the second host keeps the changes of the last 20 minutes in memory then. After a takeover it reads which values the files have, and adds the missing ones. If it was started less than 11 minutes before, it does not know all changes, and the time before is closed with `null`, as after a restart of the instance.
- Files that another program changes are only changed on this host.

## Messages for scripts and AI agents
`sendTo('history.0', 'help', {})` answers `{help, commands}`: a description of all messages (`getHistory`, `storeState`, `delete` ...) for AI agents (e.g. ioBroker.pi-agent) and script authors, and the list of all commands with `write: true` for the ones that change something.

`getHistory`, `aggregate` and `lastChange` are standard commands of the shared catalog of sendTo commands (family `history`, marked with `standard` in the answer of `help`), the same in history, sql, influxdb and recorder:
- `aggregate {id, start, end?, fn, value?}` answers one number for a period, `{value, ts?, unit?, count}`. `fn`: `min`, `max`, `avg`, `sum`, `count` (with `value`: how often the state became it), `delta` (how much a counter rose, resets included), `first`, `last`, `integral` (value × hours, W gives Wh), `duration` (with `value`: seconds the state had it).
- `lastChange {id, value?, before?}` answers when the state last changed (to `value`): `{ts, val}`.

<!--
	Placeholder for the next version (at the beginning of the line):
	### **WORK IN PROGRESS**
-->

## Changelog
### **WORK IN PROGRESS**
* (@Apollon77) Revised all texts and the translations
* (@GermanBluefox) Documentation: described all options of `enableHistory`, `debounce` replaced with `debounceTime`/`blockTime` (#338)
* (@GermanBluefox) Redundant pair of js-controller: supports the mode `warm`. The instance already runs on the second host and takes over within a few seconds
* (@GermanBluefox) Redundant pair: the instance on the second host writes its own files all the time, and the files of both hosts are kept the same. The storage directory can be another one on each host
* (@GermanBluefox) Redundant pair with a common directory on a network drive: after a takeover the new master adds the values that the former one had only in its memory
* (@GermanBluefox) A power failure while a file is written does not damage it anymore

### 5.5.0 (2026-11-23)
* (@GermanBluefox) Added the standard commands of the shared catalog: history.aggregate (one number for a period: min, max, avg, sum, count, delta, first, last, integral, duration) and history.lastChange; getHistory is marked as history.getHistory

### 5.4.0 (2026-11-19)
* (@GermanBluefox) Fixed: `delete` / `deleteRange` without a valid `ts` or range no longer deletes all values of the state. A single `{id, state: {start, end}}`, a state without `ts` or with `ts: 0` deleted all values in RAM and all files up to today, an unparsable `start` everything up to `end`. Such a message is refused now with an error and nothing is deleted; `{id, state: {start, end}}` and `{id, start, end}` delete the range, `ts: 0` the value at 0
* (@GermanBluefox) Added the message "help": a description of all messages for AI agents (e.g. pi-agent), and `common.supportedMessages.help`

### 5.3.0 (2026-11-04)
* (@GermanBluefox) Data browser: the values of a datapoint can be exported as CSV (e.g. for Excel) or as JSON (the format of `storeState`) for the selected time range
* (@GermanBluefox) Data browser: with "Oldest first" and more than 100000 values in the range, the table shows now the oldest values. Before, it showed the oldest of the newest 100000 values
- (copilot) Adapter requires node.js >= 22.19.0 now

### 5.2.0 (2026-10-29)
* (@GermanBluefox) Fixed the crash `Cannot read properties of undefined (reading 'val'/'ts')` in `getHistory` (#575, #490, #470, #396)
* (@GermanBluefox) `getHistory` with `aggregate: 'none'` and `count`/`limit` returns now the oldest entries from the files, if `returnNewestEntries` is not set (#530, #331, #210)
* (@GermanBluefox) `getHistory` accepts `intervalBorders`: the client can send the borders of the intervals itself, e.g. the local days of a chart. With `count` or `step` every interval after a switch of the daylight saving time ended an hour away from the midnight, so a value written at 23:59:59 was shown on the next day (ioBroker/ioBroker.echarts#1311)
* (@GermanBluefox) The number of parallel history queries can be limited now (default: 3). Further queries are queued (#536)
* (@GermanBluefox) Updated packages

### 5.1.2 (2026-10-23)
* (@GermanBluefox) The timed relog (`changesRelogInterval`) starts right after the adapter start also when "Write NULL values on start/stop boundaries" (`writeNulls`) is off, not only with the first update of the state

[Older changelogs can be found there](CHANGELOG_OLD.md)

## License

The MIT License (MIT)

Copyright (c) 2014-2027 Bluefox <dogafox@gmail.com>, Apollon77

Copyright (c) 2016 Smiling_Jack

Copyright (c) 2014 hobbyquaker

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in
all copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
THE SOFTWARE.
