/**
 * What history reports to the system health of admin (message `getHealth`, `common.supportedMessages.health`): what
 * only the adapter knows. A finding is a condition, not an event: it is reported as long as it is true, and admin
 * drops it when it is no longer reported.
 */

type Languages = 'en' | 'de' | 'ru' | 'pt' | 'nl' | 'fr' | 'it' | 'es' | 'pl' | 'uk' | 'zh-cn';
type Texts = Record<Languages, string>;

/** One finding, as admin wants it */
export interface HealthFinding {
    check: string;
    severity: 'error' | 'warning' | 'info';
    lens?: 'running' | 'config' | 'devices' | 'security' | 'recovery' | 'tidy';
    subject?: string;
    title: Texts;
    message: Texts;
    link?: string;
}

/** Writing the history files fails, see {@link noteStoreFailed} */
export interface StoreFailure {
    /** The directory of the history files */
    dir: string;
    /** Since when writing fails, in ms */
    since: number;
    /** The last error */
    error: string;
    /** Values that could not be written since then */
    lost: number;
}

/** A history file that cannot be read */
export interface CorruptFile {
    /** The file, relative to the directory of the history files, e.g. `20261216/history.hm-rpc.0.ABC.STATE.json` */
    file: string;
    /** The state the file belongs to */
    id: string;
    /** Why it cannot be read */
    error: string;
}

/** What the adapter knows, see {@link healthFindings} */
export interface HealthInput {
    /** Writing the history files fails; `null` if the last write worked */
    storeFailed: StoreFailure | null;
    /** The history files that could not be read */
    corruptFiles: CorruptFile[];
}

/** Admin takes at most so many findings of an instance */
const MAX_FINDINGS = 20;

/** Errors are cut to this length, admin takes at most 500 characters per message */
const MAX_ERROR = 200;

const LANGUAGES: Languages[] = ['en', 'de', 'ru', 'pt', 'nl', 'fr', 'it', 'es', 'pl', 'uk', 'zh-cn'];

const TEXTS: Record<string, Texts> = {
    storeFailedTitle: {
        en: 'History that cannot be saved',
        de: 'Verlauf, der nicht gespeichert werden kann',
        ru: 'История, которую не удаётся сохранить',
        pt: 'Histórico que não pode ser guardado',
        nl: 'Geschiedenis die niet kan worden opgeslagen',
        fr: 'Historique qui ne peut pas être enregistré',
        it: 'Cronologia che non può essere salvata',
        es: 'Historial que no se puede guardar',
        pl: 'Historia, której nie można zapisać',
        uk: 'Історія, яку не вдається зберегти',
        'zh-cn': '无法保存的历史记录',
    },
    storeFailed: {
        en: 'Since {since}, the values cannot be written to {dir}: {error}',
        de: 'Seit {since} können die Werte nicht nach {dir} geschrieben werden: {error}',
        ru: 'С {since} значения не удаётся записать в {dir}: {error}',
        pt: 'Desde {since}, os valores não podem ser escritos em {dir}: {error}',
        nl: 'Sinds {since} kunnen de waarden niet naar {dir} worden geschreven: {error}',
        fr: 'Depuis {since}, les valeurs ne peuvent pas être écrites dans {dir} : {error}',
        it: 'Dal {since} i valori non possono essere scritti in {dir}: {error}',
        es: 'Desde {since}, los valores no se pueden escribir en {dir}: {error}',
        pl: 'Od {since} nie można zapisać wartości w {dir}: {error}',
        uk: 'З {since} значення не вдається записати в {dir}: {error}',
        'zh-cn': '自 {since} 起，无法将值写入 {dir}：{error}',
    },
    storeFailedLost: {
        en: '. {lost} values are lost.',
        de: '. {lost} Werte sind verloren.',
        ru: '. Потеряно значений: {lost}.',
        pt: '. {lost} valores perderam-se.',
        nl: '. {lost} waarden zijn verloren.',
        fr: '. {lost} valeurs sont perdues.',
        it: '. {lost} valori sono andati persi.',
        es: '. Se han perdido {lost} valores.',
        pl: '. Utracone wartości: {lost}.',
        uk: '. Втрачено значень: {lost}.',
        'zh-cn': '。已丢失 {lost} 个值。',
    },
    corruptFileTitle: {
        en: 'History files that cannot be read',
        de: 'Verlaufsdateien, die nicht gelesen werden können',
        ru: 'Файлы истории, которые не удаётся прочитать',
        pt: 'Ficheiros de histórico que não podem ser lidos',
        nl: 'Geschiedenisbestanden die niet kunnen worden gelezen',
        fr: "Fichiers d'historique illisibles",
        it: 'File della cronologia che non possono essere letti',
        es: 'Archivos de historial que no se pueden leer',
        pl: 'Pliki historii, których nie można odczytać',
        uk: 'Файли історії, які не вдається прочитати',
        'zh-cn': '无法读取的历史文件',
    },
    corruptFile: {
        en: 'The file {file} with values of {id} cannot be read: {error}. Its values are missing in charts. Repair or delete the file.',
        de: 'Die Datei {file} mit Werten von {id} kann nicht gelesen werden: {error}. Ihre Werte fehlen in Diagrammen. Reparieren oder löschen Sie die Datei.',
        ru: 'Файл {file} со значениями {id} не удаётся прочитать: {error}. Его значений нет на графиках. Исправьте или удалите файл.',
        pt: 'O ficheiro {file} com valores de {id} não pode ser lido: {error}. Os seus valores faltam nos gráficos. Repare ou elimine o ficheiro.',
        nl: 'Het bestand {file} met waarden van {id} kan niet worden gelezen: {error}. De waarden ontbreken in grafieken. Herstel of verwijder het bestand.',
        fr: 'Le fichier {file} avec des valeurs de {id} ne peut pas être lu : {error}. Ses valeurs manquent dans les graphiques. Réparez ou supprimez le fichier.',
        it: 'Il file {file} con i valori di {id} non può essere letto: {error}. I suoi valori mancano nei grafici. Riparate o eliminate il file.',
        es: 'El archivo {file} con valores de {id} no se puede leer: {error}. Sus valores faltan en los gráficos. Repare o elimine el archivo.',
        pl: 'Nie można odczytać pliku {file} z wartościami {id}: {error}. Jego wartości brakuje na wykresach. Napraw lub usuń plik.',
        uk: 'Файл {file} зі значеннями {id} не вдається прочитати: {error}. Його значень немає на графіках. Виправте або видаліть файл.',
        'zh-cn': '无法读取包含 {id} 数值的文件 {file}：{error}。图表中缺少其中的值。请修复或删除该文件。',
    },
};

/** The locale of a language of ioBroker */
function locale(lang: Languages): string {
    return lang === 'zh-cn' ? 'zh-CN' : lang;
}

/** A time in ms as date and time of the language, in the time zone of the system */
function formatTime(ts: number, lang: Languages): string {
    try {
        return new Date(ts).toLocaleString(locale(lang), { dateStyle: 'short', timeStyle: 'short' });
    } catch {
        return new Date(ts).toISOString();
    }
}

/** A count with the digit grouping of the language */
function formatCount(count: number, lang: Languages): string {
    try {
        return count.toLocaleString(locale(lang));
    } catch {
        return String(count);
    }
}

/** An error as one short line */
function shortError(error: string): string {
    const text = (error || '').replace(/\s+/g, ' ').trim() || '?';
    return text.length > MAX_ERROR ? `${text.substring(0, MAX_ERROR - 1)}…` : text;
}

/**
 * A text in all languages with its placeholders filled in
 *
 * @param texts the text with placeholders like `{lost}`
 * @param values the plain values (strings as they are, numbers with digit grouping)
 * @param times the times in ms, as date and time of each language
 */
function fill(texts: Texts, values: Record<string, string | number>, times: Record<string, number> = {}): Texts {
    const result = {} as Texts;
    for (const lang of LANGUAGES) {
        result[lang] = texts[lang].replace(/\{(\w+)\}/g, (match, name: string) => {
            if (times[name] !== undefined) {
                return formatTime(times[name], lang);
            }
            const value = values[name];
            if (value === undefined) {
                return match;
            }
            return typeof value === 'number' ? formatCount(value, lang) : value;
        });
    }
    return result;
}

/** Two texts after each other, in every language */
function join(first: Texts, second: Texts): Texts {
    const result = {} as Texts;
    for (const lang of LANGUAGES) {
        result[lang] = first[lang] + second[lang];
    }
    return result;
}

/**
 * Count a failed write of the history files
 *
 * @param failure the failure so far, `null` if the last write worked
 * @param dir the directory of the history files
 * @param error why the write failed
 * @param lost how many values were not written
 * @param now the current time, in ms
 * @returns the failure with this write
 */
export function noteStoreFailed(
    failure: StoreFailure | null,
    dir: string,
    error: unknown,
    lost: number,
    now: number = Date.now(),
): StoreFailure {
    const text = error instanceof Error ? error.message : String(error);
    return {
        dir,
        since: failure?.since || now,
        error: text,
        lost: (failure?.lost || 0) + lost,
    };
}

/**
 * Whether an error of reading a history file means that its content is broken: not valid JSON (e.g. an empty file
 * after a power cut) or not a list of values. An error of the file system (e.g. no permission) is not.
 *
 * @param error the caught error
 */
export function isCorruptError(error: unknown): boolean {
    return error instanceof SyntaxError || error instanceof TypeError;
}

/**
 * The findings of the adapter now
 *
 * @param input what the adapter knows
 */
export function healthFindings(input: HealthInput): HealthFinding[] {
    const findings: HealthFinding[] = [];
    const failure = input.storeFailed;
    if (failure) {
        let message = fill(
            TEXTS.storeFailed,
            { dir: failure.dir, error: shortError(failure.error) },
            { since: failure.since },
        );
        if (failure.lost > 0) {
            message = join(message, fill(TEXTS.storeFailedLost, { lost: failure.lost }));
        }
        findings.push({
            check: 'storeFailed',
            severity: 'error',
            lens: 'running',
            title: TEXTS.storeFailedTitle,
            message,
        });
    }
    for (const { file, id, error } of input.corruptFiles) {
        if (findings.length >= MAX_FINDINGS) {
            break;
        }
        findings.push({
            check: 'corruptFiles',
            severity: 'warning',
            lens: 'running',
            subject: file,
            title: TEXTS.corruptFileTitle,
            message: fill(TEXTS.corruptFile, { file, id, error: shortError(error) }),
        });
    }
    return findings;
}
