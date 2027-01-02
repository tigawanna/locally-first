import type { SqlExecutor } from "./database";
import { TableSetupError } from "./errors";
import { quoteIdentifier, quoteText } from "./sql-text";
import type { RowKey } from "./types";

/**
 * How a column travels in an event. `boolean` turns 1 and 0 into `true` and
 * `false`, `json` sends the parsed value of a text column, `blob` sends hex.
 */
export type ColumnKind = "plain" | "boolean" | "json" | "blob";

export type ColumnDefinition = {
  /** The name of the field in events. Defaults to the column name. */
  field?: string;
  /** Defaults to what the declared type says: `BOOLEAN`, `JSON` and `BLOB` are recognised. */
  kind?: ColumnKind;
};

export type TableDefinition = {
  /** The table in SQLite. Defaults to the name it is declared under. */
  table?: string;
  /** The column that identifies a row on every device. Defaults to the primary key. */
  key?: string;
  /** Only the columns that need more than their own name. `false` keeps one on this device. */
  columns?: Readonly<Record<string, ColumnDefinition | false>>;
};

export type TableDefinitions = Readonly<Record<string, TableDefinition>>;

export type SyncedColumn = { name: string; field: string; kind: ColumnKind };

export type SyncedTable = {
  /** The name used in events. */
  collectionId: string;
  table: string;
  key: string;
  keyType: "text" | "number" | "any";
  columns: ReadonlyArray<SyncedColumn>;
};

type ColumnInfo = { name: string; type: string; pk: number; hidden: number };

function kindOfDeclaredType(declaredType: string): ColumnKind {
  const type = declaredType.toUpperCase();
  if (type.startsWith("BOOL")) return "boolean";
  if (type.startsWith("JSON")) return "json";
  if (type.startsWith("BLOB")) return "blob";
  return "plain";
}

/** SQLite's own rules for which values a column keeps. */
function keyTypeOf(declaredType: string): SyncedTable["keyType"] {
  const type = declaredType.toUpperCase();
  if (type.includes("INT")) return "number";
  if (/CHAR|CLOB|TEXT/.test(type)) return "text";
  if (type === "" || type.includes("BLOB")) return "any";
  return "number";
}

async function hasUniqueIndex(
  database: SqlExecutor,
  table: string,
  column: string,
): Promise<boolean> {
  const indexes = await database.execute<{ name: string; unique: number; partial: number }>(
    `PRAGMA index_list(${quoteIdentifier(table)})`,
  );
  for (const index of indexes) {
    if (index.unique !== 1 || index.partial === 1) continue;
    const columns = await database.execute<{ name: string | null }>(
      `PRAGMA index_info(${quoteIdentifier(index.name)})`,
    );
    if (columns.length === 1 && columns[0]!.name === column) return true;
  }
  return false;
}

/** Reads the columns of a declared table from the database and checks the definition. */
export async function describeTable(
  database: SqlExecutor,
  collectionId: string,
  definition: TableDefinition,
): Promise<SyncedTable> {
  const table = definition.table ?? collectionId;
  const infos = await database.execute<ColumnInfo>(`PRAGMA table_xinfo(${quoteIdentifier(table)})`);
  if (infos.length === 0) {
    throw new TableSetupError(table, "it does not exist. Create it in a migration first.");
  }
  const primaryKeys = infos.filter((info) => info.pk > 0);
  const key = definition.key ?? primaryKeys[0]?.name;
  if (key === undefined || (definition.key === undefined && primaryKeys.length !== 1)) {
    throw new TableSetupError(table, "it needs one key column. Add one, or name it with `key`.");
  }
  const keyInfo = infos.find((info) => info.name === key);
  if (!keyInfo) throw new TableSetupError(table, `it has no column "${key}".`);
  const isPrimaryKey = primaryKeys.length === 1 && primaryKeys[0]!.name === key;
  if (!isPrimaryKey && !(await hasUniqueIndex(database, table, key))) {
    throw new TableSetupError(table, `its key "${key}" needs a unique index of its own.`);
  }

  const overrides = definition.columns ?? {};
  for (const name of Object.keys(overrides)) {
    if (!infos.some((info) => info.name === name)) {
      throw new TableSetupError(table, `it has no column "${name}".`);
    }
  }
  if (overrides[key] === false) {
    throw new TableSetupError(table, `its key "${key}" must be part of its events.`);
  }

  const columns: SyncedColumn[] = [];
  const seenFields = new Set<string>();
  for (const info of infos) {
    const override = overrides[info.name];
    // SQLite computes generated columns itself.
    if (override === false || info.hidden !== 0) continue;
    const field = override?.field ?? info.name;
    if (seenFields.has(field)) {
      throw new TableSetupError(table, `two columns use the field "${field}".`);
    }
    seenFields.add(field);
    columns.push({ name: info.name, field, kind: override?.kind ?? kindOfDeclaredType(info.type) });
  }
  return { collectionId, table, key, keyType: keyTypeOf(keyInfo.type), columns };
}

/** The key as the column stores it, so that `1` and `"1"` name the same row when it does. */
export function storedKey(table: SyncedTable, key: RowKey): RowKey {
  if (table.keyType === "text") return String(key);
  if (table.keyType === "number" && typeof key === "string" && key.trim() !== "") {
    const number = Number(key);
    if (Number.isFinite(number)) return number;
  }
  return key;
}

function eventValueSql(column: SyncedColumn, source: string): string {
  const value = `${source}.${quoteIdentifier(column.name)}`;
  if (column.kind === "boolean") {
    return `json(CASE WHEN ${value} IS NULL THEN 'null' WHEN ${value} THEN 'true' ELSE 'false' END)`;
  }
  if (column.kind === "json") {
    // Text that is not JSON is sent as text. An error here would refuse the app's write.
    return `json(CASE WHEN json_valid(${value}) THEN ${value} ELSE json_quote(${value}) END)`;
  }
  if (column.kind === "blob") {
    return `CASE WHEN ${value} IS NULL THEN NULL ELSE hex(${value}) END`;
  }
  return value;
}

/** Older SQLite versions allow 100 arguments per function. */
const FIELDS_PER_OBJECT = 48;

/** SQL for a whole row as JSON text. `source` is `NEW`, `OLD` or a table alias. */
export function rowAsJsonSql(table: SyncedTable, source: string): string {
  const objects: string[] = [];
  for (let start = 0; start < table.columns.length; start += FIELDS_PER_OBJECT) {
    const fields = table.columns
      .slice(start, start + FIELDS_PER_OBJECT)
      .map((column) => `${quoteText(column.field)}, ${eventValueSql(column, source)}`);
    objects.push(`json_object(${fields.join(", ")})`);
  }
  if (objects.length === 1) return objects[0]!;
  // `{"a":1}` and `{"b":2}` become `{"a":1,"b":2}`.
  const inner = objects.map((object) => `substr(${object}, 2, length(${object}) - 2)`);
  return `('{' || ${inner.join(" || ',' || ")} || '}')`;
}

function jsonPath(field: string): string {
  // Inside a quoted path segment SQLite reads JSON escapes.
  return quoteText(`$.p.${JSON.stringify(field)}`);
}

/** SQL for the stored value of a column, from `item.value`, which holds `{ k, p: payload }`. */
export function storedValueSql(column: SyncedColumn): string {
  const path = jsonPath(column.field);
  if (column.kind === "json") {
    return `CASE json_type(item.value, ${path}) WHEN 'null' THEN NULL ELSE item.value -> ${path} END`;
  }
  if (column.kind === "blob") return `unhex(json_extract(item.value, ${path}))`;
  return `json_extract(item.value, ${path})`;
}
