import { run, type SqlRow, type SqlValue, type Steps } from "./database";

export function quoteIdentifier(name: string): string {
  return `"${name.replaceAll('"', '""')}"`;
}

export function quoteText(text: string): string {
  return `'${text.replaceAll("'", "''")}'`;
}

/** The time in milliseconds. `unixepoch('subsec')` would need SQLite 3.42. */
export const nowInMilliseconds = "CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)";

/** Values per statement. JSON keeps the number of bound parameters at one. */
export const VALUES_PER_STATEMENT = 500;

export function* chunksOf<T>(items: ReadonlyArray<T>, size: number): Generator<ReadonlyArray<T>> {
  for (let start = 0; start < items.length; start += size) yield items.slice(start, start + size);
}

/**
 * Runs a query once per chunk of `values`, which it reads as the table `wanted`:
 * `SELECT … FROM wanted CROSS JOIN rows ON rows.key = wanted.value`.
 */
export function* selectForMany<TRow extends object = SqlRow>(
  sql: string,
  values: ReadonlyArray<string | number>,
  params: ReadonlyArray<SqlValue> = [],
): Steps<TRow[]> {
  const found: TRow[] = [];
  for (const chunk of chunksOf(values, VALUES_PER_STATEMENT)) {
    const rows = yield* run<TRow>(`WITH wanted AS (SELECT value FROM json_each(?)) ${sql}`, [
      JSON.stringify(chunk),
      ...params,
    ]);
    for (const row of rows) found.push(row);
  }
  return found;
}
