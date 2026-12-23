import type { SqlExecutor, SqlRow, SqlValue } from "./driver";
import type { RowKey } from "./types";

/** Rows per statement. Bound values stay far below SQLite's limit of 32,766. */
export const ROWS_PER_STATEMENT = 500;

export function* chunksOf<T>(items: ReadonlyArray<T>, size: number): Generator<ReadonlyArray<T>> {
  for (let start = 0; start < items.length; start += size) yield items.slice(start, start + size);
}

/** `INSERT INTO <target> VALUES (…),(…) <suffix>`, as few statements as possible. */
export async function insertMany(
  tx: SqlExecutor,
  target: string,
  rows: ReadonlyArray<ReadonlyArray<SqlValue>>,
  suffix = "",
): Promise<void> {
  if (rows.length === 0) return;
  const placeholders = `(${rows[0]!.map(() => "?").join(",")})`;
  for (const chunk of chunksOf(rows, ROWS_PER_STATEMENT)) {
    const values = chunk.map(() => placeholders).join(",");
    await tx.execute(`INSERT INTO ${target} VALUES ${values} ${suffix}`, chunk.flat());
  }
}

/**
 * Runs a query once per chunk of `values`, which it reads as the table `wanted`:
 * `SELECT … FROM wanted CROSS JOIN rows ON rows.key = wanted.value`.
 */
export async function selectForMany<TRow extends object = SqlRow>(
  tx: SqlExecutor,
  sql: string,
  values: ReadonlyArray<RowKey>,
  params: ReadonlyArray<SqlValue> = [],
): Promise<TRow[]> {
  const found: TRow[] = [];
  for (const chunk of chunksOf(values, ROWS_PER_STATEMENT)) {
    const rows = await tx.execute<TRow>(`WITH wanted AS (SELECT value FROM json_each(?)) ${sql}`, [
      JSON.stringify(chunk),
      ...params,
    ]);
    for (const row of rows) found.push(row);
  }
  return found;
}
