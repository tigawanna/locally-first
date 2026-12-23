import { IR } from "@tanstack/db";

import type { SqlValue } from "./driver";
import { fieldExpression, jsonPathLiteral } from "./schema";

export type SqlFragment = { sql: string; params: SqlValue[] };

export type CompileOptions = {
  /** The field stored in the `key` column, when the collection declares one. */
  keyField: string | null;
};

type Expression = IR.BasicExpression;

const comparisonOperators: Record<string, string> = { gt: ">", gte: ">=", lt: "<", lte: "<=" };

type Column = {
  /** The value, as SQLite sees it. */
  sql: string;
  /** Its JSON type name. */
  type: string;
  /** The value as JSON, for `json_array`. */
  jsonSql: string;
};

function columnOf(ref: IR.PropRef, options: CompileOptions): Column | null {
  const path = IR.getPropRefPropertyPath(ref).map(String);
  if (path.length === 1 && path[0] === options.keyField) {
    const type = "CASE typeof(key) WHEN 'text' THEN 'text' ELSE 'real' END";
    return { sql: "key", type, jsonSql: "key" };
  }
  // `$virtual` fields exist only in memory, and a number may be an array index.
  if (path.some((segment) => segment.startsWith("$") || /^\d+$/.test(segment))) return null;
  // The length of a string or an array, which JSON does not store.
  if (path.length > 1 && path.at(-1) === "length") return null;
  const sql = fieldExpression(path);
  if (sql === null) return null;
  const pathLiteral = jsonPathLiteral(path);
  return { sql, type: `json_type(data, ${pathLiteral})`, jsonSql: `json(data -> ${pathLiteral})` };
}

/** Strings that SQLite stores and compares exactly like JavaScript does. */
function isPlainString(value: unknown): value is string {
  return typeof value === "string" && !/\0|\p{Surrogate}/u.test(value);
}

/** `json_extract` returns objects and arrays as their JSON text, which must not equal a string. */
function looksLikeJsonContainer(value: string): boolean {
  return value.startsWith("{") || value.startsWith("[");
}

function compileEquality(column: Column, value: unknown): SqlFragment | null {
  if (value === null || value === undefined) return { sql: "NULL", params: [] };
  const equals = `${column.sql} = ?`;
  // `json_extract` returns 1 and 0 for booleans, so those also need a type check.
  if (typeof value === "boolean") {
    return { sql: `(${equals} AND ${column.type} = '${value}')`, params: [Number(value)] };
  }
  if (typeof value === "number" && Number.isFinite(value)) {
    if (value === 0 || value === 1) {
      return {
        sql: `(${equals} AND ${column.type} NOT IN ('true', 'false'))`,
        params: [value],
      };
    }
    return { sql: `(${equals})`, params: [value] };
  }
  if (isPlainString(value)) {
    if (looksLikeJsonContainer(value)) {
      return { sql: `(${equals} AND ${column.type} = 'text')`, params: [value] };
    }
    return { sql: `(${equals})`, params: [value] };
  }
  return null;
}

function compileMembership(column: Column, list: unknown): SqlFragment | null {
  if (!Array.isArray(list)) return null;
  const values = list.filter((value) => value !== null && value !== undefined) as unknown[];
  // An unknown value is in no list, but the answer is still "unknown", not "no".
  if (values.length === 0) return { sql: `(${column.sql} IS NULL AND NULL)`, params: [] };
  const areStrings = values.every(
    (value) => isPlainString(value) && !looksLikeJsonContainer(value),
  );
  const areNumbers = values.every((value) => typeof value === "number" && Number.isFinite(value));
  if (!areStrings && !areNumbers) return null;
  const isMember = `${column.sql} IN (SELECT value FROM json_each(?))`;
  const params = [JSON.stringify(values)];
  if (areNumbers && (values.includes(0) || values.includes(1))) {
    return { sql: `(${isMember} AND ${column.type} NOT IN ('true', 'false'))`, params };
  }
  return { sql: `(${isMember})`, params };
}

function compilePattern(
  column: Column,
  pattern: unknown,
  ignoresCase: boolean,
): SqlFragment | null {
  if (!isPlainString(pattern)) return null;
  let matches: string;
  let sqlPattern = pattern;
  if (ignoresCase) {
    // SQLite folds only A-Z, JavaScript folds every script.
    // oxlint-disable-next-line no-control-regex
    if (!/^[\x00-\x7f]*$/.test(pattern) || pattern.includes("_")) return null;
    matches = `${column.sql} LIKE ?`;
  } else {
    // SQLite's LIKE ignores case. GLOB does not, but has other wildcards.
    if (pattern.includes("_")) return null;
    sqlPattern = pattern.replace(/[*?[]/g, "[$&]").replaceAll("%", "*");
    matches = `${column.sql} GLOB ?`;
  }
  return {
    sql: `(CASE WHEN ${column.sql} IS NULL THEN NULL WHEN ${column.type} = 'text' THEN ${matches} ELSE 0 END)`,
    params: [sqlPattern],
  };
}

const mirroredOperators: Record<string, string> = { gt: "lt", gte: "lte", lt: "gt", lte: "gte" };

/**
 * Translates a TanStack DB condition into SQL that is true, false or unknown for
 * exactly the same rows. Returns `null` for anything it cannot promise that for.
 */
export function compileCondition(
  expression: Expression,
  options: CompileOptions,
): SqlFragment | null {
  if (expression.type === "val") {
    if (typeof expression.value === "boolean") {
      return { sql: expression.value ? "1" : "0", params: [] };
    }
    return null;
  }
  if (expression.type === "ref") return null;

  const { name, args } = expression;
  if (name === "and" || name === "or") {
    const parts = args.map((argument) => compileCondition(argument, options));
    if (parts.length === 0 || parts.includes(null)) return null;
    const compiled = parts as SqlFragment[];
    return {
      sql: `(${compiled.map((part) => part.sql).join(name === "and" ? " AND " : " OR ")})`,
      params: compiled.flatMap((part) => part.params),
    };
  }
  if (name === "not") {
    const inner = args[0] ? compileCondition(args[0], options) : null;
    return inner && { sql: `(NOT ${inner.sql})`, params: inner.params };
  }

  let [left, right] = args;
  let operator = name;
  if (
    left?.type === "val" &&
    right?.type === "ref" &&
    (name === "eq" || name in mirroredOperators)
  ) {
    [left, right] = [right, left];
    operator = mirroredOperators[name] ?? name;
  }
  if (left?.type !== "ref") return null;
  const column = columnOf(left, options);
  if (column === null) return null;

  if (operator === "isNull") return { sql: `(${column.type} IS 'null')`, params: [] };
  if (operator === "isUndefined") return { sql: `(${column.type} IS NULL)`, params: [] };

  if (right?.type !== "val") return null;
  const { value } = right as IR.Value;
  if (operator === "eq") return compileEquality(column, value);
  if (operator === "in") return compileMembership(column, value);
  if (operator === "like" || operator === "ilike") {
    return compilePattern(column, value, operator === "ilike");
  }
  const sqlOperator = comparisonOperators[operator];
  if (sqlOperator === undefined) return null;
  if (value === null || value === undefined) return { sql: "NULL", params: [] };
  const isComparable =
    (typeof value === "number" && Number.isFinite(value)) || isPlainString(value);
  if (!isComparable) return null;
  return { sql: `(${column.sql} ${sqlOperator} ?)`, params: [value as SqlValue] };
}

/**
 * The parts of a condition that SQL can check. `isExact` is false when some
 * were left out: the result then also contains rows that do not match.
 */
export function compileFilter(
  where: Expression | undefined,
  options: CompileOptions,
): SqlFragment & { isExact: boolean } {
  if (where === undefined) return { sql: "1", params: [], isExact: true };
  const whole = compileCondition(where, options);
  if (whole) return { ...whole, isExact: true };
  if (where.type === "func" && where.name === "and") {
    const parts = where.args.map((argument) => compileFilter(argument, options));
    return {
      sql: `(${parts.map((part) => part.sql).join(" AND ")})`,
      params: parts.flatMap((part) => part.params),
      isExact: parts.every((part) => part.isExact),
    };
  }
  return { sql: "1", params: [], isExact: false };
}

/** `null` when SQL cannot sort the way the query asks, for example by locale. */
export function compileOrderBy(orderBy: IR.OrderBy, options: CompileOptions): string | null {
  const terms: string[] = [];
  for (const { expression, compareOptions } of orderBy) {
    if (expression.type !== "ref" || compareOptions.stringSort !== "lexical") return null;
    const column = columnOf(expression, options);
    if (column === null) return null;
    terms.push(
      `${column.sql} ${compareOptions.direction === "desc" ? "DESC" : "ASC"} ` +
        `NULLS ${compareOptions.nulls === "last" ? "LAST" : "FIRST"}`,
    );
  }
  return terms.join(", ");
}

/** The sorted fields as SQL that yields JSON values, or `null` when one is not a plain field. */
export function compileSortFields(orderBy: IR.OrderBy, options: CompileOptions): string[] | null {
  const fields: string[] = [];
  for (const { expression } of orderBy) {
    if (expression.type !== "ref") return null;
    const column = columnOf(expression, options);
    if (column === null) return null;
    // `->` keeps the JSON type: `true` stays `true`, and a list stays a list.
    fields.push(column.jsonSql);
  }
  return fields;
}
