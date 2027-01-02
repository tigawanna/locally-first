import { IR } from "@tanstack/db";

import type { SqlValue } from "./database";
import { quoteIdentifier, quoteText } from "./sql-text";
import type { SyncedTable } from "./tables";

export type SqlFragment = { sql: string; params: SqlValue[] };

type Expression = IR.BasicExpression;

const comparisonOperators: Record<string, string> = { gt: ">", gte: ">=", lt: "<", lte: "<=" };
const mirroredOperators: Record<string, string> = { gt: "lt", gte: "lte", lt: "gt", lte: "gte" };

/** A field of a query, as SQL. The table is always called `r`. */
type Operand = {
  /** The value. */
  sql: string;
  /** Its type name: `text`, `integer`, `real`, `null`, or a JSON type. */
  type: string;
  isBoolean: boolean;
  isNull: string;
  isUndefined: string;
};

function operandOf(ref: IR.PropRef, table: SyncedTable): Operand | null {
  const [field, ...nested] = IR.getPropRefPropertyPath(ref).map(String);
  const column = table.columns.find((candidate) => candidate.field === field);
  if (!column || column.kind === "blob") return null;
  const name = `r.${quoteIdentifier(column.name)}`;
  if (column.kind !== "json") {
    if (nested.length > 0) return null;
    return {
      sql: name,
      type: `typeof(${name})`,
      isBoolean: column.kind === "boolean",
      isNull: `(${name} IS NULL)`,
      isUndefined: "0",
    };
  }

  // A number may be an array index, and JSON does not store the length of a list.
  if (nested.some((segment) => /^\d+$/.test(segment)) || nested.at(-1) === "length") return null;
  const paths = [quoteText("$")];
  for (let depth = 1; depth <= nested.length; depth++) {
    const segments = nested.slice(0, depth).map((segment) => `.${JSON.stringify(segment)}`);
    paths.push(quoteText(`$${segments.join("")}`));
  }
  const isNull = paths.map((path) => `json_type(${name}, ${path}) IS 'null'`).join(" OR ");
  const path = paths.at(-1)!;
  return {
    sql: `json_extract(${name}, ${path})`,
    type: `IFNULL(json_type(${name}, ${path}), 'null')`,
    isBoolean: false,
    isNull: `(${name} IS NULL OR ${isNull})`,
    isUndefined: `(json_type(${name}, ${path}) IS NULL AND ${name} IS NOT NULL AND NOT (${isNull}))`,
  };
}

/** Strings that SQLite stores and compares exactly like JavaScript does. */
function isPlainString(value: unknown): value is string {
  return typeof value === "string" && !/\0|\p{Surrogate}/u.test(value);
}

function isFiniteNumber(value: unknown): value is number {
  return typeof value === "number" && Number.isFinite(value);
}

/**
 * Comparisons convert types in SQLite: a text column holding `1` equals the
 * number 1. `null` passes, so that the comparison itself stays unknown.
 */
function hasTypeOf(operand: Operand, value: string | number): string {
  const types = typeof value === "string" ? "'text', 'null'" : "'integer', 'real', 'null'";
  return `${operand.type} IN (${types})`;
}

/** For a value the field can never have: false, or unknown for a missing field. */
function never(operand: Operand): SqlFragment {
  return { sql: `(${operand.sql} IS NULL AND NULL)`, params: [] };
}

function compileComparison(
  operand: Operand,
  sqlOperator: string,
  value: unknown,
): SqlFragment | null {
  if (value === null || value === undefined) return { sql: "NULL", params: [] };
  if (typeof value === "boolean") {
    if (operand.isBoolean) {
      return { sql: `(${operand.sql} ${sqlOperator} ${Number(value)})`, params: [] };
    }
    if (sqlOperator !== "=") return null;
    return {
      sql: `(${operand.sql} = ${Number(value)} AND ${operand.type} IN ('${value}', 'null'))`,
      params: [],
    };
  }
  if (!isFiniteNumber(value) && !isPlainString(value)) return null;
  if (operand.isBoolean) return sqlOperator === "=" ? never(operand) : null;
  // The column may be declared to ignore case. JavaScript does not.
  const collation = typeof value === "string" ? " COLLATE BINARY" : "";
  return {
    sql: `(${operand.sql}${collation} ${sqlOperator} ? AND ${hasTypeOf(operand, value)})`,
    params: [value],
  };
}

function compileMembership(operand: Operand, list: unknown): SqlFragment | null {
  if (!Array.isArray(list)) return null;
  const values = list.filter((value) => value !== null && value !== undefined) as unknown[];
  const texts = values.filter(isPlainString);
  const numbers = values.filter(isFiniteNumber);
  const booleans = [true, false].filter((value) => values.includes(value));
  const known = new Set<unknown>([...texts, ...numbers, ...booleans]);
  if (values.some((value) => !known.has(value))) return null;

  const parts = booleans.map((value) => compileComparison(operand, "=", value)!);
  if (!operand.isBoolean) {
    for (const group of [texts, numbers]) {
      if (group.length === 0) continue;
      const collation = group === texts ? " COLLATE BINARY" : "";
      parts.push({
        sql:
          `(${operand.sql}${collation} IN (SELECT value FROM json_each(?)) ` +
          `AND ${hasTypeOf(operand, group[0]!)})`,
        params: [JSON.stringify(group)],
      });
    }
  }
  if (parts.length === 0) return never(operand);
  return {
    sql: `(${parts.map((part) => part.sql).join(" OR ")})`,
    params: parts.flatMap((part) => part.params),
  };
}

function compilePattern(
  operand: Operand,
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
    matches = `${operand.sql} LIKE ?`;
  } else {
    // SQLite's LIKE ignores case. GLOB does not, but has other wildcards.
    if (pattern.includes("_")) return null;
    sqlPattern = pattern.replace(/[*?[]/g, "[$&]").replaceAll("%", "*");
    matches = `${operand.sql} GLOB ?`;
  }
  return { sql: `(${matches} AND ${hasTypeOf(operand, pattern)})`, params: [sqlPattern] };
}

/**
 * Translates a TanStack DB condition into SQL that is true, false or unknown for
 * the same rows. Returns `null` for anything it cannot promise that for.
 */
function compileCondition(expression: Expression, table: SyncedTable): SqlFragment | null {
  if (expression.type === "val") {
    if (typeof expression.value !== "boolean") return null;
    return { sql: expression.value ? "1" : "0", params: [] };
  }
  if (expression.type === "ref") return null;

  const { name, args } = expression;
  if (name === "and" || name === "or") {
    const parts = args.map((argument) => compileCondition(argument, table));
    if (parts.length === 0 || parts.includes(null)) return null;
    const compiled = parts as SqlFragment[];
    return {
      sql: `(${compiled.map((part) => part.sql).join(name === "and" ? " AND " : " OR ")})`,
      params: compiled.flatMap((part) => part.params),
    };
  }
  if (name === "not") {
    const inner = args[0] ? compileCondition(args[0], table) : null;
    return inner && { sql: `(NOT ${inner.sql})`, params: inner.params };
  }

  let [left, right] = args;
  let operator = name;
  const canSwap = name === "eq" || name in mirroredOperators;
  if (left?.type === "val" && right?.type === "ref" && canSwap) {
    [left, right] = [right, left];
    operator = mirroredOperators[name] ?? name;
  }
  if (left?.type !== "ref") return null;
  const operand = operandOf(left, table);
  if (operand === null) return null;
  if (operator === "isNull") return { sql: operand.isNull, params: [] };
  if (operator === "isUndefined") return { sql: operand.isUndefined, params: [] };

  if (right?.type !== "val") return null;
  const { value } = right as IR.Value;
  if (operator === "eq") return compileComparison(operand, "=", value);
  if (operator === "in") return compileMembership(operand, value);
  if (operator === "like" || operator === "ilike") {
    return compilePattern(operand, value, operator === "ilike");
  }
  const sqlOperator = comparisonOperators[operator];
  return sqlOperator === undefined ? null : compileComparison(operand, sqlOperator, value);
}

function describeExpression(expression: Expression): string {
  if (expression.type === "val") return JSON.stringify(expression.value) ?? "undefined";
  if (expression.type === "ref") return IR.getPropRefPropertyPath(expression).join(".");
  return `${expression.name}(${expression.args.map(describeExpression).join(", ")})`;
}

export type CompiledFilter = SqlFragment & {
  /** The parts SQL cannot check. Without them the result has rows that do not match. */
  unsupported: string[];
};

export function compileFilter(where: Expression | undefined, table: SyncedTable): CompiledFilter {
  if (where === undefined) return { sql: "1", params: [], unsupported: [] };
  const whole = compileCondition(where, table);
  if (whole) return { ...whole, unsupported: [] };
  if (where.type === "func" && where.name === "and") {
    const parts = where.args.map((argument) => compileFilter(argument, table));
    return {
      sql: `(${parts.map((part) => part.sql).join(" AND ")})`,
      params: parts.flatMap((part) => part.params),
      unsupported: parts.flatMap((part) => part.unsupported),
    };
  }
  return { sql: "1", params: [], unsupported: [describeExpression(where)] };
}

export function compileOrderBy(
  orderBy: IR.OrderBy,
  table: SyncedTable,
): { sql: string; unsupported: string[] } {
  const terms: string[] = [];
  const unsupported: string[] = [];
  for (const { expression, compareOptions } of orderBy) {
    const operand = expression.type === "ref" ? operandOf(expression, table) : null;
    if (operand === null) {
      unsupported.push(`order by ${describeExpression(expression)}`);
    } else if (compareOptions.stringSort !== "lexical") {
      unsupported.push(`order by ${describeExpression(expression)} in the order of a language`);
    } else {
      terms.push(
        `${operand.sql} COLLATE BINARY ${compareOptions.direction === "desc" ? "DESC" : "ASC"} ` +
          `NULLS ${compareOptions.nulls === "last" ? "LAST" : "FIRST"}`,
      );
    }
  }
  terms.push(`r.${quoteIdentifier(table.key)}`);
  return { sql: terms.join(", "), unsupported };
}
