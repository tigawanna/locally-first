import type { OutboxEntry } from "../core/types";

function jsonEqual(left: unknown, right: unknown): boolean {
  if (Object.is(left, right)) return true;
  if (typeof left !== typeof right || left === null || right === null) return false;
  if (Array.isArray(left) || Array.isArray(right)) {
    if (!Array.isArray(left) || !Array.isArray(right) || left.length !== right.length) {
      return false;
    }
    return left.every((value, index) => jsonEqual(value, right[index]));
  }
  if (typeof left !== "object" || typeof right !== "object") return false;

  const leftRecord = left as Record<string, unknown>;
  const rightRecord = right as Record<string, unknown>;
  const keys = new Set([...Object.keys(leftRecord), ...Object.keys(rightRecord)]);
  // JSON leaves out undefined fields, so a missing field equals an undefined one.
  return [...keys].every((key) => jsonEqual(leftRecord[key], rightRecord[key]));
}

/** The stored fields. TanStack adds its own to every row it hands out, such as `$origin`. */
function storedFields(row: Record<string, unknown>): Record<string, unknown> {
  return Object.fromEntries(Object.entries(row).filter(([field]) => !tanstackFields.has(field)));
}

const tanstackFields = new Set([
  "$hasPendingWrites",
  "$synced", // its name before TanStack DB 1.0
  "$origin",
  "$key",
  "$collectionId",
]);

/** True when a stored row is exactly what this event left behind. */
export function rowShowsEvent(
  row: Record<string, unknown> | undefined,
  event: Pick<OutboxEntry, "type" | "payload">,
): boolean {
  if (event.type === "delete") return row === undefined;
  return row !== undefined && jsonEqual(storedFields(event.payload), storedFields(row));
}
