import type { OutboxEvent } from "./types";

/**
 * The newest pending events of one row that a new update may replace: after the
 * last delete, and after the last event that is being sent right now.
 *
 * An event that may have reached the server stays too. Replacing it would send
 * the edit against the version before it, and the server would then see this
 * device conflict with itself.
 */
export function foldableTail(
  pendingOldestFirst: ReadonlyArray<OutboxEvent>,
  isBeingSent: (eventId: string) => boolean,
): OutboxEvent[] {
  const tail: OutboxEvent[] = [];
  for (let index = pendingOldestFirst.length - 1; index >= 0; index--) {
    const event = pendingOldestFirst[index]!;
    if (event.type === "delete" || event.maybeSent || isBeingSent(event.eventId)) break;
    tail.unshift(event);
  }
  return tail;
}

/** What the replacement of `tail` keeps from the events it replaces. */
export function foldedOrigin(
  tail: ReadonlyArray<OutboxEvent>,
): Pick<OutboxEvent, "type" | "previous" | "baseVersion"> {
  const oldest = tail[0]!;
  if (tail.some((event) => event.type === "insert")) {
    return { type: "insert", previous: null, baseVersion: oldest.baseVersion };
  }
  return {
    type: "update",
    previous: oldest.previous ?? oldest.payload,
    baseVersion: oldest.baseVersion,
  };
}
