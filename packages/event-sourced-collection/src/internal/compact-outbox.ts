import { eq, queryOnce, type Collection } from "@tanstack/db";

import type { SeqCounter } from "../core/event-sourced-db/refs";
import type { CompactOutboxResult, OutboxEntry } from "../core/types";
import { readOutboxEntry } from "./collection-queries";
import { journalOutboxReplacements, type OutboxJournalEntry } from "./outbox-recovery";
import { runCollectionTransaction } from "./outbox-transaction";

/**
 * Outbox events for one row that have not been pushed yet, oldest first.
 * Synced rows stay; the server already has them, and a later compaction has
 * to merge with them upstream.
 */
export async function unpushedOutboxEventsForKey(
  outbox: Collection<OutboxEntry, string>,
  collectionId: string,
  key: string | number,
): Promise<OutboxEntry[]> {
  const events = await eventsForKey(outbox, collectionId, key);
  return events.filter((event) => !event.sync);
}

/** Unpushed events per row key for a multi-row edit, read in one pass over the outbox. */
export function unpushedOutboxEventsForKeys(
  outbox: Collection<OutboxEntry, string>,
  collectionId: string,
  keys: ReadonlySet<string | number>,
): Map<string | number, OutboxEntry[]> {
  const eventsByKey = new Map<string | number, OutboxEntry[]>();
  for (const entry of outbox.values()) {
    if (entry.sync || entry.collectionId !== collectionId || !keys.has(entry.key)) continue;
    const events = eventsByKey.get(entry.key) ?? [];
    events.push(entry);
    eventsByKey.set(entry.key, events);
  }
  for (const events of eventsByKey.values()) events.sort((a, b) => a.localSeq - b.localSeq);
  return eventsByKey;
}

/**
 * Body of one event that replaces an unpushed insert/update chain.
 * A chain that still contains the insert, and that the server has not seen,
 * stays an insert. Otherwise it stays an update whose `baseVersion` comes
 * from the oldest event. `previous` is copied along for local use only;
 * the fold is correct without it. `payload` is the whole latest
 * row, so a field set by an earlier edit stays even when later edits change
 * something else.
 *
 * Insert "Task", then set color to "red", then title "Task 1", then "Task 2",
 * none synced. The replacement is one insert whose payload is
 * `{ title: "Task 2", color: "red" }`. The color edit is not dropped.
 *
 * Insert already synced, then title "Task 3" (`baseVersion` "server-event-9",
 * `previous` "Task 2"), then title "Task 4". The replacement is one update
 * from "Task 2" to "Task 4", still based on "server-event-9".
 */
export function foldedOutboxBody(input: {
  unpushedEvents: readonly OutboxEntry[];
  latest: Record<string, unknown>;
  now: number;
}): Pick<
  OutboxEntry,
  "type" | "payload" | "previous" | "baseVersion" | "compaction" | "compactedAt"
> {
  const { unpushedEvents, latest, now } = input;
  const oldest = unpushedEvents[0];
  const hasInsert = unpushedEvents.some((event) => event.type === "insert");
  const seenByServer = unpushedEvents.some((event) => event.sync);
  const type = !seenByServer && hasInsert ? "insert" : "update";
  return {
    type,
    payload: latest,
    previous: type === "insert" ? null : (oldest?.previous ?? oldest?.payload ?? null),
    baseVersion: oldest?.baseVersion ?? null,
    compaction: true,
    compactedAt: now,
  };
}

/**
 * Events after the latest delete.
 * A delete ends one span of this row's history; the next insert starts another.
 * See `splitLives`.
 */
export function eventsAfterLastDelete(events: readonly OutboxEntry[]): OutboxEntry[] {
  for (let index = events.length - 1; index >= 0; index--) {
    if (events[index]?.type === "delete") return events.slice(index + 1);
  }
  return [...events];
}

/** True when this pending chain can be represented by a single insert or update. */
export function canSquash(pending: readonly OutboxEntry[]): boolean {
  return (
    pending.length > 1 &&
    pending.every((entry) => entry.type === "insert" || entry.type === "update")
  );
}

/** Atomically replaces an unpushed chain, with a durable recovery journal. */
export async function replaceUnpushedOutboxEvents(
  outbox: Collection<OutboxEntry, string>,
  journal: Collection<OutboxJournalEntry, string>,
  unpushedEvents: readonly OutboxEntry[],
  outboxRow: OutboxEntry,
  rowEvents: readonly OutboxEntry[],
): Promise<void> {
  await journalOutboxReplacements(journal, [{ replaced: unpushedEvents, replacement: outboxRow }]);
  await runCollectionTransaction(outbox, () => {
    rebaseQueuedEvents(outbox, rowEvents, unpushedEvents.at(-1)!.eventId, outboxRow.eventId);
    outbox.delete(unpushedEvents.map((existing) => existing.eventId));
    outbox.insert(outboxRow);
  });
}

/**
 * True when the event was sent before. It may be on the server although no
 * answer arrived, so it must not be dropped as if the server never saw it.
 */
export function mayBeOnServer(event: OutboxEntry): boolean {
  return event.sync || event.lastAttemptAt !== null;
}

export type CompactableCollection = {
  collectionId: string;
};

/**
 * Contiguous unsynced suffix. Stops at a synced event or one that must stay as
 * it is, such as an event reserved for an in-flight push, so a fold never
 * rewrites a payload that has already left the device.
 */
export function foldableTail(
  events: readonly OutboxEntry[],
  mustStay: (event: OutboxEntry) => boolean = () => false,
): OutboxEntry[] {
  const tail: OutboxEntry[] = [];
  for (let index = events.length - 1; index >= 0; index--) {
    const event = events[index];
    if (!event || event.sync || mustStay(event)) break;
    tail.push(event);
  }
  tail.reverse();
  return tail;
}

/** How many outbox events carry each `txId`. Read once, then used for every fold. */
export function countEventsByTxId(outbox: Collection<OutboxEntry, string>): Map<string, number> {
  const counts = new Map<string, number>();
  for (const entry of outbox.values()) {
    counts.set(entry.txId, (counts.get(entry.txId) ?? 0) + 1);
  }
  return counts;
}

/**
 * The event whose identity the replacement keeps.
 * A fold that shared its `txId` with another row stays in that transaction,
 * preferring the newest such event so the latest multi-row write stays atomic.
 * Otherwise the oldest event wins, which keeps the chain's place in `localSeq`
 * order instead of moving the folded row behind everything queued after it.
 */
export function anchorFoldedEvent(
  chain: readonly OutboxEntry[],
  eventCountByTxId: ReadonlyMap<string, number>,
): OutboxEntry {
  const chainCountByTxId = new Map<string, number>();
  for (const event of chain) {
    chainCountByTxId.set(event.txId, (chainCountByTxId.get(event.txId) ?? 0) + 1);
  }
  for (let index = chain.length - 1; index >= 0; index--) {
    const event = chain[index];
    if (!event) continue;
    const eventsOutsideChain =
      (eventCountByTxId.get(event.txId) ?? 0) - chainCountByTxId.get(event.txId)!;
    if (eventsOutsideChain > 0) return event;
  }
  return chain[0]!;
}

/**
 * One "life" is the outbox events for a single row from its insert until its
 * delete. The delete is the last event of that span. Events after it belong
 * to the next span. `closed` spans already end in a delete. `open` is the
 * span that has not been deleted yet.
 *
 * insert, update, delete, insert, update
 * → closed: [insert, update, delete]
 * → open:   [insert, update]
 */
function splitLives(events: readonly OutboxEntry[]): {
  closed: OutboxEntry[][];
  open: OutboxEntry[];
} {
  const closed: OutboxEntry[][] = [];
  let current: OutboxEntry[] = [];
  for (const event of events) {
    current.push(event);
    if (event.type === "delete") {
      closed.push(current);
      current = [];
    }
  }
  return { closed, open: current };
}

/** Every outbox event of one row, oldest first, through the `by-key` index. */
async function eventsForKey(
  outbox: Collection<OutboxEntry, string>,
  collectionId: string,
  key: string | number,
): Promise<OutboxEntry[]> {
  const rows: ReadonlyArray<unknown> = await queryOnce((q) =>
    q.from({ event: outbox }).where(({ event }) => eq(event.key, key)),
  );
  const events = rows.flatMap((row) => {
    const entry = readOutboxEntry(row);
    return entry?.collectionId === collectionId ? [entry] : [];
  });
  events.sort((a, b) => a.localSeq - b.localSeq);
  return events;
}

/**
 * One delete-ended span is dropped when the server never had the row, or reduced
 * to one delete when it did. The span that is still live folds only its
 * unsynced insert/update tail. "Life" is defined on `splitLives`.
 */
export type CompactFactory = {
  /** One insert or update covering the span that has not been deleted yet. */
  squash: (chain: OutboxEntry[]) => OutboxEntry;
  /**
   * One delete of the row the server already has. `serverRow` is that row as the
   * server last had it, `current` the delete being replaced, `baseVersion` the
   * version the first replaced event was based on.
   */
  deleteRow: (
    serverRow: OutboxEntry["payload"],
    current: OutboxEntry,
    baseVersion: string | null,
  ) => OutboxEntry;
};

/**
 * The event `from` is gone from the outbox and the server will never see it.
 * A later edit must be based on `to` instead; null when the row was never synced.
 */
export type ReplacedRowHead = {
  collectionId: string;
  key: string | number;
  from: string;
  to: string | null;
};

/** Points the queued events that were based on `from` at the version that took its place. */
export function rebaseQueuedEvents(
  outbox: Collection<OutboxEntry, string>,
  events: Iterable<OutboxEntry>,
  from: string,
  to: string | null,
): void {
  const followerIds = [...events]
    .filter((event) => !event.sync && event.baseVersion === from)
    .map((event) => event.eventId);
  if (followerIds.length === 0) return;
  outbox.update(followerIds, (drafts) => {
    for (const draft of drafts) draft.baseVersion = to;
  });
}

/**
 * A span that ends in a delete (`splitLives`). It is dropped only when it starts
 * with its own unsent insert, because then the server never had the row.
 * Otherwise the sent prefix stays and one delete replaces the unsent tail.
 *
 * A missing prefix does not prove the server never had the row: its events are
 * gone after `pruneSyncedEvents()`, and a row pulled from another device never
 * had any here.
 */
async function collapseClosedLife(
  outbox: Collection<OutboxEntry, string>,
  journal: Collection<OutboxJournalEntry, string>,
  life: readonly OutboxEntry[],
  rowEvents: readonly OutboxEntry[],
  factory: CompactFactory,
  isReserved: (eventId: string) => boolean,
  replaceHead: (head: ReplacedRowHead) => Promise<void>,
): Promise<{ compacted: number; removed: number }> {
  const suffixStart = life.findIndex((event) => !mayBeOnServer(event));
  if (suffixStart === -1) return { compacted: 0, removed: 0 };

  const prefix = life.slice(0, suffixStart);
  const suffix = life.slice(suffixStart);
  if (suffix.some((event) => mayBeOnServer(event) || isReserved(event.eventId))) {
    return { compacted: 0, removed: 0 };
  }
  const current = suffix.at(-1);
  if (current?.type !== "delete") return { compacted: 0, removed: 0 };

  const { collectionId, key, eventId: from } = current;
  const oldestUnsent = suffix[0]!;
  const baseVersion = oldestUnsent.baseVersion ?? null;
  if (prefix.length === 0 && oldestUnsent.type === "insert") {
    // Before the events go: after a crash in between, recovery can point the
    // head at a queued event again, but not guess the version before them.
    await replaceHead({ collectionId, key, from, to: baseVersion });
    await runCollectionTransaction(outbox, () => {
      rebaseQueuedEvents(outbox, rowEvents, from, baseVersion);
      outbox.delete(suffix.map((event) => event.eventId));
    });
    return { compacted: 0, removed: suffix.length };
  }

  if (suffix.length === 1) return { compacted: 0, removed: 0 };

  const serverRow = prefix.at(-1)?.payload ?? oldestUnsent.previous ?? current.payload;
  const replacement = factory.deleteRow(serverRow, current, baseVersion);
  await replaceUnpushedOutboxEvents(outbox, journal, suffix, replacement, rowEvents);
  await replaceHead({ collectionId, key, from, to: replacement.eventId });
  return { compacted: 1, removed: suffix.length - 1 };
}

export async function compactOutbox(
  collections: readonly CompactableCollection[],
  outbox: Collection<OutboxEntry, string>,
  journal: Collection<OutboxJournalEntry, string>,
  factory: CompactFactory,
  isReserved: (eventId: string) => boolean = () => false,
  replaceHead: (head: ReplacedRowHead) => Promise<void> = async () => {},
): Promise<CompactOutboxResult> {
  const allowed = new Set(collections.map((item) => item.collectionId));
  const keysByCollection = new Map<string, Set<string | number>>();
  for (const entry of outbox.state.values()) {
    if (!allowed.has(entry.collectionId)) continue;
    const keys = keysByCollection.get(entry.collectionId) ?? new Set<string | number>();
    keys.add(entry.key);
    keysByCollection.set(entry.collectionId, keys);
  }

  let compacted = 0;
  let removed = 0;
  for (const [collectionId, keys] of keysByCollection) {
    for (const key of keys) {
      const events = await eventsForKey(outbox, collectionId, key);
      const { closed } = splitLives(events);

      for (const life of closed) {
        // An earlier span may have moved the base of this one, so read it again.
        const outcome = await collapseClosedLife(
          outbox,
          journal,
          life.map((event) => outbox.get(event.eventId) ?? event),
          events,
          factory,
          isReserved,
          replaceHead,
        );
        compacted += outcome.compacted;
        removed += outcome.removed;
      }

      const { open } = splitLives(await eventsForKey(outbox, collectionId, key));
      const mustStay = (event: OutboxEntry) => mayBeOnServer(event) || isReserved(event.eventId);
      const chain = foldableTail(open, mustStay);
      if (!canSquash(chain)) continue;
      const replacement = factory.squash(chain);
      await replaceUnpushedOutboxEvents(outbox, journal, chain, replacement, []);
      const from = chain.at(-1)!.eventId;
      await replaceHead({ collectionId, key, from, to: replacement.eventId });
      compacted += 1;
      removed += chain.length - 1;
    }
  }
  return { compacted, removed, deferred: false };
}

/**
 * Hands out the next `localSeq`. The counter is raised by the outbox
 * subscription whenever a row arrives (also from another tab), so no scan of
 * the outbox is needed here.
 */
export function allocateLocalSeq(seq: SeqCounter): number {
  const allocated = seq.value;
  seq.value = allocated + 1;
  return allocated;
}

export function nextLocalSeq(outbox: Collection<OutboxEntry, string>): number {
  let max = -1;
  for (const entry of outbox.values()) {
    if (entry.localSeq > max) max = entry.localSeq;
  }
  return max + 1;
}
