/**
 * One device. The database file is copied after every commit, and each copy is
 * reopened as if the app had died right there, with the server log as it was.
 * After a sync the device and the server must agree, and the rows must be the
 * ones from before or after the step that was interrupted.
 * Usage: probe-crash-points.ts [runs] [firstSeed]
 */
import { createCollection } from "@tanstack/db";
import {
  createNodeSQLitePersistence,
  persistedCollectionOptions,
} from "@tanstack/node-db-sqlite-persistence";
import Database from "better-sqlite3";

import { createEventSourcedDB } from "../../src/core/create-event-sourced-db";
import type { ServerEvent, SyncTransport } from "../../src/core/types";
import { createMockSyncBackend, type MockSyncBackend } from "../../src/testing/mock-sync-backend";

type Note = { id: string; title: string; color: string };
const runs = Number(process.argv[2] ?? 20);
const firstSeed = Number(process.argv[3] ?? 1);

function random(seed: number) {
  let state = seed * 2654435761;
  return (limit: number) => {
    state = (state + 0x6d2b79f5) | 0;
    let mixed = Math.imul(state ^ (state >>> 15), 1 | state);
    mixed = (mixed + Math.imul(mixed ^ (mixed >>> 7), 61 | mixed)) ^ mixed;
    return ((mixed ^ (mixed >>> 14)) >>> 0) % limit;
  };
}
function watchCommits(sqlite: Database.Database, onCommit: () => void) {
  let seen = -1;
  const check = () => {
    if (sqlite.inTransaction) return;
    const changes = sqlite.prepare("SELECT total_changes()").pluck().get() as number;
    if (changes !== seen) {
      seen = changes;
      onCommit();
    }
  };
  return new Proxy(sqlite, {
    get(target, property) {
      const value = Reflect.get(target, property, target);
      if (property === "exec")
        return (sql: string) => {
          const r = target.exec(sql);
          check();
          return r;
        };
      if (property === "prepare")
        return (sql: string) => {
          const statement = target.prepare(sql);
          return new Proxy(statement, {
            get(s, p) {
              const member = Reflect.get(s, p, s);
              if (typeof member !== "function") return member;
              if (p === "run")
                return (...args: unknown[]) => {
                  const r = member.apply(s, args);
                  check();
                  return r;
                };
              return member.bind(s);
            },
          });
        };
      return typeof value === "function" ? value.bind(target) : value;
    },
  });
}
type Options = { compactOnWrite: boolean; recordLocalEchoes: boolean };
function open(sqlite: Database.Database, sync: SyncTransport, options: Options) {
  return createEventSourcedDB<{ notes: { getKey: (note: Note) => string } }>({
    sync,
    ...options,
    retry: { baseDelayMs: 0, maxDelayMs: 0 },
    persistence: createNodeSQLitePersistence({ database: sqlite }),
    createCollection,
    persistedCollectionOptions,
    collections: { notes: { getKey: (note: Note) => note.id } },
  });
}
const fold = (events: ReadonlyArray<ServerEvent>) => {
  const rows = new Map<string, Note>();
  for (const event of events)
    event.type === "delete"
      ? rows.delete(String(event.key))
      : rows.set(String(event.key), event.payload as Note);
  return show(rows.values());
};
const show = (rows: Iterable<Note>) =>
  [...rows]
    .sort((a, b) => a.id.localeCompare(b.id))
    .map((n) => `${n.id}:${n.title}/${n.color}`)
    .join(" ") || "empty";
function forkServer(events: ServerEvent[]): MockSyncBackend {
  const server = createMockSyncBackend();
  for (const event of events) server.seed({ ...event, clientId: event.clientId ?? undefined });
  return server;
}

let crashes = 0;
const failures: { seed: number; options: Options; trace: string[]; problem: string }[] = [];
const started = Date.now();
for (let seed = firstSeed; seed < firstSeed + runs; seed++) {
  const pick = random(seed);
  const options = { compactOnWrite: pick(2) === 1, recordLocalEchoes: pick(2) === 1 };
  const server = createMockSyncBackend();
  const raw = new Database(":memory:");
  let copies: { file: Buffer; events: ServerEvent[] }[] = [];
  let watching = false;
  const watched = watchCommits(raw, () => {
    if (watching) copies.push({ file: raw.serialize(), events: [...server.events] });
  });
  const db = await open(watched, server, options);
  const { notes } = db.collections;
  const trace: string[] = [];
  let before = "empty";
  for (let step = 0; step < 6; step++) {
    copies = [];
    watching = true;
    const id = `n${pick(2)}`;
    const other = `n${2 + pick(2)}`;
    const action = pick(6);
    if (action === 0) {
      trace.push("sync");
      await db.sync();
    } else if (action === 1 && notes.has(id)) {
      trace.push(`delete ${id}`);
      await notes.delete(id).when("settled");
    } else if (action === 2 && !notes.has(id) && !notes.has(other)) {
      trace.push(`insert ${id}+${other}=${step}`);
      await notes
        .insert([id, other].map((key) => ({ id: key, title: `${step}`, color: `${step}` })))
        .when("settled");
    } else if (action === 3 && notes.has(id) && notes.has(other)) {
      trace.push(`update ${id}+${other}=${step}`);
      await notes
        .update([id, other], (drafts) => {
          for (const draft of drafts) draft.title = `${step}`;
        })
        .when("settled");
    } else if (notes.has(id)) {
      trace.push(`update ${id}=${step}`);
      await notes.update(id, (draft) => void (draft.title = `${step}`)).when("settled");
    } else {
      trace.push(`insert ${id}=${step}`);
      await notes.insert({ id, title: `${step}`, color: `${step}` }).when("settled");
    }
    watching = false;
    const after = show(notes.values());
    for (const [index, copy] of copies.entries()) {
      crashes++;
      const forked = forkServer(copy.events);
      const reopened = await open(new Database(copy.file), forked, options);
      const onOpen = show(reopened.collections.notes.values());
      await reopened.sync();
      const rows = show(reopened.collections.notes.values());
      const serverRows = fold(forked.events);
      const pending = reopened.getSyncStatus().pendingCount;
      const at = `copy ${index + 1}/${copies.length}`;
      let problem = "";
      if (rows !== serverRows) problem = `${at}: device ${rows}, server ${serverRows}`;
      else if (rows !== before && rows !== after)
        problem = `${at}: shows ${rows}, expected ${before} or ${after}`;
      else if (onOpen !== rows) problem = `${at}: opened with ${onOpen}, became ${rows}`;
      else if (pending) problem = `${at}: ${pending} still pending`;
      if (problem) failures.push({ seed, options, trace: [...trace], problem });
      reopened.dispose();
    }
    before = after;
  }
  db.dispose();
}
console.log(
  `${failures.length} bad crash points of ${crashes} in ${runs} histories, ${Date.now() - started} ms`,
);
for (const failure of failures.sort((a, b) => a.trace.length - b.trace.length).slice(0, 6))
  console.log(JSON.stringify(failure));
process.exit(0);
