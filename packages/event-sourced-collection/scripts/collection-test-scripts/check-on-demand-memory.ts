import {
  createCollection,
  createLiveQueryCollection,
  eq,
  queryOnce,
  BasicIndex,
} from "@tanstack/db";
import {
  createNodeSQLitePersistence,
  persistedCollectionOptions,
} from "@tanstack/node-db-sqlite-persistence";
import Database from "better-sqlite3";
type Row = { id: string; sync: boolean; text: string };
const sqlite = new Database(":memory:");
const persistence = createNodeSQLitePersistence({ database: sqlite });
const open = (syncMode: "eager" | "on-demand") => {
  const c = createCollection(
    persistedCollectionOptions<Row, string>({
      id: "rows",
      getKey: (r) => r.id,
      persistence,
      schemaVersion: 1,
      syncMode,
      gcTime: Infinity,
    }),
  );
  c.createIndex((r) => r.sync, { name: "by-sync", indexType: BasicIndex });
  return c;
};
const a = open("eager");
await a.preload();
await a
  .insert(Array.from({ length: 10 }, (_, i) => ({ id: "r" + i, sync: i < 7, text: "t" })))
  .when("settled");
const b = open("on-demand");
console.log("start size", b.size);
console.log(
  "queryOnce synced",
  (await queryOnce((q) => q.from({ r: b }).where(({ r }) => eq(r.sync, true)))).length,
  "in memory after:",
  b.size,
);
await new Promise((r) => setTimeout(r, 50));
console.log("50ms later in memory", b.size);
const live = createLiveQueryCollection({
  query: (q) => q.from({ r: b }).where(({ r }) => eq(r.sync, false)),
  startSync: true,
  gcTime: Infinity,
});
const sub = live.subscribeChanges(() => {});
await live.preload();
console.log("live unsynced", live.size, "in memory", b.size);
await b.update("r8", (d) => void (d.sync = true)).when("settled");
console.log("after settling r8: live", live.size, "in memory", b.size, "has r8", b.has("r8"));
await b.insert({ id: "new", sync: false, text: "n" }).when("settled");
console.log("after insert: live", live.size, "in memory", b.size);
await b.insert({ id: "new2", sync: true, text: "n" }).when("settled");
console.log("after synced insert: in memory", b.size, b.has("new2"));
try {
  b.delete("r1");
} catch (e) {
  console.log("delete unloaded:", (e as Error).name);
}
await (b.utils as any).acceptMutations({
  mutations: [
    {
      mutationId: "m",
      type: "delete",
      key: "r1",
      modified: { id: "r1" },
      original: { id: "r1" },
      changes: {},
      collection: b,
    },
  ],
});
console.log(
  "rows on disk",
  (
    await (persistence as any).adapter.loadResumeSnapshot(
      { kind: "eager", collectionId: "rows" },
      { includeRows: true },
    )
  ).rows.length,
);
sub.unsubscribe();
