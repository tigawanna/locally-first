/** Does a field that was deleted from a row stay deleted on disk? TanStack packages only, then replay. */
import { createCollection } from "@tanstack/db";
import {
  createNodeSQLitePersistence,
  persistedCollectionOptions,
} from "@tanstack/node-db-sqlite-persistence";
import Database from "better-sqlite3";

type Note = { id: string; title: string; color?: string };
const database = new Database(":memory:");
function open() {
  return createCollection(
    persistedCollectionOptions<Note, string>({
      id: "notes",
      getKey: (note) => note.id,
      persistence: createNodeSQLitePersistence({ database }),
      schemaVersion: 1,
    } as never),
  ) as any;
}
const show = (row: any) =>
  JSON.stringify(
    row && Object.fromEntries(Object.entries(row).filter(([key]) => !key.startsWith("$"))),
  );
let notes = open();
await notes.preload();
for (const id of ["local", "replayed"])
  await notes.insert({ id, title: "t", color: "blue" }).when("settled");
await notes.update("local", (draft: Note) => void delete draft.color).when("settled");
const payload = { id: "replayed", title: "t" };
await notes.utils.acceptMutations({
  mutations: [
    {
      mutationId: "m",
      type: (process.argv[2] ?? "update") as string,
      key: "replayed",
      modified: payload,
      original: payload,
      changes: payload,
      collection: notes,
    },
  ],
});
console.log("in memory:  ", show(notes.get("local")), show(notes.get("replayed")));
await notes.cleanup();
notes = open();
await notes.preload();
console.log("after reopen:", show(notes.get("local")), show(notes.get("replayed")));
process.exit(0);
