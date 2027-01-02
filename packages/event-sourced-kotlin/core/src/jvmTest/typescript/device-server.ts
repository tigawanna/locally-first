/**
 * A server and a device that run the TypeScript engine, for `TypeScriptTest.kt`. Prints its port
 * and ends with its standard input.
 */
import { createServer } from "node:http";
import { createRequire } from "node:module";
import type { AddressInfo } from "node:net";

import { createMockSyncBackend } from "../../../../../event-sourced-collection/src/testing/mock-sync-backend";
import { betterSqlite3 } from "../../../../../event-sourced-sqlite/src/adapters";
import { type EventLog, openEventLog } from "../../../../../event-sourced-sqlite/src/event-log";

const requireFromEngine = createRequire(
  new URL("../../../../../event-sourced-sqlite/package.json", import.meta.url),
);
const Database = requireFromEngine("better-sqlite3");

const backend = createMockSyncBackend({ backendId: "typescript", pageSize: 7 });
let connection: any;
let events: EventLog | undefined;

const commands: Record<string, (body: any) => unknown> = {
  push: (batch) => backend.push(batch),
  pull: ({ since }) => backend.pull(since),
  async open({ path, schema, tables }) {
    connection = new Database(path);
    connection.pragma("foreign_keys = ON");
    events = await openEventLog({
      db: betterSqlite3(connection),
      migrate: { version: "1", run: () => connection.exec(schema) },
      tables,
      sync: backend,
    });
  },
  run({ sql }) {
    const statement = connection.prepare(sql);
    return statement.reader ? statement.all() : (statement.run(), []);
  },
  sync: () => events!.sync(),
  async close() {
    await events!.close();
    connection.close();
  },
};

const server = createServer(async (request, response) => {
  let body = "";
  for await (const chunk of request.setEncoding("utf8")) body += chunk;
  try {
    const answer = await commands[request.url!.slice(1)]!(JSON.parse(body));
    response.end(JSON.stringify(answer ?? null));
  } catch (error) {
    response.statusCode = 500;
    response.end(String((error as Error).stack));
  }
});
server.listen(0, "127.0.0.1", () => console.log((server.address() as AddressInfo).port));
process.stdin.on("end", () => process.exit()).resume();
