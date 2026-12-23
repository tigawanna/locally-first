/** Test helpers. This entry needs `better-sqlite3`, so the main entry must not import it. */
export { createSqliteEventLogBackend } from "./testing/sqlite-event-log-backend";
export type {
  SqliteEventLogBackend,
  SqliteEventLogBackendOptions,
} from "./testing/sqlite-event-log-backend";
