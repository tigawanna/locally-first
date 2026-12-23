import { BrowserWASQLiteDriver } from "./browser-wa-sqlite-driver";
import type {
  BrowserPlatformConfig,
  BrowserPlatformDeps,
  BrowserPlatformResult,
} from "./browser-types";

export type {
  BrowserCoordinatorInstance,
  BrowserPlatformConfig,
  BrowserPlatformDeps,
  BrowserPlatformResult,
} from "./browser-types";

export type { BrowserWASQLiteDatabase } from "./browser-wa-sqlite-driver";

/** How long an open keeps trying while the previous page still holds the file. */
const LOCKED_FILE_WAIT_MS = 5_000;
const LOCKED_FILE_RETRY_MS = 50;

/**
 * SQLite could not open the file. Missing browser support, a bad name and a
 * timeout are reported differently, and waiting does not help with those.
 */
function isFileOpenFailure(error: unknown): boolean {
  return error instanceof Error && /sqlite3_open_v2|NoModificationAllowedError/.test(error.message);
}

/**
 * After a reload, the old page's SQLite worker holds the file until the
 * statement it was running ends, which after a large write is later than the
 * new page's first open. Tries again until the file is free.
 */
async function openWhenFileIsFree<TDatabase>(open: () => Promise<TDatabase>): Promise<TDatabase> {
  const giveUpAt = Date.now() + LOCKED_FILE_WAIT_MS;
  for (;;) {
    try {
      return await open();
    } catch (error) {
      if (!isFileOpenFailure(error) || Date.now() >= giveUpAt) throw error;
      await new Promise((resolve) => setTimeout(resolve, LOCKED_FILE_RETRY_MS));
    }
  }
}

/**
 * Opens OPFS SQLite, a cross-tab coordinator, and TanStack persistence.
 * Prefer {@link createBrowserEventSourcedDB}; call this only when you need the
 * raw `persistence` / `close` pair (for example a custom handle).
 *
 * @example
 * ```ts
 * import { createBrowserPlatform } from "event-sourced-collection/browser"
 * import {
 *   BrowserCollectionCoordinator,
 *   createBrowserWASQLitePersistence,
 *   openBrowserWASQLiteOPFSDatabase,
 * } from "@tanstack/browser-db-sqlite-persistence"
 *
 * const platform = await createBrowserPlatform(
 *   {
 *     openBrowserWASQLiteOPFSDatabase,
 *     createBrowserWASQLitePersistence,
 *     BrowserCollectionCoordinator,
 *   },
 *   { databaseName: "app.sqlite" },
 * )
 *
 * // pass platform.persistence into createEventSourcedDB
 * await platform.close()
 * ```
 */
export async function createBrowserPlatform(
  deps: BrowserPlatformDeps,
  config: BrowserPlatformConfig,
): Promise<BrowserPlatformResult> {
  const database = await openWhenFileIsFree(() =>
    deps.openBrowserWASQLiteOPFSDatabase({ databaseName: config.databaseName } as never),
  );

  const coordinator = new deps.BrowserCollectionCoordinator({
    dbName: config.coordinatorDbName ?? config.databaseName.replace(/\.sqlite$/, ""),
  } as never);

  const persistence = deps.createBrowserWASQLitePersistence({
    database,
    coordinator,
  } as never);

  const driver = new BrowserWASQLiteDriver(database);

  return {
    driver,
    persistence,
    close: async () => {
      coordinator.dispose();
      await driver.close();
    },
  };
}
