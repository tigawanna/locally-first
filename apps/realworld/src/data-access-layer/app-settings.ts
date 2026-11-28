import type { AppDb, AppSettings } from "./collections";
import { ensureDb } from "./collections";

export const APP_SETTINGS_ID = "app";

const DEFAULT_APP_SETTINGS: AppSettings = {
  id: APP_SETTINGS_ID,
  theme: "dark",
  language: "en",
};

/** Seed domain preferences after ensureDb() has hydrated persisted collections. */
export async function ensureAppSettings(): Promise<AppDb> {
  const database = await ensureDb();
  if (!database.collections.settings.get(APP_SETTINGS_ID)) {
    await database.collections.settings.insert(DEFAULT_APP_SETTINGS).isPersisted.promise;
  }
  return database;
}
