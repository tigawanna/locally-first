import { spawn, type ChildProcess } from "node:child_process";
import { existsSync, readdirSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";

/** BENCH_BROWSER, else an installed Chrome or Chromium, else one Playwright downloaded. */
export function findChromium(): string {
  if (process.env.BENCH_BROWSER) return process.env.BENCH_BROWSER;
  const installed = [
    "/usr/bin/google-chrome",
    "/usr/bin/chromium",
    "/usr/bin/chromium-browser",
    "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
  ].find((path) => existsSync(path));
  if (installed) return installed;

  const playwrightCache = join(homedir(), ".cache/ms-playwright");
  if (existsSync(playwrightCache)) {
    for (const directory of readdirSync(playwrightCache).sort().reverse()) {
      const candidate = join(playwrightCache, directory, "chrome-linux64/chrome");
      if (directory.startsWith("chromium-") && existsSync(candidate)) return candidate;
    }
  }
  throw new Error("No Chrome or Chromium found. Set BENCH_BROWSER to its path.");
}

/**
 * Starts a real browser in headless mode with its own profile. Headless pages
 * count as visible, so timers are not throttled the way a background tab's are.
 */
export function launchBrowser(
  url: string,
  profileDirectory: string,
  extraFlags: string[] = [],
): ChildProcess {
  return spawn(
    findChromium(),
    [
      "--headless=new",
      `--user-data-dir=${profileDirectory}`,
      "--no-first-run",
      "--no-default-browser-check",
      "--disable-extensions",
      "--disable-background-networking",
      "--disable-background-timer-throttling",
      "--disable-renderer-backgrounding",
      "--disable-backgrounding-occluded-windows",
      // Answers measureUserAgentSpecificMemory() at once instead of at the next garbage collection.
      "--enable-blink-features=ForceEagerMeasureMemory",
      ...extraFlags,
      url,
    ],
    { stdio: "ignore" },
  );
}
