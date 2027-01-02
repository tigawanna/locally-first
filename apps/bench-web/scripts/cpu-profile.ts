import { readFileSync } from "node:fs";
import { join } from "node:path";
import { setTimeout as wait } from "node:timers/promises";

export type CpuProfiler = { takeProfile: () => Promise<string> };

/**
 * Attaches to the benchmark page over the DevTools protocol. Each call to
 * `takeProfile` returns everything sampled since the previous one, as the JSON
 * of a `.cpuprofile` file, which Chrome DevTools and VS Code can open.
 */
export async function attachCpuProfiler(profileDirectory: string): Promise<CpuProfiler> {
  let port: string | undefined;
  while (!port) {
    await wait(20);
    try {
      port = readFileSync(join(profileDirectory, "DevToolsActivePort"), "utf8").split("\n")[0];
    } catch {
      // The browser writes the file once it listens.
    }
  }

  let pageSocketUrl: string | undefined;
  while (!pageSocketUrl) {
    const targets = (await (await fetch(`http://127.0.0.1:${port}/json`)).json()) as Array<{
      type: string;
      webSocketDebuggerUrl: string;
    }>;
    pageSocketUrl = targets.find((target) => target.type === "page")?.webSocketDebuggerUrl;
    if (!pageSocketUrl) await wait(20);
  }

  const socket = new WebSocket(pageSocketUrl);
  await new Promise((opened) => socket.addEventListener("open", opened, { once: true }));
  const pending = new Map<number, (result: Record<string, unknown>) => void>();
  socket.addEventListener("message", (event) => {
    const message = JSON.parse(String(event.data)) as {
      id?: number;
      result?: Record<string, unknown>;
    };
    if (message.id !== undefined) pending.get(message.id)?.(message.result ?? {});
  });

  let nextId = 1;
  const call = (method: string, params: object = {}): Promise<Record<string, unknown>> =>
    new Promise((resolveCall) => {
      const id = nextId++;
      pending.set(id, resolveCall);
      socket.send(JSON.stringify({ id, method, params }));
    });

  await call("Profiler.enable");
  await call("Profiler.setSamplingInterval", { interval: 1000 });
  await call("Profiler.start");
  return {
    async takeProfile() {
      const { profile } = await call("Profiler.stop");
      await call("Profiler.start");
      return JSON.stringify(profile);
    },
  };
}
