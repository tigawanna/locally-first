import type { OutboundEvent, PullResponse, PushResponse, SyncTransport } from "./core/types";
import { generateEventId } from "./utils/uuid";

export type SyncWorkerResponse =
  | { id: string; ok: true; result: PushResponse | PullResponse }
  | { id: string; ok: false; error: string };

/** Minimal Dedicated Worker surface; lets apps retain ownership of the worker. */
export type SyncWorkerLike = {
  addEventListener: (
    type: "message",
    listener: (event: MessageEvent<SyncWorkerResponse>) => void,
  ) => void;
  removeEventListener: (
    type: "message",
    listener: (event: MessageEvent<SyncWorkerResponse>) => void,
  ) => void;
  postMessage: (message: unknown) => void;
  terminate?: () => void;
};

export type WorkerSyncTransportOptions = {
  worker: SyncWorkerLike;
  pushUrl: string;
  pullUrl: string;
  getHeaders?: () => Record<string, string> | Promise<Record<string, string>>;
  /** Rejects calls that do not settle in time. Omit for no timeout. */
  timeoutMs?: number;
  /** Terminate the worker on dispose. Defaults to false. */
  terminateOnDispose?: boolean;
};

export type WorkerSyncTransport = SyncTransport & {
  dispose: () => void;
};

type PendingWorkerCall = {
  resolve: (value: PushResponse | PullResponse) => void;
  reject: (reason: unknown) => void;
  timer?: ReturnType<typeof setTimeout>;
};

/**
 * Correlates push/pull requests with a user-owned Dedicated Worker. The worker
 * script still performs fetch + JSON work; this add-on owns only generic RPC
 * bookkeeping, timeouts, and disposal.
 */
export function createWorkerSyncTransport(
  options: WorkerSyncTransportOptions,
): WorkerSyncTransport {
  const pending = new Map<string, PendingWorkerCall>();
  let disposed = false;

  const onMessage = (event: MessageEvent<SyncWorkerResponse>): void => {
    const message = event.data;
    const entry = pending.get(message.id);
    if (!entry) return;
    if (message.ok) entry.resolve(message.result);
    else entry.reject(new Error(message.error));
  };

  options.worker.addEventListener("message", onMessage);

  function call<TResult extends PushResponse | PullResponse>(
    payload: Record<string, unknown>,
    signal?: AbortSignal,
  ): Promise<TResult> {
    if (disposed) return Promise.reject(new Error("Worker sync transport is disposed"));
    if (signal?.aborted) {
      return Promise.reject(signal.reason ?? new Error("Worker sync request was aborted"));
    }
    return new Promise<TResult>((resolve, reject) => {
      const id = generateEventId();
      const cleanup = (): void => {
        signal?.removeEventListener("abort", onAbort);
        pending.delete(id);
        if (entry.timer) clearTimeout(entry.timer);
      };
      const onAbort = (): void => {
        cleanup();
        reject(signal?.reason ?? new Error("Worker sync request was aborted"));
      };
      const entry: PendingWorkerCall = {
        resolve: (value) => {
          cleanup();
          resolve(value as TResult);
        },
        reject: (error) => {
          cleanup();
          reject(error);
        },
      };
      signal?.addEventListener("abort", onAbort, { once: true });
      if (options.timeoutMs !== undefined) {
        entry.timer = setTimeout(
          () => {
            entry.reject(new Error(`Worker sync request timed out after ${options.timeoutMs}ms`));
          },
          Math.max(0, options.timeoutMs),
        );
      }
      pending.set(id, entry);
      try {
        options.worker.postMessage({ id, ...payload });
      } catch (error) {
        entry.reject(error);
      }
    });
  }

  return {
    async push(events: ReadonlyArray<OutboundEvent>, context?: { signal?: AbortSignal }) {
      if (events.length === 0) return { confirmed: [] };
      const headers = (await options.getHeaders?.()) ?? {};
      return call<PushResponse>(
        {
          type: "push",
          url: options.pushUrl,
          headers,
          events,
        },
        context?.signal,
      );
    },
    async pull(since: number, context?: { signal?: AbortSignal }) {
      const headers = (await options.getHeaders?.()) ?? {};
      return call<PullResponse>(
        {
          type: "pull",
          url: options.pullUrl,
          headers,
          since,
        },
        context?.signal,
      );
    },
    dispose() {
      if (disposed) return;
      disposed = true;
      options.worker.removeEventListener("message", onMessage);
      for (const entry of pending.values()) {
        entry.reject(new Error("Worker sync transport was disposed"));
      }
      pending.clear();
      if (options.terminateOnDispose) options.worker.terminate?.();
    },
  };
}
