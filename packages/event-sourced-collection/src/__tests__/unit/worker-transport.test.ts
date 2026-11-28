import { describe, expect, it, vi } from "vite-plus/test";

import {
  createWorkerSyncTransport,
  type SyncWorkerLike,
  type SyncWorkerResponse,
} from "../../worker";

function fakeWorker() {
  const listeners = new Set<(event: MessageEvent<SyncWorkerResponse>) => void>();
  const postMessage = vi.fn((message: unknown) => {
    const request = message as { id: string; type: string };
    const response: SyncWorkerResponse =
      request.type === "push"
        ? { id: request.id, ok: true, result: { confirmed: [] } }
        : { id: request.id, ok: true, result: { events: [], cursor: "0", hasMore: false } };
    queueMicrotask(() => {
      for (const listener of listeners) listener(new MessageEvent("message", { data: response }));
    });
  });
  const worker: SyncWorkerLike = {
    addEventListener: (_type, listener) => listeners.add(listener),
    removeEventListener: (_type, listener) => listeners.delete(listener),
    postMessage,
  };
  return { worker, postMessage };
}

describe("worker sync transport", () => {
  it("correlates push and pull responses", async () => {
    const { worker, postMessage } = fakeWorker();
    const transport = createWorkerSyncTransport({
      worker,
      pushUrl: "/push",
      pullUrl: "/pull",
    });

    await expect(transport.push([])).resolves.toEqual({ confirmed: [] });
    await expect(transport.pull(3)).resolves.toEqual({ events: [], cursor: "0", hasMore: false });
    expect(postMessage).toHaveBeenCalledTimes(1);
    expect(postMessage.mock.calls[0]?.[0]).toMatchObject({ type: "pull", since: 3 });
    transport.dispose();
  });

  it("rejects pending calls on disposal", async () => {
    const listeners = new Set<(event: MessageEvent<SyncWorkerResponse>) => void>();
    const worker: SyncWorkerLike = {
      addEventListener: (_type, listener) => listeners.add(listener),
      removeEventListener: (_type, listener) => listeners.delete(listener),
      postMessage: () => undefined,
    };
    const transport = createWorkerSyncTransport({ worker, pushUrl: "/push", pullUrl: "/pull" });
    const pulling = transport.pull(0);
    transport.dispose();
    await expect(pulling).rejects.toThrow(/disposed/);
  });
});
