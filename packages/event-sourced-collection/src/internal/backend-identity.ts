import type { Collection } from "@tanstack/db";

import { normalizePushResponse, type NormalizedSyncTransport } from "../core/sync";
import type { BackendMismatchPolicy, SyncMetaEntry } from "../core/types";
import type { EventSourcedLogger } from "../utils/logger";
import { withAbort } from "./abort";
import type { EmitHook } from "./hooks";
import { readBackendId, readPullCursor, writeBackendId } from "./sync-meta";

/**
 * Thrown when `backendMismatch` is `"fail"` and the server is not the one this
 * client last synced with. `received` is `null` when the server did not say
 * which one it is.
 */
export class BackendMismatchError extends Error {
  constructor(
    readonly expected: string | null,
    readonly received: string | null,
  ) {
    super(
      `Sync backend identity changed (was "${expected ?? "unknown"}", now "${received ?? "not reported"}"). ` +
        `Nothing was applied from this backend, and unsynced changes are still queued.`,
    );
    this.name = "BackendMismatchError";
  }
}

export type BackendIdentityArgs = {
  syncmeta: Collection<SyncMetaEntry, string>;
  backendMismatch: BackendMismatchPolicy;
  emit: EmitHook;
  log: EventSourcedLogger;
};

/**
 * Under `"fail"`, throws unless `received` is the backend this client belongs
 * to. The first identity a client sees is recorded. Other policies are handled
 * by the pull, so this does nothing for them.
 */
export async function requireSameBackend(
  args: BackendIdentityArgs,
  received: string | undefined,
): Promise<void> {
  const { syncmeta, backendMismatch, emit, log } = args;
  if (backendMismatch !== "fail") return;

  const expected = readBackendId(syncmeta);
  if (expected === received) return;

  if (expected === null) {
    if (received === undefined) return;
    await writeBackendId(syncmeta, received);
    log.info("sync backend identity recorded", { backendId: received });
    return;
  }

  // A backend that stops naming itself cannot be told apart from another one.
  const reported = received ?? null;
  emit("onBackendMismatch", { expected, received: reported, policy: backendMismatch });
  throw new BackendMismatchError(expected, reported);
}

export type BackendGuard = {
  /**
   * Under `"fail"`, asks the server which backend it is and throws unless it is
   * the known one. Call before sending events: a push to the wrong backend would
   * mark events synced that the right one never got.
   */
  verifyBeforePush: (signal?: AbortSignal) => Promise<void>;
  /** The transport's push, rejecting an answer that names another backend. */
  push: NonNullable<NormalizedSyncTransport["push"]> | undefined;
};

/** The one way events may leave this device. Every push goes through it. */
export function createBackendGuard(
  args: BackendIdentityArgs & { transport: NormalizedSyncTransport | null },
): BackendGuard {
  const { syncmeta, backendMismatch, transport } = args;
  // Asking again is pointless for a server that has no identity to give.
  let serverNamesItself = true;

  async function verifyBeforePush(signal?: AbortSignal): Promise<void> {
    if (backendMismatch !== "fail" || !transport?.pull) return;
    if (readBackendId(syncmeta) === null && !serverNamesItself) return;
    // The current cursor keeps the answer small. Its events are left for the
    // pull that follows the push.
    const response = await withAbort(transport.pull(readPullCursor(syncmeta), { signal }), signal);
    serverNamesItself = response.backendId !== undefined;
    await requireSameBackend(args, response.backendId);
  }

  const send = transport?.push;
  if (!send) return { verifyBeforePush, push: undefined };

  return {
    verifyBeforePush,
    push: async (events, context) => {
      const response = normalizePushResponse(await send(events, context));
      if (response.backendId !== undefined) await requireSameBackend(args, response.backendId);
      return response;
    },
  };
}
