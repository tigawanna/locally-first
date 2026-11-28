# Web Worker sync transport

Offload `push` / `pull` network + JSON work to a Dedicated Worker so large sync
batches do not hitch the UI thread.

SQLite/OPFS I/O is already handled by
`@tanstack/browser-db-sqlite-persistence`'s OPFS worker. This example moves only the
HTTP transport; outbox confirmation and inbox replay stay on the reactive
main-thread DB.

## Files

| File                     | Role                                                        |
| ------------------------ | ----------------------------------------------------------- |
| `sync.worker.ts`         | Worker entry — `fetch` + JSON                               |
| `collections.snippet.ts` | `defineCollections`, `modules`, worker transport, auto-sync |

`createWorkerSyncTransport` is provided by the package. Import it from
`event-sourced-collection/worker`; do not copy a second implementation into your
app.

```typescript
import { createWorkerSyncTransport } from "event-sourced-collection/worker";

const sync = createWorkerSyncTransport({
  worker: syncWorker,
  pushUrl: "/api/sync/events",
  pullUrl: "/api/sync/events",
  timeoutMs: 30_000,
  terminateOnDispose: true,
  getHeaders: () => ({ Authorization: `Bearer ${getAccessToken()}` }),
});
```

The helper correlates requests, supports optional timeouts, and exposes `dispose()`.
The app retains ownership of the worker unless `terminateOnDispose` is enabled.

Keep calling `db.sync({ signal })`, `db.manualSync({ signal })`, or
`db.startAutoSync()` on the main thread. The engine passes `{ signal }` as transport
context, but this example's worker protocol does not forward it into the worker's
`fetch`; add a cancellation message if aborting the underlying request is required.
