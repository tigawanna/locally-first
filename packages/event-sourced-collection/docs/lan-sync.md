# Syncing on a local network, without a hosted server

Status: design only. Nothing here is implemented. Platform facts were checked in December 2026.

## Short answer

- **Use one fixed host.** One device, a desktop app if there is one and otherwise a phone, keeps the event log and answers the same `push` and `pull` requests a cloud server does. The client engine needs no protocol change.
- **Use plain HTTP on the local network, with request and response bodies encrypted using a key shared by QR code.** It is the only transport that works from React Native, desktop and Go without extra native networking code, and it avoids certificates no browser or phone will trust.
- **Do not build peer-to-peer sync.** It replaces the ordering rule the whole engine rests on, to solve a problem a fixed host mostly solves.
- **Never point a device at a different event log and expect a merge.** Moving to a cloud server later must move the log itself. See [Changing hosts](#changing-hosts-or-moving-to-a-cloud-server).

## Can a device be the server?

Yes. A server only has to do six things:

1. Append events and give each one an increasing `globalSeq`, visible to readers in that order.
2. Return the existing `globalSeq` when an `eventId` is pushed twice.
3. Commit events that share a `txId` together, or not at all.
4. Reject a stale `baseVersion` with `CONFLICT` when conflict detection is on.
5. Return events after a cursor, in pages.
6. Report a `backendId` that stays the same for as long as the log does.

SQLite on one device makes the first rule easier than Postgres does: there is one writer, so the [`BIGSERIAL` visibility problem](./sync.md#bigserial-can-skip-events) cannot happen.

**The host's own data.** The host app is also a client. It keeps its normal event-sourced database and syncs it with its own log through in-process functions, not HTTP:

```ts
const host = createSyncHost({ store }); // proposed, see below
const db = await createNodeEventSourcedDB({
  // ...
  sync: { pushEvents: host.push, pullEvents: host.pull },
});
```

The log and the app's collections stay separate. The client's `inbox` and `outbox` cannot double as the log: they may be pruned, they hold only what this device has seen, and confirmation needs a number assigned by someone else.

### `packages/event-sourced-go`

Today it is a client only. It has a `Transport` interface, `HTTPTransport`, and `mocksync`, an in-memory backend for tests. To act as a host it needs:

| Missing                                           | Note                                                                |
| ------------------------------------------------- | ------------------------------------------------------------------- |
| Durable event log                                 | One SQLite table with an integer primary key as `global_seq`        |
| `http.Handler` for push and pull                  | `mocksync` has no HTTP side                                         |
| Stored `backendId`                                | Created with the log, deleted with the log                          |
| Atomic `txId` groups and `baseVersion` conflicts  | `mocksync` does neither                                             |
| Authentication, body size limit, request timeouts | It will accept connections from other machines                      |
| A `Transport` that calls the log directly         | So the host app syncs with itself without going through the network |

This is a contained addition: the client engine stays as it is. Go is the best place for a desktop host, because a Go process can listen on a port, run in the background and ship inside a desktop app.

## Peer-to-peer without a host

The engine assumes one place hands out the order. Without it:

| Today                                        | Peer-to-peer                                                                                                    |
| -------------------------------------------- | --------------------------------------------------------------------------------------------------------------- |
| `globalSeq`, one number line                 | A logical clock per device, with the device id as tie-break                                                     |
| Pull cursor: one number                      | One cursor per known device                                                                                     |
| Row watermark: "applied up to 57"            | Compare `(clock, deviceId)`; late events with an older clock are normal, not an edge case                       |
| Push confirmation makes an event final       | Nothing is ever final. A device returning after a month can insert events in the past                           |
| Compaction folds events the server never saw | Safe only for events no peer has received, so each event must record who has it                                 |
| Pruning after a push is confirmed            | Needs a member list and proof that every member has the event. One lost phone stops pruning until it is removed |
| Deletes are ordered                          | Deleted rows need permanent markers, or an old device brings them back                                          |
| `baseVersion` conflict: the server decides   | Each device decides, and must reach the same decision                                                           |

That is a second sync engine, with its own test suite. [ARCHITECTURE.md](../ARCHITECTURE.md) already chose server ordering (decision 2) and no vector clocks (decision 8), and nothing in the local network case overturns those reasons.

**Electing a host automatically** looks like a middle way but is worse than either. Two devices on different networks can both be elected, and both hand out `globalSeq` 58 to different events. Preventing that needs a majority of devices online, which two or three personal devices cannot offer.

**When the fixed host is off**, every device keeps working and queues changes, as it does offline today. They catch up when the host returns. That is the main cost of a fixed host, and it is a delay, not a data problem.

## Finding, pairing and trusting the host

**Discovery**

| Method         | Works from                          | Use                                                                            |
| -------------- | ----------------------------------- | ------------------------------------------------------------------------------ |
| QR code        | Phone with a camera                 | First pairing. Carries addresses, port, host id and key in one step            |
| Typed address  | Everything                          | Fallback, and the only option for a browser                                    |
| mDNS / Bonjour | Native apps only, with a permission | Later: finding the host again after its address changes. Some routers block it |

After pairing, a client stores the host id and the last addresses that worked. When none answers, it tries mDNS if the app has it, then asks the user to scan again. A router's fixed address reservation removes the problem.

**Pairing.** The host creates a random 256-bit key and a device id for each new device and shows them in a QR code that expires after a few minutes. One key per device means one lost phone can be removed without pairing the others again.

**Encryption and authentication.** Local traffic over plain HTTP can be read by anyone on the same Wi-Fi. HTTPS does not help by itself: no public authority issues a certificate for `192.168.1.20`, browsers reject self-signed ones, and React Native's `fetch` cannot be told to accept one specific certificate without native code. So encrypt the body instead:

- Encrypt and authenticate each request and response body with the device's key (XChaCha20-Poly1305 or AES-GCM), with the device id in a header. A request that does not decrypt is rejected. This is also the login.
- Bind the method, path, a timestamp and a request id into the authenticated data, so a captured request cannot be sent to another endpoint or replayed later. Bind the request id into the response, so an old page cannot be passed off as a new one. Replaying a push is harmless anyway, because pushes are deduplicated by `eventId`.
- Use an established library, not custom cryptography. Get this part reviewed before release.

What an observer still learns: that two devices talk, when, and how much.

**Changing networks.** The host may have several addresses, so the QR code lists all of them. On a different network, requests fail and events stay queued; the engine already treats that as an outage and does not use up retry attempts. A guest Wi-Fi often blocks devices from reaching each other. The app should say so, not just "offline".

**Identity check.** Two homes can both use `192.168.1.20`. The key prevents syncing with a stranger's host, and `backendId` catches a host whose log was recreated.

## What each platform can do

| Platform        | Be a client                                                                                                                                                                                                       | Be the host                                                                                              |
| --------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------- |
| Desktop app     | Yes. macOS 15 and later asks for local network permission ([Apple TN3179][apple])                                                                                                                                 | **Yes, best choice.** The operating system firewall may ask on first use                                 |
| Android app     | Yes. Apps targeting Android 17 need the `ACCESS_LOCAL_NETWORK` runtime permission for TCP in both directions and for mDNS ([Android][android]). Plain HTTP must be allowed in the app's network configuration     | Possible while the app is open. Staying reachable needs a foreground service with a visible notification |
| iOS app         | Yes. Outgoing connections and Bonjour need permission and `NSLocalNetworkUsageDescription`; browsing also needs `NSBonjourServices` ([Apple TN3179][apple]). Plain HTTP needs an App Transport Security exception | Only while the app is on screen. `expo-http-server` documents about 25 seconds in the background         |
| Chrome web app  | Yes, with a permission prompt. The page itself must be HTTPS; it may then call `http://` on a private address ([Chrome][chrome], [guidance][chrome-guide])                                                        | No. A page cannot listen on a port                                                                       |
| Safari web app  | **Do not rely on it.** WebKit is adding the same check, but a July 2026 report says "prompt" is treated as denied for now ([WebKit 319907][webkit])                                                               | No                                                                                                       |
| Firefox web app | Not confirmed. Test before promising it                                                                                                                                                                           | No                                                                                                       |

A tempting shortcut is to let the host serve the web app too, from `http://192.168.1.20`. That does not work with this library: storage in OPFS needs a secure page, and a plain HTTP address on the network is not one.

## Transports compared

| Transport            | React Native                                            | Browser                                                             | Desktop / Go                                                                | Verdict                                                                                                    |
| -------------------- | ------------------------------------------------------- | ------------------------------------------------------------------- | --------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------- |
| **HTTP on the LAN**  | Built in as a client                                    | Chrome with permission                                              | Built in                                                                    | **Use this.** Same handlers as the cloud                                                                   |
| WebSocket on the LAN | Built in as a client                                    | Chrome with permission                                              | Small dependency                                                            | Later, only for the "something changed" signal                                                             |
| WebRTC data channel  | Native module (`react-native-webrtc`)                   | Built in, encrypted                                                 | Library                                                                     | No. Both sides must first exchange connection details some other way, so it needs a server or two QR scans |
| iroh                 | Not an official target; Swift and Kotlin bindings exist | Through a relay server only ([docs][iroh-wasm])                     | Good. Local discovery is opt-in, and Rust only for now ([docs][iroh-local]) | Not for this. Look again if syncing **away from home** without a cloud becomes the goal                    |
| libp2p               | Demo only ([repository][libp2p-rn])                     | Browser to browser needs a relay to connect ([docs][libp2p-webrtc]) | Good                                                                        | No. Large, and most of it solves problems this design does not have                                        |

iroh's strength is reaching a device behind another router, with encryption and identity included. Its official languages are Rust, Python, Swift, Kotlin, Node.js and C ([list][iroh-lang]). I found no documentation on using it with relays switched off and no internet, so that needs a test first.

## Knowing when to pull

Pushing happens as soon as `startAutoSync()` sees a change. Another device learns about it at its next pull. Two steps, both outside the engine:

1. **Polling** with `startAutoSync({ intervalMs })`. On a local network an empty pull is cheap, so a few seconds between polls is acceptable while the app is open. This is enough for a first version.
2. **A waiting request:** `GET /wait?since=57` answers when the log passes 57, or after about 25 seconds. The client then calls the auto-sync controller's `syncNow()`. It needs only `fetch`, so it works everywhere. A WebSocket saves a little traffic but adds reconnect logic.

## What belongs where

| Piece                                                                        | Place                                                                                                 |
| ---------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------- |
| `createSyncHost({ store })` with `push`, `pull` and `handleRequest(request)` | Library, new subpath `event-sourced-collection/host`. No platform dependency                          |
| `EventLogStore` interface and a SQLite version                               | Library. `packages/event-sourced-drizzle/src/testing/sqlite-event-log-backend.ts` is a starting point |
| A shared test suite for hosts                                                | Library `/testing`. The Node host, the Go host and any cloud server must all pass it                  |
| Go event log and `http.Handler`                                              | `packages/event-sourced-go`, new package                                                              |
| Encrypted transport (`createPairedTransport({ urls, deviceId, key })`)       | Separate small package, so apps that sync with a cloud do not carry a cryptography dependency         |
| "Pull now" signal                                                            | Transport package, calling the existing `syncNow()`                                                   |
| Listening on a port, QR screens, permissions, mDNS, foreground service       | The app                                                                                               |

```ts
// Proposed. Any runtime that can turn a socket into a Request can host.
type SyncHost = {
  push(events: ReadonlyArray<OutboundEvent>): Promise<PushResponse>;
  pull(since: number): Promise<PullResponse>;
  handleRequest(request: Request): Promise<Response>;
};

interface EventLogStore {
  backendId(): Promise<string>;
  /** Appends one transaction. Returns existing numbers for events it already has. */
  append(group: ReadonlyArray<OutboundEvent>): Promise<PushResponse>;
  readAfter(globalSeq: number, limit: number): Promise<ServerEvent[]>;
}
```

## Changing hosts, or moving to a cloud server

This is where data can be lost, so it needs a rule before anything ships.

**What a device does** when it reaches a log with a different `backendId`: it stops with `BackendMismatchError`. Nothing is sent, applied or deleted, and queued changes wait for the host the device belongs to. This is the library default (`backendMismatch: "fail"`), and it is checked before a push, not after.

The other policy, `"resetCursor"`, rebuilds from the new log: rows written by **other** devices disappear from this one, and so do its own rows whose events were already pruned. That suits a server restored from a backup, not an empty new host.

**The one thing no client can detect** is two hosts with the same `backendId` that both accept pushes. Each would give number 58 to a different event. So "export log" must hand the log over: the old host stops accepting pushes as part of the export.

| Situation                                 | Safe way                                                                                                                                                               |
| ----------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Move from a LAN host to a cloud server    | **Copy the log**, with the same `backendId` and the same `globalSeq` values, then retire the host. Clients notice nothing and keep their cursors                       |
| New desktop computer                      | Same: move the log file. Never run the old copy again                                                                                                                  |
| Host's disk is lost                       | Restore a backup under a **new** `backendId`. Each device then uploads its retained events. Events pruned everywhere are gone, so hosts need backups                   |
| LAN host now, remote server as well       | The host forwards: it copies its log to the remote server, which serves it read-only as a backup. Devices push only to the host. To switch over, retire the host first |
| Cloud server normally, LAN when offline   | Not in the first version. Only one log may assign `globalSeq`. A LAN device could pass on events it already pulled from the cloud, but it cannot confirm new ones      |
| Same device syncs with two unrelated logs | Use two databases                                                                                                                                                      |

**Rule for LAN apps:** keep the default `backendMismatch: "fail"`, return `backendId` on every pull and push response, and show the user a choice when the error appears: reconnect to the old host, or move to the new one and see what that costs.

## Recommendation

Fixed host, existing protocol, HTTP on the local network, encrypted bodies, QR pairing.

**Smallest useful first version**

1. `createSyncHost` with a SQLite log, and the shared host test suite.
2. The same host in Go, passing the same suite. This is what a desktop app ships.
3. An Android host, because some users have no desktop. It uses `createSyncHost` with a foreground service while hosting. iOS can host only while the app is on screen.
4. A transport with a per-device key. Pairing by QR code or typed text.
5. Clients: React Native and desktop. Web apps in Chrome work but are not promised.
6. Polling every few seconds while the app is open.
7. "Export log" and "import log" on the host, so moving to another machine or a cloud server is possible from the first day.

**Left out on purpose:** mDNS, a web page as host, the waiting request, use away from home, peer-to-peer.

**Test before building the rest:** one phone and one desktop on real home Wi-Fi, plain HTTP, a hard-coded address, against `createMockSyncBackend()` behind a small HTTP server. It checks permissions, cleartext settings and router behaviour, which are the parts no document can settle.

## Decided

Answers from the maintainer, 23 December 2026:

1. **A desktop is not always available.** Desktop and mobile apps come first. The host is the desktop when there is one, otherwise a phone, so an Android host is part of the first version.
2. **Web is best effort.** A user who has only the web accepts its limits, and the app must state them. See [When there is only a web app](#when-there-is-only-a-web-app).
3. **Syncing away from home is not a goal**, so iroh and relays stay out.
4. **`backendMismatch` defaults to `"fail"` for everyone.** Done, together with the check before each push that makes it safe.

### When there is only a web app

A web page cannot accept network connections, so it cannot be a host the way an app can. What is left:

- **Web with a desktop or phone host:** works in Chrome, after a permission prompt.
- **Only web pages, no app at all:** the local HTTP design cannot connect them. A page could host over WebRTC, but only while its tab stays open, and each connection needs details passed between the two devices first (two QR scans, or a server). Its log would live in browser storage, which the browser or the user can clear.

So the first version should tell a web-only user that the data stays on this device, and offer an export file. Consider a WebRTC page host only if web-only users turn out to be common.

[apple]: https://developer.apple.com/documentation/technotes/tn3179-understanding-local-network-privacy
[android]: https://developer.android.com/privacy-and-security/local-network-permission
[chrome]: https://developer.chrome.com/blog/local-network-access
[chrome-guide]: https://developer.chrome.com/docs/modern-web-guidance/guides/security/local-network-access
[webkit]: https://bugs.webkit.org/show_bug.cgi?id=319907
[iroh-lang]: https://docs.iroh.computer/languages
[iroh-wasm]: https://docs.iroh.computer/languages/wasm-browser
[iroh-local]: https://docs.iroh.computer/connecting/local-address-lookup
[libp2p-webrtc]: https://docs.libp2p.io/guides/getting-started/webrtc
[libp2p-rn]: https://github.com/ipfs-shipyard/js-libp2p-react-native
