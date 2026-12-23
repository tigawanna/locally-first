# Changelog

All notable changes to `event-sourced-go` are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [0.1.2] - 2026-12-23

The bugs below are in all released versions up to v0.1.1. No database migration is needed.

### Fixed

- `Compact` no longer drops a delete that the server still needs. This happened when the row came from another device, when its sent events had been removed with `PruneSyncedEvents`, and when its insert was sent but the answer never arrived. The row disappeared on this device but stayed on the server and on every other device.
- Editing a row while an earlier edit of it is being pushed no longer undoes the new edit. The older edit came back from the server and replaced the newer one, and the next edit then made that loss permanent. The same happened when the answer to a push was lost, and when the sync pulled an older change from another device.
- With `ConflictDetection`, an edit the server rejects for any reason, such as failed validation, no longer blocks the row. Before, later edits of that row were refused as a `CONFLICT`, including edits that were already queued.
- With `ConflictDetection`, a device no longer gets a `CONFLICT` for its own edits after `Compact`, or when an edit was folded into one that the server had already accepted without the device getting the answer.

### Changed

- A queued event that comes back in a pull is marked synced and not sent again. `OnEventPushed` is not called for it.
