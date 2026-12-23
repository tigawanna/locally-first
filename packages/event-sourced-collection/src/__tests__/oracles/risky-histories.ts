/**
 * Histories that once broke a law, or come close to it. Shared by the oracles
 * of this package and of `event-sourced-sqlite`. It registers no tests.
 */
import { step, withSteps, type SyncHistory } from "./sync-histories";

export const editDuringPush = {
  name: "edit during push, then another edit",
  enters: ["edit after edit during push"],
  build: (base: SyncHistory): SyncHistory =>
    withSteps(
      base,
      step("write"),
      step("sync", { interruption: "editDuringPush" }),
      step("write", { field: "color" }),
      step("sync"),
    ),
};
export const editAfterLostAnswer = {
  name: "edit after the answer to a push was lost",
  enters: ["edit after lost answer"],
  build: (base: SyncHistory): SyncHistory =>
    withSteps(
      base,
      step("write"),
      step("sync", { interruption: "pushAnswerLost" }),
      step("write", { field: "color" }),
      step("sync"),
      step("write"),
    ),
};
export const editAfterCutOff = {
  name: "edit after the connection died during a push",
  enters: ["edit after a cut-off push"],
  build: (base: SyncHistory): SyncHistory =>
    withSteps(
      { ...base, conflictDetection: true, compactOnWrite: true },
      step("write"),
      step("sync"),
      step("write"),
      step("sync", { interruption: "cutOffAfterPush" }),
      step("write", { field: "color" }),
    ),
};
export const compactAfterCutOff = {
  name: "removed and compacted after the connection died during a push",
  enters: ["compact after a cut-off push"],
  build: (base: SyncHistory): SyncHistory =>
    withSteps(
      base,
      step("write"),
      step("sync", { interruption: "cutOffAfterPush" }),
      step("remove"),
      step("compact"),
    ),
};
export const editAfterRefusedPush = {
  name: "edit after a refused push that still pulled",
  enters: ["edit after refused push"],
  build: (base: SyncHistory): SyncHistory =>
    withSteps(
      { ...base, pullOverlap: 2 },
      step("write"),
      step("sync"),
      step("write"),
      step("sync", { interruption: "pushRefused" }),
      step("write", { field: "color" }),
    ),
};
export const editAfterPrune = {
  name: "edit after pruning and a refused push that still pulled",
  enters: ["edit after pruning and a refused push"],
  build: (base: SyncHistory): SyncHistory =>
    withSteps(
      { ...base, pullOverlap: 2, pageSize: 4 },
      step("write"),
      step("sync"),
      step("prune"),
      step("write"),
      step("write"),
      step("sync", { interruption: "pushRefused" }),
      step("write", { field: "color" }),
    ),
};
export const pruneAfterEditDuringPush = {
  name: "pruning after an edit during a push",
  enters: [],
  build: (base: SyncHistory): SyncHistory =>
    withSteps(
      { ...base, pullOverlap: 3, pageSize: 4 },
      step("write"),
      step("sync", { interruption: "editDuringPush" }),
      step("prune"),
      step("sync", { interruption: "pushRefused" }),
    ),
};
export const fieldRemovedElsewhere = {
  name: "an optional field removed on the other device, then a reopen",
  enters: [],
  build: (base: SyncHistory): SyncHistory =>
    withSteps(
      base,
      step("write"),
      step("sync"),
      step("sync", { device: 1 }),
      step("clearColor"),
      step("sync"),
      step("sync", { device: 1 }),
      step("reopen", { device: 1 }),
    ),
};
export const editAfterCompactMerged = {
  name: "edit after compact() merged two edits",
  enters: ["edit after compact"],
  build: (base: SyncHistory): SyncHistory =>
    withSteps(
      { ...base, conflictDetection: true, compactOnWrite: false },
      step("write"),
      step("sync"),
      step("write"),
      step("write"),
      step("compact"),
      step("write"),
    ),
};
export const editAfterCompactDropped = {
  name: "row written again after compact() dropped it",
  enters: ["edit after compact"],
  build: (base: SyncHistory): SyncHistory =>
    withSteps(
      { ...base, conflictDetection: true },
      step("write"),
      step("remove"),
      step("compact"),
      step("write"),
    ),
};
export const oneOfTwoRowsAgain = {
  name: "two rows written together, one removed and written again",
  enters: ["one of two rows removed and written again"],
  build: (base: SyncHistory): SyncHistory =>
    withSteps(base, step("writeBoth"), step("remove"), step("write"), step("write")),
};
export const reopened = {
  name: "reopened with a queue",
  enters: ["reopened after an edit"],
  build: (base: SyncHistory): SyncHistory =>
    withSteps(base, step("write"), step("write"), step("reopen"), step("write"), step("sync")),
};
export const compactAfterPrunedRemove = {
  name: "a sent row pruned, removed and compacted",
  enters: ["compact after removing a pruned row"],
  build: (base: SyncHistory): SyncHistory =>
    withSteps(base, step("write"), step("sync"), step("prune"), step("remove"), step("compact")),
};

export const riskySyncs = [
  editDuringPush,
  editAfterLostAnswer,
  editAfterCutOff,
  compactAfterCutOff,
  editAfterRefusedPush,
  editAfterPrune,
  pruneAfterEditDuringPush,
  fieldRemovedElsewhere,
  editAfterCompactMerged,
  editAfterCompactDropped,
  oneOfTwoRowsAgain,
  reopened,
  compactAfterPrunedRemove,
];

export const bothEdit = {
  name: "both devices edit one row, the later sync wins",
  enters: ["both devices edited"],
  build: (base: SyncHistory): SyncHistory =>
    withSteps(
      base,
      step("write"),
      step("sync"),
      step("sync", { device: 1 }),
      step("write"),
      step("write", { device: 1, field: "color" }),
      step("sync", { device: 1, interruption: "pushAnswerLost" }),
      step("sync", { interruption: "editDuringPush" }),
    ),
};
export const compactAfterPulledRemove = {
  name: "a row of the other device edited, removed and compacted",
  enters: ["compact after removing a pulled row"],
  build: (base: SyncHistory): SyncHistory =>
    withSteps(
      base,
      step("write"),
      step("sync"),
      step("sync", { device: 1 }),
      step("write", { device: 1 }),
      step("remove", { device: 1 }),
      step("compact", { device: 1 }),
    ),
};

export const riskySharedSyncs = [bothEdit, compactAfterPulledRemove];

export const editDuringRejection = {
  name: "a row edited while its last edit is rejected",
  enters: ["edit during a rejection"],
  build: (base: SyncHistory): SyncHistory =>
    withSteps(
      base,
      step("write"),
      step("sync"),
      step("write"),
      step("sync", { interruption: "editDuringRejection", field: "color" }),
      step("sync"),
    ),
};
export const rejectedBeforeQueuedEdit = {
  name: "the first of two queued edits is rejected",
  enters: ["several edits queued before a rejection"],
  build: (base: SyncHistory): SyncHistory =>
    withSteps(
      { ...base, compactOnWrite: false },
      step("write"),
      step("sync"),
      step("write"),
      step("write", { field: "color" }),
      step("sync", { interruption: "rejected" }),
    ),
};

export const riskyRejections = [editDuringRejection, rejectedBeforeQueuedEdit];

// Killed during the last step.

export const dieInUpdate = {
  name: "killed while an edit is folded into a queued insert",
  enters: ["killed during an edit"],
  build: (base: SyncHistory): SyncHistory => withSteps(base, step("write"), step("write")),
};
export const dieInSync = {
  name: "killed during a sync with a queue",
  enters: ["killed during a sync"],
  build: (base: SyncHistory): SyncHistory =>
    withSteps(base, step("writeBoth"), step("remove"), step("sync")),
};
export const dieAfterPairSplit = {
  name: "two rows written together, one removed and written again",
  enters: ["one of two rows removed and written again"],
  build: (base: SyncHistory): SyncHistory =>
    withSteps(base, step("writeBoth"), step("remove"), step("write"), step("write")),
};

export const dieInSecondFold = {
  name: "killed while a merged edit is merged again",
  enters: ["killed during an edit"],
  build: (base: SyncHistory): SyncHistory =>
    withSteps(
      { ...base, conflictDetection: true },
      step("write"),
      step("remove"),
      step("write"),
      step("write"),
      step("write"),
    ),
};
export const dieAfterLostAnswer = {
  name: "killed while a sent edit and another row are written together",
  enters: ["killed during an edit"],
  build: (base: SyncHistory): SyncHistory =>
    withSteps(
      { ...base, conflictDetection: false, compactOnWrite: true, pushBatchSize: 1 },
      step("write"),
      step("sync", { interruption: "pushAnswerLost" }),
      step("write", { row: 1 }),
      step("writeBoth"),
    ),
};
export const dieInEditOfSyncedRow = {
  name: "killed while a synced row is edited",
  enters: ["killed during an edit"],
  build: (base: SyncHistory): SyncHistory =>
    withSteps({ ...base, conflictDetection: true }, step("write"), step("sync"), step("write")),
};
export const dieWhileClearing = {
  name: "killed while an optional field is removed",
  enters: ["killed during an edit"],
  build: (base: SyncHistory): SyncHistory => withSteps(base, step("write"), step("clearColor")),
};
export const dieInCompactAfterPrune = {
  name: "killed while a pruned row's edit and removal are merged",
  enters: ["killed while compacting", "compact after removing a pruned row"],
  build: (base: SyncHistory): SyncHistory =>
    withSteps(
      base,
      step("write"),
      step("sync"),
      step("prune"),
      step("write"),
      step("remove"),
      step("compact"),
    ),
};

export const riskyCrashes = [
  dieInUpdate,
  dieInSync,
  dieAfterPairSplit,
  dieInSecondFold,
  dieAfterLostAnswer,
  dieInEditOfSyncedRow,
  dieWhileClearing,
  dieInCompactAfterPrune,
];
