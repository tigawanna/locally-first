/**
 * This oracle owns what sync may do to a user's rows: it never undoes an edit,
 * every edit reaches the server, and all devices end up the same. It is checked
 * on the rows a collection shows and on the log of the server.
 *
 * ```ts
 * notes.update("a", rename); await db.sync() // → "a" still has the new name
 * await db.sync()                            // → the server has the new name, nothing is parked
 * await db.sync() // on every device         // → every device shows what the server accepted last
 * ```
 *
 * What does a row show when you rename it while a sync is sending its insert?
 *
 * ```ts
 * notes.insert({ id: "a", title: "old" });
 * const syncing = db.sync();                              // sends "old"
 * notes.update("a", (note) => void (note.title = "new"));
 * await syncing;                                          // pulls "old" back
 * ```
 *
 * It shows "new". The sync pulls the device's own insert back, the echo, and
 * replay writes pulled events into rows. Three parts keep the echo out. The
 * watermark is the highest server sequence applied to a row; replay skips events
 * at or below it. The queue is the outbox: edits the server has not confirmed.
 * Recovery runs at the start of every sync and decides which queued edits really
 * happened, by comparing them with the rows.
 *
 * Law "edits stay visible". For every row that one device edits, that device
 * shows the row as its last edit left it, after every step. README: "The
 * mutation is applied to the local collection immediately (optimistic)", and
 * "Replay ignores events at or below that watermark". When it breaks, the user
 * sees typed text disappear. The next edit is a full row built on the old one,
 * so the lost text never reaches the server either.
 *
 * Law "edits reach the server". For every such row, once syncs succeed, the
 * server's log folds to the last edit, both devices show it, the queue is empty
 * and nothing is parked in the dead letters. ARCHITECTURE: "there is no longer
 * any window where it is silently skipped". This also holds with conflict
 * detection, because a row with one author has no one to conflict with.
 *
 * Law "devices converge". For every row that both devices edit, once syncs
 * succeed, every device shows the fold of the server's log. ARCHITECTURE,
 * decision 12: "replicas converge on the accepted server order".
 *
 * Law "a rejection blocks nothing". After the server rejected edits of a row as
 * invalid, the next valid edit of that row reaches the server, and a row with one
 * author never gets a conflict. README, Row Watermarks and Conflict Detection:
 * "later writes do not use a server-rejected event ID as their base". Every history here ends with an
 * edit of each row, so the server owes that edit whatever it rejected before.
 *
 * The model for the first two laws replays the edits of one author onto a plain
 * object. Syncs, outages and restarts are not in that model at all, since none of
 * them is an edit. The model for the third folds the log of the test server, which
 * is not library code. Constructed histories put an edit inside a push, after a
 * lost answer, after a refused push, and next to a removed row of the same
 * transaction. Two more remove a row whose insert is not in the queue, because it
 * was pruned or came from the other device, and then compact. The driver uses the public collection and `sync()` only.
 *
 * Limits: collections loaded on demand are not covered, because their rows are
 * read through queries. Convergence is checked without conflict detection: a
 * refused edit stays visible on its device until the app resolves it. A queued
 * edit that another device's edit hides for a while is checked only at the end.
 */
import { differs, oracleProperty, pass, type Observation } from "@tanstack/oracles";

import type { ServerEvent } from "../../core/types";
import {
  bothEdit,
  editDuringPush,
  editDuringRejection,
  reopened,
  riskyRejections,
  riskySharedSyncs,
  riskySyncs,
} from "./risky-histories";
import {
  anyRejectingHistory,
  anySyncHistory,
  editEveryRowLast,
  foldServerLog,
  lastRowsOf,
  rejectionSituationsIn,
  rowsByAuthor,
  runSyncHistory,
  sharedSituationsIn,
  situationsIn,
  type Rows,
  type SyncHistory,
} from "./sync-histories";

type AfterStep = { stepIndex: number; rows: Rows };
type SettledDevice = { device: string; rows: Rows; queued: number; parked: string[] };

function valuesAt<T>(trace: ReadonlyArray<Observation>, checkpoint: string): T[] {
  return trace.filter((item) => item.checkpoint === checkpoint).map((item) => item.value as T);
}

const settledRows = (trace: ReadonlyArray<Observation>) =>
  foldServerLog(valuesAt<ServerEvent[]>(trace, "settled server")[0] ?? []);

const histories = {
  arbitrary: anySyncHistory,
  states: riskySyncs.flatMap(({ enters }) => enters),
  runs: 15,
  fixedSeeds: [1],
  bases: 1,
  drawnBases: 1,
  constructed: riskySyncs,
};

oracleProperty({
  id: "edits-stay-visible",
  owns: [
    "src/internal/replay.ts#isEventAlreadyApplied",
    "src/internal/replay.ts#recordRowVersions",
  ],
  law: {
    statement:
      "For every row that one device edits, that device shows the row as its last edit left it, after every step.",
    authority:
      'README, Outbox: "The mutation is applied to the local collection immediately (optimistic)"; README, Row Watermarks: "Replay ignores events at or below that watermark".',
    limits: "Not covered: collections loaded on demand, and rows that two devices edit.",
  },
  histories,
  reached: ({ steps }) => situationsIn(steps),
  model: ({ steps }) => rowsByAuthor(steps),
  driver: (history, observe) => runSyncHistory(history, "owned", observe),
  check: (_history, trace, expectedRows) => {
    const law = "edits stay visible";
    for (const { stepIndex, rows } of valuesAt<AfterStep>(trace, "after a step")) {
      const difference = differs(`after step ${stepIndex}`, law, rows, expectedRows[stepIndex]);
      if (difference) return difference;
    }
    return differs("no error", law, valuesAt(trace, "error"), []) ?? pass;
  },
  calibrations: [
    {
      name: "the echo of the first write replaces the second",
      law: "edits stay visible",
      history: { constructed: editDuringPush.name },
      corrupt: (trace) =>
        trace.map((item) => {
          const seen = item.value as AfterStep;
          if (item.checkpoint !== "after a step" || seen.stepIndex !== 1) return item;
          const first = valuesAt<AfterStep>(trace, "after a step")[0]!;
          return { ...item, value: { ...seen, rows: first.rows } };
        }),
    },
  ],
});

oracleProperty({
  id: "edits-reach-the-server",
  owns: [
    "src/internal/outbox-recovery.ts#recoverOutbox",
    "src/internal/compact-outbox.ts#foldedOutboxBody",
    "src/internal/compact-outbox.ts#foldableTail",
    "src/internal/compact-outbox.ts#collapseClosedLife",
  ],
  law: {
    statement:
      "For every row that one device edits, once syncs succeed, the server's log folds to the last edit, both devices show it, the queue is empty and nothing is parked.",
    authority:
      'ARCHITECTURE, decision 4: "there is no longer any window where it is silently skipped"; docs/usage.md, compactOnWrite: "The replacement carries the full latest row".',
    limits: "Not covered: servers that refuse an edit for another reason than a stale base.",
  },
  histories,
  reached: ({ steps }) => situationsIn(steps),
  model: ({ steps }) => ({ ...lastRowsOf(steps, 0), ...lastRowsOf(steps, 1) }),
  driver: (history, observe) => runSyncHistory(history, "owned", observe),
  check: (_history, trace, expectedRows) => {
    const law = "edits reach the server";
    const failed =
      differs("no error", law, valuesAt(trace, "error"), []) ??
      differs("server", law, settledRows(trace), expectedRows);
    if (failed) return failed;
    for (const { device, ...settled } of valuesAt<SettledDevice>(trace, "settled device")) {
      const owed = { rows: expectedRows, queued: 0, parked: [] };
      const difference = differs(device, law, settled, owed);
      if (difference) return difference;
    }
    return pass;
  },
  calibrations: [
    {
      name: "the server never gets the last event",
      law: "edits reach the server",
      history: { constructed: reopened.name },
      corrupt: (trace) =>
        trace.map((item) =>
          item.checkpoint === "settled server"
            ? { ...item, value: (item.value as unknown[]).slice(0, -1) }
            : item,
        ),
    },
    {
      name: "an edit is parked",
      law: "edits reach the server",
      history: { constructed: reopened.name },
      corrupt: (trace) =>
        trace.map((item) =>
          item.checkpoint === "settled device"
            ? { ...item, value: { ...(item.value as SettledDevice), parked: ["update: conflict"] } }
            : item,
        ),
    },
  ],
});

oracleProperty({
  id: "devices-converge",
  owns: [
    "src/internal/replay.ts#isEventAlreadyApplied",
    "src/internal/replay.ts#replayDistinctRows",
  ],
  law: {
    statement:
      "For every row that both devices edit, once syncs succeed, every device shows the fold of the server's log.",
    authority:
      'ARCHITECTURE, decision 12: "In both cases replicas converge on the accepted server order"; docs/sync.md: "The event that reaches the server last (highest global_seq) wins the whole row".',
    limits: "Conflict detection is off: an edit the server refused stays visible on its device.",
  },
  histories: {
    ...histories,
    states: riskySharedSyncs.flatMap(({ enters }) => enters),
    constructed: riskySharedSyncs,
  },
  resolve: (history): SyncHistory => ({ ...history, conflictDetection: false }),
  reached: ({ steps }) => sharedSituationsIn(steps),
  model: (_history, trace) => settledRows(trace),
  driver: (history, observe) => runSyncHistory(history, "shared", observe),
  check: (_history, trace, expectedRows) => {
    const law = "devices converge";
    const failed = differs("no error", law, valuesAt(trace, "error"), []);
    if (failed) return failed;
    for (const { device, rows } of valuesAt<SettledDevice>(trace, "settled device")) {
      const difference = differs(device, law, rows, expectedRows);
      if (difference) return difference;
    }
    return pass;
  },
  calibrations: [
    {
      name: "one device keeps an empty copy",
      law: "devices converge",
      history: { constructed: bothEdit.name },
      corrupt: (trace) =>
        trace.map((item) =>
          item.checkpoint === "settled device"
            ? { ...item, value: { ...(item.value as SettledDevice), rows: {} } }
            : item,
        ),
    },
  ],
});

oracleProperty({
  id: "a-rejection-blocks-nothing",
  owns: ["src/internal/push.ts#deadLetter"],
  law: {
    statement:
      "After the server rejected edits of a row as invalid, the next valid edit of that row reaches the server. A row with one author never gets a conflict.",
    authority:
      'README, Row Watermarks and Conflict Detection: "later writes do not use a server-rejected event ID as their base".',
    limits: "Rejections are final, not retryable. The rejected edits themselves are parked.",
  },
  histories: {
    ...histories,
    arbitrary: anyRejectingHistory,
    states: riskyRejections.flatMap(({ enters }) => enters),
    constructed: riskyRejections,
  },
  resolve: editEveryRowLast,
  reached: ({ steps }) => rejectionSituationsIn(steps),
  model: ({ steps }) => ({ ...lastRowsOf(steps, 0), ...lastRowsOf(steps, 1) }),
  driver: (history, observe) => runSyncHistory(history, "owned", observe),
  check: (_history, trace, expectedRows) => {
    const law = "a rejection blocks nothing";
    const failed =
      differs("no error", law, valuesAt(trace, "error"), []) ??
      differs("server", law, settledRows(trace), expectedRows);
    if (failed) return failed;
    for (const { device, rows, queued, parked } of valuesAt<SettledDevice>(
      trace,
      "settled device",
    )) {
      const conflicts = parked.filter((letter) => !letter.endsWith(": rejected"));
      const owed = { rows: expectedRows, queued: 0, conflicts: [] };
      const difference = differs(device, law, { rows, queued, conflicts }, owed);
      if (difference) return difference;
    }
    return pass;
  },
  calibrations: [
    {
      name: "the later edit is parked as a conflict",
      law: "a rejection blocks nothing",
      history: { constructed: editDuringRejection.name },
      corrupt: (trace) =>
        trace.map((item) =>
          item.checkpoint === "settled device"
            ? {
                ...item,
                value: { ...(item.value as SettledDevice), parked: ["update a: conflict"] },
              }
            : item,
        ),
    },
  ],
});
