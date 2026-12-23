/**
 * This oracle owns what a crash may cost: at most the edit that was being
 * written. It is checked by reopening the database file as it was after every
 * commit of an edit or a sync, and then syncing.
 *
 * ```ts
 * notes.insert([a, b]); // killed at any commit → reopened, both rows are there or neither is
 * await db.sync()       // → the server's log folds to the rows the device shows
 * notes.update("a", rename); await db.sync() // → the server has the new name
 * ```
 *
 * An edit is several commits: the outbox event, the watermark, then the row.
 * What must happen when the app dies between the first and the last?
 *
 * The event is on disk and the row is not. Recovery may drop the event or
 * finish the edit, but the server and the device must end up the same. And an event whose row looks different is not always unfinished. Write two
 * rows together, remove the first and write it again: the first event no longer
 * matches its row, because later edits replaced it. Dropping its transaction
 * would drop the other row's event too, and that row would never sync.
 *
 * Law "a crash costs at most the running edit". For every commit during an edit
 * or a sync, the reopened device shows the rows from before or after that step.
 * After a sync it still does, never going back from after to before, the
 * server's log folds to the same rows, and the queue is empty. README: "startup
 * recovery uses the hidden outboxjournal and materialized row state to finish or
 * roll back the prepared transaction". When it breaks, a row stays on one device forever, or
 * the server holds an edit nobody made.
 *
 * The model replays the edits onto a plain object, once with and once without
 * the last step. The driver runs all steps but the last, then copies the
 * database and the server log after each commit of the last step. It opens each
 * copy with a server that holds that log. A commit is noticed through SQLite's
 * own change counter, so it does not depend on how the library writes.
 *
 * Limits: a crash inside a commit is SQLite's to recover, and is not simulated.
 * One device is used, since another device does not take part in a crash.
 */
import { differs, oracleProperty, pass, violation, type Observation } from "@tanstack/oracles";

import { crashDuringLastStep, nextEditStep, type Reopened } from "./crash-histories";
import { dieInUpdate, dieInSync, riskyCrashes } from "./risky-histories";
import { anySyncHistory, lastRowsOf, situationsIn, type SyncHistory } from "./sync-histories";

oracleProperty({
  id: "crash-costs-at-most-the-running-edit",
  owns: ["src/internal/outbox-recovery.ts"],
  law: {
    statement:
      "For every commit during an edit or a sync, the reopened device shows the rows from before or after that step. After a sync it still does, never going back from after to before, the server's log folds to the same rows, and the queue is empty. The next edit reaches the server.",
    authority:
      'README: "If the process stops between the outbox write and the domain write, startup recovery uses the hidden outboxjournal and materialized row state to finish or roll back the prepared transaction".',
    limits: "One device. A crash inside a commit is left to SQLite.",
  },
  histories: {
    arbitrary: anySyncHistory,
    states: [
      "killed during an edit",
      "killed during a sync",
      "one of two rows removed and written again",
      "killed while compacting",
      "compact after removing a pruned row",
    ],
    measured: [
      "edit after edit during push",
      "edit after lost answer",
      "edit after refused push",
      "edit after pruning and a refused push",
      "edit after a cut-off push",
      "compact after a cut-off push",
      "edit after compact",
      "reopened after an edit",
    ],
    runs: 15,
    fixedSeeds: [1],
    bases: 1,
    drawnBases: 1,
    constructed: riskyCrashes,
  },
  resolve: (history): SyncHistory => ({
    ...history,
    steps: history.steps.map((item) => ({ ...item, device: 0 })),
  }),
  reached: ({ steps }) => {
    const last = steps.at(-1)!;
    const situations = situationsIn(steps);
    const edits = last.action.startsWith("write") || last.action === "clearColor";
    if (edits) situations.push("killed during an edit");
    if (last.action === "sync" && steps.length > 1) situations.push("killed during a sync");
    if (last.action === "compact" && steps.length > 1) situations.push("killed while compacting");
    return situations;
  },
  model: ({ steps }) => ({
    before: lastRowsOf(steps.slice(0, -1), 0),
    after: lastRowsOf(steps, 0),
  }),
  driver: (history, observe) => crashDuringLastStep(history, observe),
  check: (_history, trace: ReadonlyArray<Observation>, { before, after }) => {
    const law = "a crash costs at most the running edit";
    const errors = trace.filter((item) => item.checkpoint === "error").map((item) => item.value);
    const failed = differs("no error", law, errors, []);
    if (failed) return failed;
    for (const { value } of trace.filter((item) => item.checkpoint === "reopened")) {
      const { commit, opened, synced, queued, server, nextEdit } = value as Reopened;
      const checkpoint = `killed after commit ${commit + 1}`;
      const isBefore = differs(checkpoint, law, opened, before) === undefined;
      const isAfter = differs(checkpoint, law, opened, after) === undefined;
      if (!isBefore && !isAfter) {
        return violation(checkpoint, "neither the rows before nor after the step", law, {
          actual: opened,
          expected: after,
        });
      }
      const difference = differs(
        checkpoint,
        law,
        { server, queued },
        { server: synced, queued: 0 },
      );
      if (difference) return difference;
      const finished = differs(checkpoint, law, synced, after);
      const rolledBack = isBefore && differs(checkpoint, law, synced, before) === undefined;
      if (finished && !rolledBack) return finished;
      const edited = differs(checkpoint, law, nextEdit, {
        shown: nextEdit.server,
        server: nextEdit.server,
        lastTitle: `step ${nextEditStep}`,
        unsent: 0,
      });
      if (edited) return edited;
    }
    return pass;
  },
  calibrations: [
    {
      name: "the server misses a row after the crash",
      law: "a crash costs at most the running edit",
      history: { constructed: dieInSync.name },
      corrupt: (trace) =>
        trace.map((item) =>
          item.checkpoint === "reopened"
            ? { ...item, value: { ...(item.value as Reopened), server: {} } }
            : item,
        ),
    },
    {
      name: "the reopened device shows nothing",
      law: "a crash costs at most the running edit",
      history: { constructed: dieInUpdate.name },
      corrupt: (trace) =>
        trace.map((item) =>
          item.checkpoint === "reopened"
            ? { ...item, value: { ...(item.value as Reopened), opened: { x: {} } } }
            : item,
        ),
    },
  ],
});
