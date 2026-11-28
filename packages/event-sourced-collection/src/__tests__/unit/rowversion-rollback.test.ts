import { describe, expect, it } from "vite-plus/test";

import { recordRowVersion, restoreRowVersionIfHead } from "../../internal/replay";
import { openTodoDb } from "../helpers/node-db";

describe("row version rollback", () => {
  it("does not clobber a newer local head", async () => {
    const db = await openTodoDb({ conflictDetection: true });
    await recordRowVersion(db.collections.rowversions, "todos", "t1", "e1", 1);
    await recordRowVersion(db.collections.rowversions, "todos", "t1", "e2", null);

    await restoreRowVersionIfHead(db.collections.rowversions, "todos", "t1", "e1", "base");

    expect(db.collections.rowversions.get("todos::t1")?.version).toBe("e2");
  });
});
