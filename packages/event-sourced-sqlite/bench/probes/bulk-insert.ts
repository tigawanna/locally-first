import Database from "better-sqlite3";
import { makeLibraryItems } from "../../../../apps/bench-web/src/library-item";

const rows = makeLibraryItems(0, 10_000).map((item) => ({
  key: item.id,
  data: JSON.stringify(item),
}));
const chunk = 500;
const db = new Database(":memory:");
console.log(db.prepare("select sqlite_version() v").get());

function time(label: string, insertChunk: (part: typeof rows) => void) {
  const durations: number[] = [];
  for (let run = 0; run < 5; run++) {
    db.exec(
      "DROP TABLE IF EXISTS r; CREATE TABLE r(key PRIMARY KEY, data TEXT, version TEXT, global_seq INTEGER)",
    );
    const start = performance.now();
    db.exec("BEGIN");
    for (let i = 0; i < rows.length; i += chunk) insertChunk(rows.slice(i, i + chunk));
    db.exec("COMMIT");
    durations.push(performance.now() - start);
  }
  console.log(label, durations.sort((a, b) => a - b)[2]!.toFixed(1), "ms");
}
const single =
  "INSERT INTO r(key,data,version,global_seq) VALUES (?,?,?,?) ON CONFLICT(key) DO UPDATE SET data=excluded.data";
time("one by one", (part) => {
  const s = db.prepare(single);
  for (const r of part) s.run(r.key, r.data, "v", null);
});
time("json array of strings", (part) =>
  db
    .prepare(
      "INSERT INTO r(key,data,version,global_seq) SELECT json_extract(value,'$[0]'),json_extract(value,'$[1]'),json_extract(value,'$[2]'),json_extract(value,'$[3]') FROM json_each(?) WHERE true ON CONFLICT(key) DO UPDATE SET data=excluded.data",
    )
    .run(JSON.stringify(part.map((r) => [r.key, r.data, "v", null]))),
);
time("json nested objects", (part) =>
  db
    .prepare(
      "INSERT INTO r(key,data,version,global_seq) SELECT value->>'$[0]',value->'$[1]',value->>'$[2]',value->>'$[3]' FROM json_each(?) WHERE true ON CONFLICT(key) DO UPDATE SET data=excluded.data",
    )
    .run(`[${part.map((r) => `["${r.key}",${r.data},"v",null]`).join(",")}]`),
);
time("multi-row VALUES", (part) =>
  db
    .prepare(
      `INSERT INTO r(key,data,version,global_seq) VALUES ${part.map(() => "(?,?,?,?)").join(",")} ON CONFLICT(key) DO UPDATE SET data=excluded.data`,
    )
    .run(...part.flatMap((r) => [r.key, r.data, "v", null])),
);
// order by index checks
db.exec(`CREATE INDEX i ON r(json_extract(data,'$."createdAt"'), key) WHERE data IS NOT NULL`);
for (const order of ["ASC NULLS FIRST", "DESC NULLS LAST", "DESC NULLS FIRST", "ASC NULLS LAST"])
  console.log(
    order,
    db
      .prepare(
        `EXPLAIN QUERY PLAN SELECT data FROM r WHERE data IS NOT NULL ORDER BY json_extract(data,'$."createdAt"') ${order}, key LIMIT 50`,
      )
      .all()
      .map((r: any) => r.detail),
  );
const x = `json_extract(data,'$."createdAt"')`;
console.log(
  db
    .prepare(
      `EXPLAIN QUERY PLAN SELECT data FROM r WHERE data IS NOT NULL ORDER BY ${x} DESC NULLS FIRST LIMIT 50`,
    )
    .all()
    .map((r: any) => r.detail),
);
for (const sql of [
  "SELECT key,data FROM r",
  "SELECT '['||group_concat(data,',')||']' AS j FROM r",
]) {
  const start = performance.now();
  const out = db.prepare(sql).all() as any[];
  const n = out[0].j ? JSON.parse(out[0].j).length : out.map((r) => JSON.parse(r.data)).length;
  console.log(sql, n, (performance.now() - start).toFixed(1));
}
