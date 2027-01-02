# bench-web

Measures how fast `event-sourced-collection` is in a real browser. It uses the path an
app uses: `createBrowserEventSourcedDB`, SQLite (wa-sqlite) on OPFS, a production build,
and React rendering the newest 50 rows.

## Run it

From the repository root:

```bash
pnpm --filter bench-web bench
```

It builds the app, serves it, opens Chromium with its own profile, runs every scenario at
100, 1,000, 3,000 and 10,000 rows, and writes `results/<label>.md` and `.json`. Keep the
browser window visible: browsers slow down background tabs, which ruins the timings. Do not
run two benchmarks at the same time.

A full run takes several minutes. Choose a part of it with flags:

```bash
pnpm --filter bench-web bench --label my-change --scenarios push --sizes 10000
```

| Flag          | Default                  | Meaning                                                                  |
| ------------- | ------------------------ | ------------------------------------------------------------------------ |
| `--label`     | `latest`                 | Name of the result files                                                 |
| `--scenarios` | all                      | `open`, `import`, `add`, `single`, `push`, `pull`                        |
| `--sizes`     | `100,1000,3000,10000`    | Rows already in the database                                             |
| `--opens`     | `10`                     | Measured opens per size and history                                      |
| `--imports`   | `3`                      | Measured imports per size                                                |
| `--histories` | `unpushed,pushed,pulled` | Event history the `open` scenario starts from                            |
| `--loading`   | nothing                  | What loads on demand: `history`, `items` or `both`                       |
| `--list`      | `limit`                  | How the list asks for its rows: `limit`, or `range` (an indexed `where`) |
| `--budget`    | `60`                     | Seconds a push or pull may run before it is cut off                      |
| `--library`   | the package's `src`      | Another copy of the library source to measure                            |
| `--profile`   | off                      | Saves a CPU profile per page load to `results/`                          |

## Compare two versions

Copy the library source before a change, measure both, then print them side by side:

```bash
mkdir -p apps/bench-web/library-snapshots && cp -r packages/event-sourced-collection/src apps/bench-web/library-snapshots/before
```

```bash
pnpm --filter bench-web bench --label before --library library-snapshots/before
```

```bash
pnpm --filter bench-web bench --label after
```

```bash
node apps/bench-web/scripts/compare.ts "Before=before" "After=after"
```

## Reading the results

- Cells are median / p95 (number of samples). With few samples p95 is simply the slowest.
- `reloadToReadyMs` counts from the page reload until `ensureDb()` resolves, and
  `reloadToFirstRowsMs` until the rows are in the page. Both include loading the scripts.
- `...UiMs` is the time until the change shows on screen, `...DiskMs` until it is stored.
- Push and pull talk to an in-page mock server that answers at once, so the numbers are the
  library's own cost with no network time.
- A push or pull that hits `--budget` reports `finished: 0` and how far it got.
- Memory comes from `measureUserAgentSpecificMemory()`, which only Chromium has.

[RESULTS.md](./RESULTS.md) holds the measurements behind the changes in the package's changelog.
