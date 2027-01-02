# Benchmarks

These need `apps/bench-web`. Run them from the repository root:

```bash
pnpm --filter event-sourced-sqlite bench:browser
```

```bash
pnpm --filter event-sourced-sqlite bench:node
```

Put `VITE_EXCLUSIVE=1` in front of the browser benchmark to turn on `exclusive`.

The browser benchmark runs this package and `event-sourced-collection` side by side in about
four minutes. `--variants sqlite` runs this one alone in 20 seconds.
