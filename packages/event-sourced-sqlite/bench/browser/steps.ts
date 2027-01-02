import type {
  BenchmarkStep,
  LoadingMode,
  StepMeasurements,
} from "../../../../apps/bench-web/src/benchmark-step.ts";

/** `collection`: the current package. `sqlite`: this one. */
export type Variant = "collection" | "sqlite";

/** Live queries over the whole library, each from an empty heap of its own. */
export type QueriesStep = {
  kind: "queries";
  database: string;
  rows: number;
  loading?: LoadingMode;
  repeats: number;
};

export type VariantStep = { variant: Variant; label: string; step: BenchmarkStep | QueriesStep };

export type VariantReport = VariantStep & {
  measurements?: StepMeasurements;
  error?: string;
};
