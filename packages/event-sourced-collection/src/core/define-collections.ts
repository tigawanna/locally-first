import type { CollectionLoading } from "./types";

type CollectionDefConstraint = {
  getKey: (state: never) => string | number;
  schemaVersion?: number;
  localOnly?: boolean;
  loading?: CollectionLoading;
  indexes?: ReadonlyArray<{
    select: (row: never) => unknown;
    name?: string;
    indexType?: new (id: number, expression: never, name?: string, options?: never) => unknown;
  }>;
};

/**
 * Identity helper that preserves literal collection keys and infers each row
 * type from `getKey`, so the same definition can be reused for `AppDb` and the
 * runtime registry without declaring the map twice.
 */
export function defineCollections<const TDefs extends Record<string, CollectionDefConstraint>>(
  definitions: TDefs,
): TDefs {
  return definitions;
}
