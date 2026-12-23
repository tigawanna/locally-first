export {
  createEventSourcedDB,
  SyncBatchLimitError,
  RowAlreadyExistsError,
  UnsyncedChangesError,
} from "./core/create-event-sourced-db";
export { createEventSourcedDBHandle } from "./core/create-event-sourced-db-handle";
/** @deprecated Import from `event-sourced-collection/utils`. */
export { resolveModules } from "./core/create-event-sourced-db-handle";
/** @deprecated Import from `event-sourced-collection/utils`. */
export { createLazySingleton } from "./core/lazy-singleton";
export { defineCollections } from "./core/define-collections";
export { createHttpTransport, SyncPushError, SyncPullError } from "./core/sync";
/** @deprecated Import from `event-sourced-collection/presets`. */
export { SYNC_PUSH_PRESETS, resolvePushLimits } from "./core/sync-presets";
/** @deprecated Import from `event-sourced-collection/testing`. */
export { createMockSyncBackend } from "./testing/mock-sync-backend";
/** @deprecated Import from `event-sourced-collection/locks`. */
export { createWebLocksSyncLock, supportsWebLocks } from "./platforms/web-locks";
export { generateEventId } from "./utils/uuid";
export { createEventSourcedLogger } from "./utils/logger";

export type {
  EventSourcedDBHandle,
  EventSourcedDBHandleSetup,
  ModulesInput,
} from "./core/create-event-sourced-db-handle";
export type { LazySingleton, LazySingletonOptions } from "./core/lazy-singleton";
export { BackendMismatchError } from "./internal/backend-identity";
export { PullPageLimitError } from "./internal/pull";
export type {
  MockRejectFn,
  MockRejection,
  MockSyncBackend,
  MockSyncBackendOptions,
} from "./testing/mock-sync-backend";

export type {
  AutoSyncAlign,
  AutoSyncController,
  AutoSyncOptions,
  BackendMismatchPolicy,
  CollectionDef,
  CollectionLoading,
  CollectionIndexConstructor,
  CollectionIndexDef,
  CollectionMap,
  DeadLetterDirection,
  DeadLetterEntry,
  DeadLetterReason,
  EventSourcedDB,
  EventSourcedDBConfig,
  EventSourcedOptions,
  EventSourcedSharedOptions,
  EventSourcedHooks,
  InboxEntry,
  EventSourcedLogger,
  InferKey,
  InferState,
  ManualSyncResult,
  MutationType,
  OutboundEvent,
  OutboxEntry,
  OutboxSyncStatus,
  PersistedCollectionPersistence,
  PruneOptions,
  PruneResult,
  ResetLocalReplicaOptions,
  ResetLocalReplicaResult,
  PullEventsFn,
  PullResponse,
  PushConfirmation,
  PushEventsFn,
  PushFailure,
  PushResponse,
  ReservedCollections,
  RetryConfig,
  RowVersionEntry,
  ServerEvent,
  SyncHandlersConfig,
  SyncLock,
  SyncMetaEntry,
  SQLiteDriver,
  SyncPhase,
  SyncOptions,
  SyncBatchOptions,
  SyncPushLimits,
  SyncPushPreset,
  SyncResult,
  SyncStatus,
  SyncTransport,
  SyncTrigger,
  SyncUrlConfig,
  UnknownEventHandling,
  UpcastableEvent,
  UpcastEventFn,
} from "./core/types";

export type {
  CreateCollectionFn,
  InjectedCreateCollection,
  InjectedModuleFn,
  PersistedCollectionOptionsFn,
} from "./core/persisted-collection";
