import { useEventSourcedSync } from "@/hooks/common/use-event-sourced-sync";

/** Mount once in the app shell. */
export function EventSourcedSyncRunner() {
  useEventSourcedSync();
  return null;
}
