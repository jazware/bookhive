import type { Storage } from "unstorage";

/**
 * Jetstream v2 resume position. A v2 cursor is a `seq`, a v1 cursor was a
 * `time_us` — never write one into the other's key.
 */
export const CURSOR_KEY = "jetstream:cursor_v2";
export const LEGACY_CURSOR_KEY = "jetstream:cursor";

/** The server reads a cursor at or above this as a unix-microsecond timestamp. */
export const TIMESTAMP_CURSOR_FLOOR = 1e15;
/** Overlap when resuming from a v1 timestamp; every write is an idempotent upsert. */
export const LEGACY_OVERLAP_US = 5 * 60 * 1_000_000;

export type StoredCursor = { seq: number; time: string };

export type CursorStart =
  | { kind: "none" }
  | { kind: "seq"; seq: number; time: string }
  /** A v1 `time_us`, valid as a first live cursor because it is >= 1e15. */
  | { kind: "legacy"; cursor: number };

export async function readCursorStart(kv: Storage): Promise<CursorStart> {
  const stored = await kv.getItem<StoredCursor>(CURSOR_KEY);
  if (stored && typeof stored === "object" && typeof stored.seq === "number" && stored.seq > 0) {
    return { kind: "seq", seq: stored.seq, time: String(stored.time ?? "") };
  }
  const legacy = Number(await kv.getItem<string | number>(LEGACY_CURSOR_KEY));
  if (Number.isFinite(legacy) && legacy >= TIMESTAMP_CURSOR_FLOOR) {
    return { kind: "legacy", cursor: legacy - LEGACY_OVERLAP_US };
  }
  return { kind: "none" };
}

export type CursorWriter = {
  /** Record the newest handled event; persisted at most once per `debounceMs`. */
  note(seq: number, time: string): void;
  /** Persist now. Safe to call with nothing noted. */
  flush(): Promise<void>;
  current(): StoredCursor | null;
};

export function createCursorWriter(kv: Storage, { debounceMs = 1000 } = {}): CursorWriter {
  let latest: StoredCursor | null = null;
  let saved: number | null = null;
  let timer: ReturnType<typeof setTimeout> | null = null;
  let inFlight: Promise<void> | null = null;

  const persist = async () => {
    if (!latest || latest.seq === saved) return;
    const snapshot = { ...latest };
    // An object, not JSON.stringify: unstorage runs destr on read, so a stored
    // string comes back as an object and a later JSON.parse of it throws.
    await kv.setItem(CURSOR_KEY, snapshot);
    saved = snapshot.seq;
  };

  const run = () => {
    if (inFlight) return inFlight;
    inFlight = persist()
      .catch(() => {})
      .finally(() => {
        inFlight = null;
      });
    return inFlight;
  };

  return {
    note(seq, time) {
      if (latest && seq <= latest.seq) return;
      latest = { seq, time };
      if (timer) return;
      timer = setTimeout(() => {
        timer = null;
        void run();
      }, debounceMs);
    },
    async flush() {
      if (timer) {
        clearTimeout(timer);
        timer = null;
      }
      if (inFlight) await inFlight;
      await run();
    },
    current: () => latest,
  };
}
