import type { ActorIdentifier } from "@atcute/lexicons/syntax";
import { fromStream } from "@atcute/repo";
import type { Storage } from "unstorage";
import { BOOKHIVE_DID } from "../constants";
import type { Database } from "../db";
import { upsertHiveBooksFromCatalog } from "../utils/catalogBookService";
import { createActorResolver } from "./id-resolver";
import { CatalogBook, ids } from "./lexicon";

export const NETWORK_BACKFILL_KEY = "backfill:network_progress";
export const CATALOG_BACKFILL_KEY = "jetstream:catalog_backfill";

/** A stored `running` is reported `interrupted` once the last batch is older than this. */
const LIVENESS_GRACE_MS = 120_000;

export type NetworkBackfillProgress = {
  status: "idle" | "running" | "completed" | "failed" | "interrupted";
  /** `catalog` seeds hive_book, `records` replays user data, `live` is the tail. */
  phase: "catalog" | "records" | "live" | null;
  seq: number;
  events: number;
  catalogBooks: number;
  skippedUncatalogued: number;
  downloadedBytes: number;
  startedAt: string | null;
  completedAt: string | null;
  lastBatchAt: string | null;
  error: string | null;
};

export const IDLE_PROGRESS: NetworkBackfillProgress = {
  status: "idle",
  phase: null,
  seq: 0,
  events: 0,
  catalogBooks: 0,
  skippedUncatalogued: 0,
  downloadedBytes: 0,
  startedAt: null,
  completedAt: null,
  lastBatchAt: null,
  error: null,
};

function isProgress(v: unknown): v is NetworkBackfillProgress {
  return !!v && typeof v === "object" && typeof (v as NetworkBackfillProgress).status === "string";
}

/** Read through the KV — the job runs on the primary, the request lands anywhere. */
export async function getNetworkBackfillProgress(
  kv: Storage,
  now = Date.now(),
): Promise<NetworkBackfillProgress> {
  const stored = await kv.getItem<unknown>(NETWORK_BACKFILL_KEY).catch(() => null);
  if (!isProgress(stored)) return IDLE_PROGRESS;
  if (stored.status === "running") {
    const last = Date.parse(stored.lastBatchAt ?? stored.startedAt ?? "");
    if (!Number.isFinite(last) || now > last + LIVENESS_GRACE_MS) {
      return { ...stored, status: "interrupted" };
    }
  }
  return stored;
}

export type ProgressTracker = {
  get(): NetworkBackfillProgress;
  update(patch: Partial<NetworkBackfillProgress>): void;
  flush(): Promise<void>;
};

/** Persists at most once per `debounceMs`; always an object, never a string. */
export function createProgressTracker(kv: Storage, { debounceMs = 1000 } = {}): ProgressTracker {
  let state: NetworkBackfillProgress = { ...IDLE_PROGRESS };
  let timer: ReturnType<typeof setTimeout> | null = null;
  const persist = () => kv.setItem(NETWORK_BACKFILL_KEY, { ...state }).catch(() => {});
  return {
    get: () => state,
    update(patch) {
      state = { ...state, ...patch };
      if (timer) return;
      timer = setTimeout(() => {
        timer = null;
        void persist();
      }, debounceMs);
    },
    async flush() {
      if (timer) {
        clearTimeout(timer);
        timer = null;
      }
      await persist();
    },
  };
}

export type CatalogEntry = { collection: string; rkey: string; record: unknown };

type CatalogPassDeps = {
  db: Database;
  kv: Storage;
  signal: AbortSignal;
  /** Test seam: the repo's entries, instead of streaming `getRepo` from the service PDS. */
  source?: (signal: AbortSignal) => AsyncIterable<CatalogEntry>;
  onBatch?: (info: { books: number }) => void;
};

const CATALOG_UPSERT_CHUNK = 500;

async function* serviceRepoEntries(signal: AbortSignal): AsyncIterable<CatalogEntry> {
  const { pds } = await createActorResolver().resolve(BOOKHIVE_DID as ActorIdentifier);
  const url = new URL(`${pds}/xrpc/com.atproto.sync.getRepo`);
  url.searchParams.set("did", BOOKHIVE_DID);
  const res = await fetch(url, { signal });
  if (!res.ok || !res.body) throw new Error(`catalog getRepo failed: HTTP ${res.status}`);
  const reader = fromStream(res.body);
  try {
    for await (const entry of reader) {
      if (signal.aborted) return;
      yield entry;
    }
  } finally {
    await reader.dispose();
  }
}

/**
 * Seed `hive_book` from @bookhive.buzz's own catalogBook records, streamed out
 * of its repo as one `getRepo` CAR. Runs before the user-data replay because a
 * user's book can precede the catalog entry for it in the archive, and the
 * ingester drops `user_book` rows whose hiveId is unknown.
 *
 * Why the repo and not the archive: the service account writes a catalog
 * record every few seconds, so a DID-filtered snapshot selects nearly every
 * block of the live tail (430 MB for the first two days — the whole firehose).
 * Why a CAR and not `listRecords`: the PDS is self-hosted and served 100-record
 * pages in ~1.3 s with timeouts, ~40 min for the repo; the CAR streams all
 * 224k records in ~45 s. Not resumable, so `CATALOG_BACKFILL_KEY` is written
 * only on completion and a completed pass is skipped.
 */
export async function runCatalogPass(deps: CatalogPassDeps): Promise<{ books: number }> {
  const { db, kv, signal } = deps;
  const stored = await kv.getItem<{ done: boolean }>(CATALOG_BACKFILL_KEY);
  if (stored && typeof stored === "object" && stored.done) return { books: 0 };
  let books = 0;
  let chunk: Array<{ record: CatalogBook.Record; uri: string }> = [];
  const flush = async () => {
    if (chunk.length === 0) return;
    const items = chunk;
    chunk = [];
    await db.transaction().execute((trx) => upsertHiveBooksFromCatalog(trx, items));
    books += items.length;
    deps.onBatch?.({ books });
  };

  for await (const entry of (deps.source ?? serviceRepoEntries)(signal)) {
    if (entry.collection !== ids.BuzzBookhiveCatalogBook) continue;
    const parsed = CatalogBook.validateRecord(entry.record);
    if (!parsed.success) continue;
    chunk.push({
      record: parsed.value,
      uri: `at://${BOOKHIVE_DID}/${entry.collection}/${entry.rkey}`,
    });
    if (chunk.length >= CATALOG_UPSERT_CHUNK) await flush();
  }
  if (signal.aborted) return { books };
  await flush();
  await kv.setItem(CATALOG_BACKFILL_KEY, { done: true });
  return { books };
}
