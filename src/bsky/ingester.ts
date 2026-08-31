import { decode as decodeCbor } from "@atcute/cbor";
import type { NsidString } from "@atproto/lex";
import { Jetstream, websocketTransport, type EventBatch, type RawEvent } from "@bsky/jetstream";
import type { Storage } from "unstorage";
import type { Database } from "../db";
import { env } from "../env";
import {
  ingesterCursorOutdatedTotal,
  ingesterCursorSeq,
  ingesterEventDuration,
  ingesterEventsTotal,
  ingesterBackfillActive,
  ingesterBackfillQueueDepth,
  ingesterLagSeconds,
  ingesterPhase,
  ingesterReconnectsTotal,
  labelKey,
} from "../metrics";
import { searchBooks } from "../routes/lib";
import type { Buzz as BuzzRecord, HiveId, UserBook } from "../types";
import { serializeUserBook } from "../utils/bookProgress";
import { writeCatalogBookIfNeeded } from "../utils/catalogBookService";
import { Semaphore } from "../utils/semaphore";
import type { SessionClient } from "../auth/client";
import {
  createActorResolver,
  createBidirectionalResolverAtcute,
  createCachingBidirectionalResolver,
} from "./id-resolver";
import { createCursorWriter, readCursorStart, type CursorStart } from "./jetstreamCursor";
import { ids, Book, Buzz, List, ListItem } from "./lexicon";
import {
  CATALOG_BACKFILL_KEY,
  createProgressTracker,
  getNetworkBackfillProgress,
  runCatalogPass,
} from "./networkBackfill";

// Pre-compute label keys for ingester metrics to avoid JSON.stringify per event
const ingesterLabelCache = new Map<string, string>();
function getIngesterLabel(labels: Record<string, string>): string {
  const cacheKey = `${labels["collection"]}:${labels["event"] ?? labels["outcome"] ?? ""}`;
  let key = ingesterLabelCache.get(cacheKey);
  if (!key) {
    key = labelKey(labels);
    ingesterLabelCache.set(cacheKey, key);
  }
  return key;
}

export type EmitWideEvent = (event: Record<string, unknown>) => void;

const WANTED_COLLECTIONS: string[] = [
  ids.BuzzBookhiveBook,
  ids.BuzzBookhiveBuzz,
  ids.SocialPopfeedFeedList,
  ids.SocialPopfeedFeedListItem,
];
const WANTED_COLLECTION_FILTERS = WANTED_COLLECTIONS as NsidString[];

/**
 * `backfill` is the archive portion of a full replay (fresh DB, or
 * `JETSTREAM_BACKFILL=always`): no Goodreads searches, no per-DID listRecords,
 * no handle resolution — the archive already holds everything those fetch.
 * Everything else, including the gap-fill replay after a restart, is `live`.
 */
export type Phase = "backfill" | "live";

export type IngesterEvent = {
  event: "create" | "update" | "delete";
  collection: string;
  record?: unknown;
  uri: { toString(): string };
  cid: { toString(): string };
  did: string;
  seq: number;
  time: string;
};

/** Archive events carry DAG-CBOR bytes, live events wire JSON; the validators take either once decoded. */
export function rawEventToIngesterEvent(evt: RawEvent & { kind: "commit" }): IngesterEvent {
  const { commit } = evt;
  const uriStr = `at://${evt.did}/${commit.collection}/${commit.rkey}`;
  const record =
    commit.operation === "delete"
      ? undefined
      : commit.record instanceof Uint8Array
        ? decodeCbor(commit.record)
        : commit.record;
  return {
    event: commit.operation,
    collection: commit.collection,
    record,
    uri: { toString: () => uriStr },
    cid: { toString: () => (commit.operation === "delete" ? "" : commit.cid) },
    did: evt.did,
    seq: evt.seq,
    time: evt.time,
  };
}

export type Ingester = {
  start(): void;
  destroy(): Promise<void>;
};

export type BackfillMode = "auto" | "never" | "always";

export type IngesterOptions = {
  /** Rotated on each restart. */
  jetstreamUrls?: string[];
  apiKey?: string;
  backfill?: BackfillMode;
  catalogFromNetwork?: boolean;
  /** Phase transitions and backfill completion, for the worker's status messages. */
  onStatus?: (status: IngesterStatus) => void;
  /** Test seams. */
  jetstream?: Jetstream;
  restartBaseMs?: number;
};

export type IngesterStatus =
  | { type: "mode"; mode: "live" | "replay"; fullBackfill: boolean; afterSeq: number | undefined }
  | { type: "catalog_pass"; books: number; durationMs: number }
  | {
      type: "cutover";
      seq: number;
      events: number;
      skippedUncatalogued: number;
      durationMs: number;
    }
  | { type: "restart"; message: string; retryInMs: number };

export type RunMode =
  | { kind: "live"; cursor: number | undefined }
  | { kind: "replay"; afterSeq: number; fullBackfill: boolean };

/**
 * `auto`: replay from the stored seq so an outage longer than the live
 * lookback window is repaired from the archive; a DB holding only a v1
 * `time_us` cursor migrates it and goes live (the server reads >= 1e15 as a
 * timestamp) rather than pulling the whole archive onto a running production
 * primary; no cursor at all is a fresh DB and gets the full network.
 */
export function resolveRunMode(
  backfill: BackfillMode,
  start: CursorStart,
  { backfillIncomplete = false } = {},
): RunMode {
  if (backfill === "always") return { kind: "replay", afterSeq: 0, fullBackfill: true };
  if (backfill === "never") return { kind: "live", cursor: cursorOf(start) };
  switch (start.kind) {
    case "seq":
      return { kind: "replay", afterSeq: start.seq, fullBackfill: backfillIncomplete };
    case "legacy":
      return { kind: "live", cursor: start.cursor };
    case "none":
      return { kind: "replay", afterSeq: 0, fullBackfill: true };
  }
}

function cursorOf(start: CursorStart): number | undefined {
  return start.kind === "seq" ? start.seq : start.kind === "legacy" ? start.cursor : undefined;
}

/** 401/403 from the archive endpoints: the key is missing or rejected; live needs none. */
export function isArchiveAuthError(err: unknown): boolean {
  const status = (err as { status?: unknown })?.status;
  if (status === 401 || status === 403) return true;
  const message = err instanceof Error ? err.message : String(err);
  return /\b(401|403)\b|invalid bearer credential/i.test(message);
}

export function parseUrls(value: string): string[] {
  const urls = value
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean);
  if (urls.length === 0) throw new Error("JETSTREAM_URL is empty");
  return urls;
}

const BACKFILL_DONE_PREFIX = "backfill_done:";
const RESTART_BASE_MS = 3_000;
const RESTART_MAX_MS = 60_000;

async function backfillUserRepo(
  did: string,
  db: Database,
  kv: Storage,
  emitWideEvent: EmitWideEvent,
): Promise<void> {
  try {
    const actor = await createActorResolver().resolve(
      did as Parameters<ReturnType<typeof createActorResolver>["resolve"]>[0],
    );
    const pds = actor.pds;

    for (const collection of [
      ids.BuzzBookhiveBook,
      ids.BuzzBookhiveBuzz,
      ids.SocialPopfeedFeedList,
      ids.SocialPopfeedFeedListItem,
    ]) {
      let cursor: string | undefined;
      do {
        const url = new URL(`${pds}/xrpc/com.atproto.repo.listRecords`);
        url.searchParams.set("repo", did);
        url.searchParams.set("collection", collection);
        url.searchParams.set("limit", "100");
        if (cursor) url.searchParams.set("cursor", cursor);

        const res = await fetch(url, { signal: AbortSignal.timeout(15_000) });
        if (!res.ok) break;
        const data = (await res.json()) as {
          records: Array<{ uri: string; cid: string; value: unknown }>;
          cursor?: string;
        };

        const now = new Date();
        if (collection === ids.BuzzBookhiveBook) {
          // Batch-validate records
          const validBooks = data.records.flatMap((record) => {
            const parsed = Book.validateRecord(record.value);
            return parsed.success ? [{ record, book: parsed.value }] : [];
          });

          if (validBooks.length > 0) {
            // Batch-fetch which hiveIds exist
            const requestedHiveIds = validBooks.map((r) => r.book.hiveId as HiveId);
            const existingBooks = await db
              .selectFrom("hive_book")
              .select("id")
              .where("id", "in", requestedHiveIds)
              .execute();
            const existingHiveIds = new Set(existingBooks.map((b) => b.id));

            const rowsToInsert = validBooks
              .filter(({ book }) => existingHiveIds.has(book.hiveId as HiveId))
              .map(({ record, book }) =>
                serializeUserBook({
                  uri: record.uri,
                  cid: record.cid,
                  userDid: did,
                  hiveId: book.hiveId as HiveId,
                  createdAt: book.createdAt,
                  indexedAt: now.toISOString(),
                  title: book.title,
                  authors: book.authors,
                  startedAt: book.startedAt ?? null,
                  finishedAt: book.finishedAt ?? null,
                  status: book.status ?? null,
                  owned: book.owned ? 1 : 0,
                  review: book.review ?? null,
                  stars: book.stars ?? null,
                  bookProgress: book.bookProgress ?? null,
                  previousReads: book.previousReads ?? null,
                  record: book,
                } satisfies UserBook),
              );
            for (let i = 0; i < rowsToInsert.length; i += 100) {
              await db
                .insertInto("user_book")
                .values(rowsToInsert.slice(i, i + 100))
                .onConflict((oc) => oc.column("uri").doNothing())
                .execute();
            }
          }
        } else if (collection === ids.BuzzBookhiveBuzz) {
          // Batch-validate records
          const validBuzzes = data.records.flatMap((record) => {
            const parsed = Buzz.validateRecord(record.value);
            return parsed.success ? [{ record, buzz: parsed.value }] : [];
          });

          if (validBuzzes.length > 0) {
            // Batch-fetch hiveIds for all referenced book URIs
            const bookUris = validBuzzes.map((r) => r.buzz.book.uri);
            const bookRows = await db
              .selectFrom("user_book")
              .select(["uri", "hiveId"])
              .where("uri", "in", bookUris)
              .execute();
            const uriToHiveId = new Map(bookRows.map((r) => [r.uri, r.hiveId]));

            const buzzRows = validBuzzes
              .filter(({ buzz }) => uriToHiveId.has(buzz.book.uri))
              .map(
                ({ record, buzz }) =>
                  ({
                    uri: record.uri,
                    cid: record.cid,
                    userDid: did,
                    hiveId: uriToHiveId.get(buzz.book.uri)!,
                    createdAt: buzz.createdAt,
                    indexedAt: now.toISOString(),
                    bookCid: buzz.book.cid,
                    bookUri: buzz.book.uri,
                    comment: buzz.comment,
                    parentCid: buzz.parent.cid,
                    parentUri: buzz.parent.uri,
                  }) satisfies BuzzRecord,
              );
            for (let i = 0; i < buzzRows.length; i += 100) {
              await db
                .insertInto("buzz")
                .values(buzzRows.slice(i, i + 100))
                .onConflict((oc) => oc.column("uri").doNothing())
                .execute();
            }
          }
        } else if (collection === ids.SocialPopfeedFeedList) {
          for (const record of data.records) {
            const asList = List.validateRecord(record.value);
            if (!asList.success) continue;
            const list = asList.value;
            await db
              .insertInto("book_list")
              .values({
                uri: record.uri,
                cid: record.cid,
                userDid: did,
                name: list.name,
                description: list.description ?? null,
                ordered: list.ordered ? 1 : 0,
                tags: list.tags ? JSON.stringify(list.tags) : null,
                createdAt: list.createdAt,
                indexedAt: now.toISOString(),
              })
              .onConflict((oc) => oc.column("uri").doNothing())
              .execute();
          }
        } else if (collection === ids.SocialPopfeedFeedListItem) {
          for (const record of data.records) {
            const asItem = ListItem.validateRecord(record.value);
            if (!asItem.success) continue;
            const item = asItem.value;
            if (item.creativeWorkType !== "book") continue;

            let hiveId: HiveId | null = (item.identifiers?.hiveId as HiveId) ?? null;
            if (!hiveId && (item.identifiers?.isbn13 || item.identifiers?.isbn10)) {
              const idRow = await db
                .selectFrom("book_id_map")
                .select("hiveId")
                .where((eb) =>
                  eb.or([
                    ...(item.identifiers?.isbn13
                      ? [eb("isbn13", "=", item.identifiers.isbn13)]
                      : []),
                    ...(item.identifiers?.isbn10 ? [eb("isbn", "=", item.identifiers.isbn10)] : []),
                  ]),
                )
                .executeTakeFirst();
              if (idRow) hiveId = idRow.hiveId;
            }
            await db
              .insertInto("book_list_item")
              .values({
                uri: record.uri,
                cid: record.cid,
                userDid: did,
                listUri: item.listUri,
                hiveId,
                description: item.description ?? null,
                position: item.position ?? null,
                addedAt: item.addedAt,
                indexedAt: now.toISOString(),
                embeddedTitle: item.title ?? null,
                embeddedAuthor: item.mainCredit ?? null,
                embeddedCoverUrl: item.posterUrl ?? null,
                identifiers: item.identifiers ? JSON.stringify(item.identifiers) : null,
              })
              .onConflict((oc) => oc.column("uri").doNothing())
              .execute();
          }
        }

        cursor = data.cursor;
        if (cursor) await new Promise((r) => setTimeout(r, 100));
      } while (cursor);
    }

    await kv.set(BACKFILL_DONE_PREFIX + did, "1");
    emitWideEvent({
      msg: "ingester",
      outcome: "backfill_complete",
      did,
      timestamp: new Date().toISOString(),
      env: { node_env: env.NODE_ENV },
    });
  } catch (err) {
    emitWideEvent({
      msg: "ingester",
      outcome: "backfill_error",
      did,
      error: { message: err instanceof Error ? err.message : String(err) },
      timestamp: new Date().toISOString(),
      env: { node_env: env.NODE_ENV },
    });
  }
}
export function createIngester(
  db: Database,
  kv: Storage,
  serviceAccountAgent: SessionClient | null,
  emitWideEvent: EmitWideEvent,
  options: IngesterOptions = {},
): Ingester {
  const jetstreamUrls = options.jetstreamUrls ?? parseUrls(env.JETSTREAM_URL);
  const backfillMode = options.backfill ?? (env.JETSTREAM_BACKFILL as BackfillMode);
  const catalogFromNetwork = options.catalogFromNetwork ?? env.INGEST_CATALOG_FROM_NETWORK;
  const apiKey = options.apiKey ?? (env.JETSTREAM_API_KEY || undefined);
  const onStatus = options.onStatus ?? (() => {});
  const restartBaseMs = options.restartBaseMs ?? RESTART_BASE_MS;

  const bidirectionalResolver = createCachingBidirectionalResolver(
    kv,
    createBidirectionalResolverAtcute(),
  );
  const backfilledDids = new Set<string>();
  let abortController: AbortController | null = null;
  let destroyed = false;
  let restartAttempt = 0;
  let hostIndex = 0;
  let skippedUncatalogued = 0;
  let archiveAuthFailures = 0;
  let archiveUnavailable = false;
  let firstRun = true;
  const cursor = createCursorWriter(kv);
  const progress = createProgressTracker(kv);

  // Concurrency limiter for backfill operations
  const BACKFILL_CONCURRENCY = 3;
  const backfillSemaphore = new Semaphore(BACKFILL_CONCURRENCY, {
    label: "ingester_backfill",
    onChange: ({ active, pending }) => {
      ingesterBackfillActive.set(active);
      ingesterBackfillQueueDepth.set(pending);
    },
  });

  function enqueueBackfill(did: string) {
    if (destroyed) return;
    backfillSemaphore.run(() => backfillUserRepo(did, db, kv, emitWideEvent)).catch(() => {});
  }

  // Log errors from fire-and-forget background operations
  function tracked(name: string, did: string, fn: () => Promise<unknown>): void {
    if (destroyed) return;
    fn().catch((err) => {
      emitWideEvent({
        msg: "ingester_bg",
        op: name,
        did,
        outcome: "error",
        error: { message: err instanceof Error ? err.message : String(err) },
        timestamp: new Date().toISOString(),
      });
    });
  }

  const handleEvent = async (
    evt: IngesterEvent,
    trx: Database,
    phase: Phase,
    after: Array<() => void>,
  ) => {
    const start = Date.now();
    const wideEvent: Record<string, unknown> = {
      msg: "ingester",
      collection: evt.collection,
      event: evt.event,
      did: evt.did,
      uri: evt.uri.toString(),
      seq: evt.seq,
      phase,
      timestamp: new Date().toISOString(),
      env: { node_env: env.NODE_ENV },
    };

    try {
      if (evt.event === "create" || evt.event === "update") {
        const now = new Date();
        const record = evt.record;

        if (evt.collection === ids.BuzzBookhiveBook) {
          const asBook = Book.validateRecord(record);
          if (!asBook.success) {
            wideEvent["outcome"] = "skipped";
            wideEvent["reason"] = "invalid_record";
            return;
          }
          const book = asBook.value;
          if (phase === "live") void bidirectionalResolver.resolveDidToHandle(evt.did);

          const hiveId = (
            await trx
              .selectFrom("hive_book")
              .select("id")
              .where("id", "=", (record as Record<string, unknown>)["hiveId"] as HiveId)
              .executeTakeFirst()
          )?.id;
          if (!hiveId) {
            if (phase === "backfill") {
              // The catalog pass already ran; a miss here is a book the
              // catalog does not have, not a reason to scrape Goodreads.
              skippedUncatalogued++;
              wideEvent["outcome"] = "skipped";
              wideEvent["reason"] = "uncatalogued";
              return;
            }
            after.push(() =>
              tracked("searchBooks", evt.did, () =>
                searchBooks({
                  query: book.title,
                  ctx: { db, kv, addWideEventContext: () => {} },
                }),
              ),
            );
            wideEvent["outcome"] = "error";
            wideEvent["error"] = {
              message: "hiveId not found, triggered search",
              record_uri: evt.uri.toString(),
            };
            return;
          }
          const isNewDid = !backfilledDids.has(evt.did);
          await trx
            .insertInto("user_book")
            .values(
              serializeUserBook({
                uri: evt.uri.toString(),
                cid: evt.cid.toString(),
                userDid: evt.did,
                hiveId: book.hiveId as HiveId,
                createdAt: book.createdAt,
                indexedAt: now.toISOString(),
                title: book.title,
                authors: book.authors,
                startedAt: book.startedAt ?? null,
                finishedAt: book.finishedAt ?? null,
                status: book.status ?? null,
                owned: book.owned ? 1 : 0,
                review: book.review ?? null,
                stars: book.stars ?? null,
                bookProgress: book.bookProgress ?? null,
                previousReads: book.previousReads ?? null,
                record: book,
              } satisfies UserBook),
            )
            .onConflict((oc) =>
              oc.column("uri").doUpdateSet((c) => ({
                indexedAt: c.ref("excluded.indexedAt"),
                cid: c.ref("excluded.cid"),
                hiveId: c.ref("excluded.hiveId"),
                status: c.ref("excluded.status"),
                owned: c.ref("excluded.owned"),
                review: c.ref("excluded.review"),
                stars: c.ref("excluded.stars"),
                startedAt: c.ref("excluded.startedAt"),
                finishedAt: c.ref("excluded.finishedAt"),
                title: c.ref("excluded.title"),
                authors: c.ref("excluded.authors"),
                userDid: c.ref("excluded.userDid"),
                createdAt: c.ref("excluded.createdAt"),
                bookProgress: c.ref("excluded.bookProgress"),
                previousReads: c.ref("excluded.previousReads"),
                record: c.ref("excluded.record"),
              })),
            )
            .execute();

          if (phase === "live" && serviceAccountAgent) {
            after.push(() =>
              tracked("writeCatalogBook", evt.did, () =>
                writeCatalogBookIfNeeded({ db, serviceAccountAgent }, hiveId),
              ),
            );
          }

          if (isNewDid) {
            backfilledDids.add(evt.did);
            if (phase === "backfill") {
              // The archive replay is this DID's backfill.
              void kv.set(BACKFILL_DONE_PREFIX + evt.did, "1");
            } else {
              after.push(() => {
                void kv.get(BACKFILL_DONE_PREFIX + evt.did).then((done) => {
                  if (!done) enqueueBackfill(evt.did);
                });
              });
            }
          }

          wideEvent["outcome"] = "success";
          return;
        }
        if (evt.collection === ids.BuzzBookhiveBuzz) {
          const asBuzz = Buzz.validateRecord(record);
          if (!asBuzz.success) {
            wideEvent["outcome"] = "skipped";
            wideEvent["reason"] = "invalid_record";
            return;
          }
          const buzz = asBuzz.value;
          if (phase === "live") void bidirectionalResolver.resolveDidToHandle(evt.did);

          const hiveId = (
            await trx
              .selectFrom("user_book")
              .select("hiveId")
              .where("uri", "=", buzz.book.uri)
              .executeTakeFirst()
          )?.hiveId;

          if (!hiveId) {
            wideEvent["outcome"] = "error";
            wideEvent["error"] = {
              message: "hiveId not found for book",
              book_uri: buzz.book.uri,
            };
            return;
          }

          await trx
            .insertInto("buzz")
            .values({
              uri: evt.uri.toString(),
              cid: evt.cid.toString(),
              userDid: evt.did,
              hiveId,
              createdAt: buzz.createdAt,
              indexedAt: now.toISOString(),
              bookCid: buzz.book.cid,
              bookUri: buzz.book.uri,
              comment: buzz.comment,
              parentCid: buzz.parent.cid,
              parentUri: buzz.parent.uri,
            } satisfies BuzzRecord)
            .onConflict((oc) =>
              oc.column("uri").doUpdateSet((c) => ({
                uri: c.ref("excluded.uri"),
                cid: c.ref("excluded.cid"),
                userDid: c.ref("excluded.userDid"),
                hiveId: c.ref("excluded.hiveId"),
                indexedAt: c.ref("excluded.indexedAt"),
                bookCid: c.ref("excluded.bookCid"),
                bookUri: c.ref("excluded.bookUri"),
                comment: c.ref("excluded.comment"),
                parentCid: c.ref("excluded.parentCid"),
                parentUri: c.ref("excluded.parentUri"),
              })),
            )
            .execute();
          wideEvent["outcome"] = "success";
          return;
        }
        if (evt.collection === ids.SocialPopfeedFeedList) {
          const asList = List.validateRecord(record);
          if (!asList.success) {
            wideEvent["outcome"] = "skipped";
            wideEvent["reason"] = "invalid_record";
            return;
          }
          const list = asList.value;
          if (phase === "live") void bidirectionalResolver.resolveDidToHandle(evt.did);

          // Only store lists from users with BookHive activity
          const hasBookhiveActivity = await trx
            .selectFrom("user_book")
            .select(trx.fn.count<number>("uri").as("count"))
            .where("userDid", "=", evt.did)
            .executeTakeFirst();
          if (!hasBookhiveActivity?.count) {
            wideEvent["outcome"] = "skipped";
            wideEvent["reason"] = "no_bookhive_activity";
            return;
          }

          await trx
            .insertInto("book_list")
            .values({
              uri: evt.uri.toString(),
              cid: evt.cid.toString(),
              userDid: evt.did,
              name: list.name,
              description: list.description ?? null,
              ordered: list.ordered ? 1 : 0,
              tags: list.tags ? JSON.stringify(list.tags) : null,
              createdAt: list.createdAt,
              indexedAt: now.toISOString(),
            })
            .onConflict((oc) =>
              oc.column("uri").doUpdateSet((c) => ({
                cid: c.ref("excluded.cid"),
                name: c.ref("excluded.name"),
                description: c.ref("excluded.description"),
                ordered: c.ref("excluded.ordered"),
                tags: c.ref("excluded.tags"),
                indexedAt: c.ref("excluded.indexedAt"),
              })),
            )
            .execute();
          wideEvent["outcome"] = "success";
          return;
        }
        if (evt.collection === ids.SocialPopfeedFeedListItem) {
          const asItem = ListItem.validateRecord(record);
          if (!asItem.success) {
            wideEvent["outcome"] = "skipped";
            wideEvent["reason"] = "invalid_record";
            return;
          }
          const item = asItem.value;

          // Only process book items
          if (item.creativeWorkType !== "book") {
            wideEvent["outcome"] = "skipped";
            wideEvent["reason"] = "non_book_item";
            return;
          }

          if (phase === "live") void bidirectionalResolver.resolveDidToHandle(evt.did);

          // Resolve hiveId: check identifiers.hiveId first, then fall back to ISBN
          let hiveId: HiveId | null = (item.identifiers?.hiveId as HiveId) ?? null;

          if (!hiveId && (item.identifiers?.isbn13 || item.identifiers?.isbn10)) {
            const idRow = await trx
              .selectFrom("book_id_map")
              .select("hiveId")
              .where((eb) =>
                eb.or([
                  ...(item.identifiers?.isbn13 ? [eb("isbn13", "=", item.identifiers.isbn13)] : []),
                  ...(item.identifiers?.isbn10 ? [eb("isbn", "=", item.identifiers.isbn10)] : []),
                ]),
              )
              .executeTakeFirst();
            if (idRow) hiveId = idRow.hiveId;
          }

          await trx
            .insertInto("book_list_item")
            .values({
              uri: evt.uri.toString(),
              cid: evt.cid.toString(),
              userDid: evt.did,
              listUri: item.listUri,
              hiveId,
              description: item.description ?? null,
              position: item.position ?? null,
              addedAt: item.addedAt,
              indexedAt: now.toISOString(),
              embeddedTitle: item.title ?? null,
              embeddedAuthor: item.mainCredit ?? null,
              embeddedCoverUrl: item.posterUrl ?? null,
              identifiers: item.identifiers ? JSON.stringify(item.identifiers) : null,
            })
            .onConflict((oc) =>
              oc.column("uri").doUpdateSet((c) => ({
                cid: c.ref("excluded.cid"),
                listUri: c.ref("excluded.listUri"),
                hiveId: c.ref("excluded.hiveId"),
                description: c.ref("excluded.description"),
                position: c.ref("excluded.position"),
                indexedAt: c.ref("excluded.indexedAt"),
                embeddedTitle: c.ref("excluded.embeddedTitle"),
                embeddedAuthor: c.ref("excluded.embeddedAuthor"),
                embeddedCoverUrl: c.ref("excluded.embeddedCoverUrl"),
                identifiers: c.ref("excluded.identifiers"),
              })),
            )
            .execute();
          wideEvent["outcome"] = hiveId ? "success" : "success_unresolved";
          return;
        }
      }
      if (evt.event === "delete") {
        if (evt.collection === ids.BuzzBookhiveBook) {
          await trx.deleteFrom("user_book").where("uri", "=", evt.uri.toString()).execute();
          wideEvent["outcome"] = "success";
          return;
        }
        if (evt.collection === ids.BuzzBookhiveBuzz) {
          await trx.deleteFrom("buzz").where("uri", "=", evt.uri.toString()).execute();
          wideEvent["outcome"] = "success";
          return;
        }
        if (evt.collection === ids.SocialPopfeedFeedList) {
          // Delete list and all its items
          await trx
            .deleteFrom("book_list_item")
            .where("listUri", "=", evt.uri.toString())
            .execute();
          await trx.deleteFrom("book_list").where("uri", "=", evt.uri.toString()).execute();
          wideEvent["outcome"] = "success";
          return;
        }
        if (evt.collection === ids.SocialPopfeedFeedListItem) {
          await trx.deleteFrom("book_list_item").where("uri", "=", evt.uri.toString()).execute();
          wideEvent["outcome"] = "success";
          return;
        }
      }
      wideEvent["outcome"] = "skipped";
      wideEvent["reason"] = "unhandled";
    } catch (err) {
      wideEvent["outcome"] = "error";
      wideEvent["error"] = {
        message: err instanceof Error ? err.message : String(err),
        type: err instanceof Error ? err.name : "Error",
      };
    } finally {
      const durationMs = Date.now() - start;
      wideEvent["duration_ms"] = durationMs;
      const quiet =
        phase === "backfill" &&
        (wideEvent["outcome"] === "success" ||
          wideEvent["outcome"] === "success_unresolved" ||
          wideEvent["outcome"] === "skipped");
      // A full replay is ~400k events; the batch summary in handleBatch stands in.
      if (!quiet) emitWideEvent(wideEvent);
      ingesterEventDuration.observe(
        durationMs / 1000,
        getIngesterLabel({ collection: evt.collection, event: evt.event }),
      );
      const outcome = typeof wideEvent["outcome"] === "string" ? wideEvent["outcome"] : "unknown";
      ingesterEventsTotal.inc(getIngesterLabel({ collection: evt.collection, outcome }));
    }
  };

  /** One batch, one transaction; side effects run after commit so they never wait on its lock. */
  async function handleBatch(batch: EventBatch<RawEvent>, phase: Phase): Promise<number> {
    const after: Array<() => void> = [];
    const events: IngesterEvent[] = [];
    for (const evt of batch.events) {
      if (evt.kind !== "commit" || !WANTED_COLLECTIONS.includes(evt.commit.collection)) continue;
      try {
        events.push(rawEventToIngesterEvent(evt));
      } catch (err) {
        emitWideEvent({
          msg: "ingester",
          outcome: "skipped",
          reason: "undecodable_record",
          did: evt.did,
          seq: evt.seq,
          error: { message: err instanceof Error ? err.message : String(err) },
          timestamp: new Date().toISOString(),
        });
      }
    }
    if (events.length > 0) {
      const t0 = Date.now();
      await db.transaction().execute(async (trx) => {
        for (const evt of events) await handleEvent(evt, trx, phase, after);
      });
      for (const fn of after) fn();
      if (phase === "backfill") {
        emitWideEvent({
          msg: "ingester_batch",
          phase,
          events: events.length,
          seq: batch.lastCursor,
          skipped_uncatalogued: skippedUncatalogued,
          duration_ms: Date.now() - t0,
          timestamp: new Date().toISOString(),
        });
      }
    }
    const last = events.at(-1);
    if (last) {
      ingesterCursorSeq.set(last.seq);
      const lagMs = Date.now() - Date.parse(last.time);
      if (Number.isFinite(lagMs)) ingesterLagSeconds.set(Math.max(0, lagMs / 1000));
    }
    // An empty-after-filter batch still advances the resume point.
    cursor.note(batch.lastCursor, last?.time ?? cursor.current()?.time ?? new Date().toISOString());
    return events.length;
  }

  function makeJetstream(): Jetstream {
    if (options.jetstream) return options.jetstream;
    const service = jetstreamUrls[hostIndex % jetstreamUrls.length]!;
    hostIndex++;
    // Archive bytes are what an API key is metered on.
    const fetchImpl = (async (input: RequestInfo | URL, init?: RequestInit) => {
      const res = await fetch(input, init);
      const len = Number(res.headers.get("content-length") ?? 0);
      if (len > 0) progress.update({ downloadedBytes: progress.get().downloadedBytes + len });
      return res;
    }) as typeof fetch;
    return new Jetstream({ service, apiKey, fetchImpl });
  }

  const setPhase = (phase: Phase) => {
    ingesterPhase.set(phase === "backfill" ? 1 : 0, labelKey({ phase: "backfill" }));
    ingesterPhase.set(phase === "live" ? 1 : 0, labelKey({ phase: "live" }));
  };

  const streamOpts = (signal: AbortSignal) => ({
    collections: WANTED_COLLECTION_FILTERS,
    kinds: ["commit" as const],
    raw: true as const,
    signal,
    onError: (err: Error) => {
      emitWideEvent({
        msg: "ingester",
        outcome: "recoverable_error",
        error: { message: err.message, type: err.name },
        timestamp: new Date().toISOString(),
      });
    },
    onInfo: (info: { name: string; message?: string }) => {
      if (info.name === "OutdatedCursor") ingesterCursorOutdatedTotal.inc();
      emitWideEvent({
        msg: "ingester",
        outcome: "info",
        level: info.name === "OutdatedCursor" ? "error" : "info",
        info,
        timestamp: new Date().toISOString(),
      });
    },
    liveTransport: websocketTransport({
      onReconnect: (err, { attempt }) => {
        ingesterReconnectsTotal.inc();
        emitWideEvent({
          msg: "ingester",
          outcome: "reconnect",
          attempt,
          error: { message: err instanceof Error ? err.message : String(err) },
          timestamp: new Date().toISOString(),
        });
      },
    }),
  });

  async function consumeLive(js: Jetstream, signal: AbortSignal, from: number | undefined) {
    setPhase("live");
    for await (const batch of js.liveRawBatches({
      ...streamOpts(signal),
      cursor: { load: async () => from, save: async () => {} },
    })) {
      await handleBatch(batch, "live");
      restartAttempt = 0;
    }
  }

  /**
   * `replayRawBatches` yields the archive and then the live tail. Archive put
   * records are CBOR bytes, live ones wire JSON, which is how the cutover is
   * detected; deletes carry no record and keep the current phase (they have
   * no side effects for the phase to gate).
   */
  async function consumeReplay(
    js: Jetstream,
    signal: AbortSignal,
    afterSeq: number,
    fullBackfill: boolean,
  ) {
    const startedAt = Date.now();
    let phase: Phase = fullBackfill ? "backfill" : "live";
    setPhase(phase);
    if (fullBackfill) {
      progress.update({
        status: "running",
        phase: "records",
        startedAt: progress.get().startedAt ?? new Date().toISOString(),
        lastBatchAt: new Date().toISOString(),
      });
    }
    // Events handled by this run; progress carries the total across restarts.
    let events = 0;
    const eventsBefore = progress.get().events;
    for await (const batch of js.replayRawBatches({ ...streamOpts(signal), afterSeq })) {
      if (phase === "backfill") {
        const firstLive = batch.events.find(
          (e) =>
            e.kind === "commit" &&
            e.commit.operation !== "delete" &&
            !(e.commit.record instanceof Uint8Array),
        );
        if (firstLive) {
          phase = "live";
          setPhase(phase);
          await cursor.flush();
          progress.update({
            status: "completed",
            phase: "live",
            completedAt: new Date().toISOString(),
            skippedUncatalogued,
          });
          await progress.flush();
          onStatus({
            type: "cutover",
            seq: firstLive.seq,
            events,
            skippedUncatalogued,
            durationMs: Date.now() - startedAt,
          });
        }
      }
      events += await handleBatch(batch, phase);
      restartAttempt = 0;
      archiveAuthFailures = 0;
      if (phase === "backfill") {
        progress.update({
          seq: batch.lastCursor,
          events: eventsBefore + events,
          skippedUncatalogued,
          lastBatchAt: new Date().toISOString(),
        });
      }
    }
  }

  async function consume(signal: AbortSignal) {
    const js = makeJetstream();
    // `always` means "start over once", not "start over after every reconnect";
    // and once every host has refused the archive, reconnects skip it.
    const setting: BackfillMode = archiveUnavailable
      ? "never"
      : firstRun
        ? backfillMode
        : backfillMode === "always"
          ? "auto"
          : backfillMode;
    if (firstRun && backfillMode === "always") {
      await kv.removeItem(CATALOG_BACKFILL_KEY);
    }
    firstRun = false;
    const start = await readCursorStart(kv);
    const stored = await getNetworkBackfillProgress(kv);
    // A restart mid-backfill must stay in the backfill phase, or the rest of
    // the archive would be handled as live and scrape Goodreads per unknown book.
    const backfillIncomplete = stored.status === "running" || stored.status === "interrupted";
    const mode = resolveRunMode(setting, start, { backfillIncomplete });
    if (mode.kind === "replay" && mode.fullBackfill && backfillIncomplete) {
      // Carry the counts across the restart; only the timestamps are fresh.
      progress.update({ ...stored, status: "running", lastBatchAt: new Date().toISOString() });
      skippedUncatalogued = stored.skippedUncatalogued;
    }

    try {
      if (mode.kind === "live") {
        onStatus({ type: "mode", mode: "live", fullBackfill: false, afterSeq: mode.cursor });
        await consumeLive(js, signal, mode.cursor);
        return;
      }
      try {
        if (mode.fullBackfill && catalogFromNetwork) {
          progress.update({
            status: "running",
            phase: "catalog",
            startedAt: stored.startedAt ?? new Date().toISOString(),
            lastBatchAt: new Date().toISOString(),
          });
          setPhase("backfill");
          const t0 = Date.now();
          const { books } = await runCatalogPass({
            db,
            kv,
            signal,
            onBatch: ({ books }) =>
              progress.update({ catalogBooks: books, lastBatchAt: new Date().toISOString() }),
          });
          if (signal.aborted) return;
          onStatus({ type: "catalog_pass", books, durationMs: Date.now() - t0 });
        }
        onStatus({
          type: "mode",
          mode: "replay",
          fullBackfill: mode.fullBackfill,
          afterSeq: mode.afterSeq,
        });
        await consumeReplay(js, signal, mode.afterSeq, mode.fullBackfill);
      } catch (err) {
        if (signal.aborted || !isArchiveAuthError(err)) throw err;
        // Bluesky is rolling out API keys for the archive host by host; the
        // live socket never needs one. Try the other hosts before giving up.
        archiveAuthFailures++;
        const hostsLeft = archiveAuthFailures < jetstreamUrls.length;
        emitWideEvent({
          msg: "ingester",
          outcome: "archive_auth_failed",
          level: "error",
          host: js.service,
          next: hostsLeft ? "next_host" : "live_only",
          error: { message: err instanceof Error ? err.message : String(err) },
          timestamp: new Date().toISOString(),
          env: { node_env: env.NODE_ENV },
        });
        if (hostsLeft) throw err;
        archiveUnavailable = true;
        if (mode.fullBackfill) {
          progress.update({
            status: "failed",
            error: "archive auth failed: set JETSTREAM_API_KEY to backfill",
          });
          await progress.flush();
        }
        await cursor.flush();
        const resume = await readCursorStart(kv);
        const from =
          resume.kind === "seq" ? resume.seq : resume.kind === "legacy" ? resume.cursor : undefined;
        onStatus({ type: "mode", mode: "live", fullBackfill: false, afterSeq: from });
        await consumeLive(js, signal, from);
      }
    } finally {
      await cursor.flush();
    }
  }

  async function run() {
    while (!destroyed) {
      const controller = new AbortController();
      abortController = controller;
      try {
        await consume(controller.signal);
        if (destroyed || controller.signal.aborted) return;
      } catch (err) {
        if (destroyed || controller.signal.aborted) return;
        emitWideEvent({
          msg: "ingester",
          outcome: "error",
          error: {
            message: err instanceof Error ? err.message : String(err),
            type: err instanceof Error ? err.name : "Error",
          },
          timestamp: new Date().toISOString(),
          env: { node_env: env.NODE_ENV },
        });
      }
      const delay = Math.round(
        Math.min(RESTART_MAX_MS, restartBaseMs * 2 ** restartAttempt) * (0.5 + Math.random()),
      );
      restartAttempt++;
      onStatus({ type: "restart", message: "stream ended", retryInMs: delay });
      await new Promise((r) => setTimeout(r, delay));
    }
  }

  return {
    start: () => {
      void run().catch(() => {});
    },
    async destroy() {
      destroyed = true;
      abortController?.abort();
      backfillSemaphore.clearPending("ingester destroyed");
      abortController = null;
      await cursor.flush();
      if (progress.get().status === "running") await progress.flush();
    },
  };
}
