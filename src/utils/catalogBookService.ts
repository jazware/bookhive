import { Client } from "@atcute/client";
import { PasswordSession } from "@atcute/password-session";
import type { ActorIdentifier } from "@atcute/lexicons/syntax";
import type { Logger } from "pino";
import type { Storage } from "unstorage";
import type { SessionClient } from "../auth/client";
import type { AppContext } from "../context";
import { createActorResolver } from "../bsky/id-resolver";
import { ids } from "../bsky/lexicon/ids";
import type { CatalogBook } from "../bsky/lexicon";
import type { Database } from "../db";
import { syncHiveBookGenres } from "../db";
import type { BlobRef, HiveBook, HiveId } from "../types";
import { upsertBookIdentifiersBatch } from "./bookIdentifiers";
import { loadGenresForHiveBook, loadGenresMapForHiveBooks } from "./hiveBookGenres.js";
import { normalizeBookMeta } from "./bookMeta";
import { uploadImageBlob } from "./uploadImageBlob";

export async function createServiceAccountAgent(
  handle: string,
  appPassword: string,
): Promise<SessionClient | null> {
  if (!handle || !appPassword) return null;
  try {
    const actor = await createActorResolver().resolve(handle as ActorIdentifier);
    const session = await PasswordSession.login({
      service: actor.pds,
      identifier: handle,
      password: appPassword,
    });
    const client = new Client({ handler: session });
    return {
      get did() {
        return session.did;
      },
      get: client.get.bind(client) as SessionClient["get"],
      post: client.post.bind(client) as SessionClient["post"],
    };
  } catch (err) {
    console.error("[catalogBookService] Failed to create service account agent:", err);
    return null;
  }
}

type CatalogCtx = Pick<AppContext, "db"> & {
  serviceAccountAgent: AppContext["serviceAccountAgent"] | undefined;
  /** Optional: when present, backfill progress is persisted across restarts. */
  kv?: Storage;
  logger?: Logger;
};

interface CatalogBlobs {
  thumbnailBlob?: BlobRef;
  coverBlob?: BlobRef;
}

function safeJsonParse<T>(json: string, fallback: T, context: string): T {
  try {
    return JSON.parse(json) as T;
  } catch {
    console.warn(`[catalogBookService] JSON.parse failed for ${context}:`, json);
    return fallback;
  }
}

export function buildCatalogBookValue(
  book: HiveBook,
  blobs?: CatalogBlobs,
  catalogGenres?: string[],
) {
  const meta = normalizeBookMeta(book.meta);

  return {
    $type: ids.BuzzBookhiveCatalogBook,
    id: book.id,
    title: book.title,
    authors: book.authors,
    thumbnail: book.thumbnail,
    createdAt: book.createdAt,
    updatedAt: book.updatedAt,
    ...(blobs?.thumbnailBlob ? { thumbnailBlob: blobs.thumbnailBlob } : {}),
    ...(book.description ? { description: book.description.slice(0, 5000) } : {}),
    ...(book.cover ? { cover: book.cover } : {}),
    ...(blobs?.coverBlob ? { coverBlob: blobs.coverBlob } : {}),
    ...(book.source ? { source: book.source } : {}),
    ...(book.sourceUrl ? { sourceUrl: book.sourceUrl } : {}),
    ...(book.sourceId ? { sourceId: book.sourceId } : {}),
    ...(book.rating !== null && book.rating !== undefined
      ? { rating: Math.round(book.rating) }
      : {}),
    ...(book.ratingsCount !== null && book.ratingsCount !== undefined
      ? { ratingsCount: book.ratingsCount }
      : {}),
    ...(catalogGenres && catalogGenres.length > 0 ? { genres: catalogGenres } : {}),
    ...(book.series ? { series: book.series } : {}),
    ...(book.identifiers
      ? {
          identifiers: safeJsonParse<Record<string, string>>(
            book.identifiers,
            {},
            `book ${book.id} identifiers`,
          ),
        }
      : {}),
    ...(book.language ? { language: book.language } : {}),
    ...(meta.numPages ? { numPages: meta.numPages } : {}),
    ...(meta.publicationYear ? { publicationYear: meta.publicationYear } : {}),
    ...(meta.publisher ? { publisher: meta.publisher } : {}),
    ...(meta.authorBio ? { authorBio: meta.authorBio } : {}),
    ...(meta.secondaryAuthors ? { secondaryAuthors: meta.secondaryAuthors } : {}),
    ...(meta.ratingsDistribution ? { ratingsDistribution: meta.ratingsDistribution } : {}),
  };
}

/**
 * Inverse of `buildCatalogBookValue`, for seeding `hive_book` from the network
 * (`INGEST_CATALOG_FROM_NETWORK`). `enrichedAt` is set so the drain does not
 * queue a Goodreads fetch for every row, and the catalog link columns are set
 * so `writeCatalogBookIfNeeded` sees nothing to write back.
 */
export function hiveBookFromCatalogRecord(
  record: CatalogBook.Record,
  uri: string,
): { book: HiveBook; genres: string[] } {
  const identifiers = record.identifiers ?? {};
  const meta = normalizeBookMeta(
    JSON.stringify({
      numPages: record.numPages,
      publicationYear: record.publicationYear,
      publisher: record.publisher,
      authorBio: record.authorBio,
      language: record.language,
      secondaryAuthors: record.secondaryAuthors,
      ratingsDistribution: record.ratingsDistribution,
    }),
  );
  // `deriveBookIdentifiers` reads ISBNs off meta, as enrichment writes them.
  const metaJson = JSON.stringify({
    ...meta,
    ...(identifiers.isbn10 ? { isbn: identifiers.isbn10 } : {}),
    ...(identifiers.isbn13 ? { isbn13: identifiers.isbn13 } : {}),
  });
  return {
    book: {
      id: record.id as HiveId,
      title: record.title,
      authors: record.authors,
      source: record.source ?? "Goodreads",
      sourceUrl: record.sourceUrl ?? null,
      sourceId: record.sourceId ?? null,
      cover: record.cover ?? null,
      thumbnail: record.thumbnail ?? record.cover ?? "",
      description: record.description ?? null,
      rating: record.rating ?? null,
      ratingsCount: record.ratingsCount ?? null,
      createdAt: record.createdAt,
      updatedAt: record.updatedAt,
      rawTitle: null,
      series: record.series ?? null,
      meta: metaJson === "{}" ? null : metaJson,
      enrichedAt: record.updatedAt,
      enrichAttempts: 0,
      enrichFailedAt: null,
      identifiers: record.identifiers ? JSON.stringify(record.identifiers) : null,
      language: record.language ?? meta.language ?? null,
      hiveBookAtUri: uri,
      hiveBookCatalogUpdatedAt: record.updatedAt,
    },
    genres: record.genres ?? [],
  };
}

/** Upsert catalog-derived books; a row newer than the record is left alone. */
export async function upsertHiveBooksFromCatalog(
  db: Database,
  items: Array<{ record: CatalogBook.Record; uri: string }>,
): Promise<void> {
  if (items.length === 0) return;
  const all = items.map(({ record, uri }) => hiveBookFromCatalogRecord(record, uri));
  // Genres and identifiers follow the row; a locally newer row keeps its own.
  const newerLocally = new Map<string, string>();
  for (let i = 0; i < all.length; i += 500) {
    const existing = await db
      .selectFrom("hive_book")
      .select(["id", "updatedAt"])
      .where(
        "id",
        "in",
        all.slice(i, i + 500).map((m) => m.book.id),
      )
      .execute();
    for (const row of existing) newerLocally.set(row.id, row.updatedAt);
  }
  const mapped = all.filter((m) => {
    const local = newerLocally.get(m.book.id);
    return local === undefined || local <= m.book.updatedAt;
  });
  if (mapped.length === 0) return;
  const rows = mapped.map((m) => m.book);
  for (let i = 0; i < rows.length; i += 100) {
    await db
      .insertInto("hive_book")
      .values(rows.slice(i, i + 100))
      .onConflict((oc) =>
        oc
          .column("id")
          .doUpdateSet((c) => ({
            title: c.ref("excluded.title"),
            authors: c.ref("excluded.authors"),
            source: c.ref("excluded.source"),
            sourceUrl: c.ref("excluded.sourceUrl"),
            sourceId: c.ref("excluded.sourceId"),
            cover: c.ref("excluded.cover"),
            thumbnail: c.ref("excluded.thumbnail"),
            description: c.ref("excluded.description"),
            rating: c.ref("excluded.rating"),
            ratingsCount: c.ref("excluded.ratingsCount"),
            updatedAt: c.ref("excluded.updatedAt"),
            series: c.ref("excluded.series"),
            meta: c.ref("excluded.meta"),
            enrichedAt: c.ref("excluded.enrichedAt"),
            identifiers: c.ref("excluded.identifiers"),
            language: c.ref("excluded.language"),
            hiveBookAtUri: c.ref("excluded.hiveBookAtUri"),
            hiveBookCatalogUpdatedAt: c.ref("excluded.hiveBookCatalogUpdatedAt"),
          }))
          .where((eb) => eb(eb.ref("hive_book.updatedAt"), "<=", eb.ref("excluded.updatedAt"))),
      )
      .execute();
  }
  for (const { book, genres } of mapped) {
    await syncHiveBookGenres(db, book.id, genres.length ? JSON.stringify(genres) : null);
  }
  await upsertBookIdentifiersBatch(db, rows);
}

/**
 * Upserts a single book to the @bookhive.buzz ATProto repo as a catalogBook record.
 * Skips if not yet enriched, or if already synced and updatedAt hasn't changed since.
 * Safe to call fire-and-forget.
 */
export async function writeCatalogBookIfNeeded(ctx: CatalogCtx, bookId: HiveId): Promise<void> {
  if (!ctx.serviceAccountAgent) return;

  // Fetch the full book fresh from DB to avoid races where enrichment runs
  // between when the caller triggered this and when we actually write the record.
  // Also gates on enrichedAt so we never write a partial record.
  const freshBook = await ctx.db
    .selectFrom("hive_book")
    .selectAll()
    .where("id", "=", bookId)
    .where("enrichedAt", "is not", null)
    .where((eb) =>
      eb.or([
        eb("hiveBookAtUri", "is", null),
        eb("hiveBookCatalogUpdatedAt", "is", null),
        eb(eb.ref("hiveBookCatalogUpdatedAt"), "<", eb.ref("updatedAt")),
      ]),
    )
    .executeTakeFirst();

  if (!freshBook) return;

  const agent = ctx.serviceAccountAgent;

  const [thumbnailBlob, coverBlob, catalogGenres] = await Promise.all([
    uploadImageBlob(freshBook.thumbnail, agent),
    uploadImageBlob(freshBook.cover, agent),
    loadGenresForHiveBook(ctx.db, freshBook.id),
  ]);

  const response = await agent.post("com.atproto.repo.putRecord", {
    input: {
      repo: agent.did,
      collection: ids.BuzzBookhiveCatalogBook,
      rkey: freshBook.id,
      record: buildCatalogBookValue(freshBook, { thumbnailBlob, coverBlob }, catalogGenres),
    },
  });

  if (!response.ok) return;

  const uri = (response.data as { uri: string }).uri;
  if (!uri) return;

  await ctx.db
    .updateTable("hive_book")
    .set({ hiveBookAtUri: uri, hiveBookCatalogUpdatedAt: freshBook.updatedAt })
    .where("id", "=", freshBook.id)
    .execute();
}

/**
 * Writes a batch of books to @bookhive.buzz using individual putRecord calls.
 * putRecord is idempotent (create-or-update), so this is safe to retry if the
 * process crashes between the ATProto write and the local DB update.
 *
 * Throws RateLimitError if the PDS rate limit is hit, so callers can back off.
 */
export async function writeCatalogBooksBatch(ctx: CatalogCtx, books: HiveBook[]): Promise<void> {
  if (!ctx.serviceAccountAgent || books.length === 0) return;

  const agent = ctx.serviceAccountAgent;

  // Upload blobs for all books in parallel
  const blobResults = await Promise.all(
    books.map(async (book) => {
      const [thumbnailBlob, coverBlob] = await Promise.all([
        uploadImageBlob(book.thumbnail, agent),
        uploadImageBlob(book.cover, agent),
      ]);
      return { thumbnailBlob, coverBlob };
    }),
  );
  const blobMap = new Map(books.map((book, i) => [book.id, blobResults[i]!]));
  const genresMap = await loadGenresMapForHiveBooks(
    ctx.db,
    books.map((b) => b.id),
  );

  // Use putRecord (idempotent) for each book, limited to 5 concurrent to avoid rate limits
  const CONCURRENCY = 5;
  for (let i = 0; i < books.length; i += CONCURRENCY) {
    await Promise.all(
      books.slice(i, i + CONCURRENCY).map(async (book) => {
        const response = await agent.post("com.atproto.repo.putRecord", {
          input: {
            repo: agent.did,
            collection: ids.BuzzBookhiveCatalogBook,
            rkey: book.id,
            record: buildCatalogBookValue(book, blobMap.get(book.id), genresMap.get(book.id)),
          },
        });

        if (!response.ok) {
          const errData = response.data as { error?: string; message?: string } | undefined;
          if (errData?.error === "RateLimitExceeded") {
            throw new RateLimitError();
          }
          ctx.logger?.error({
            job: "catalog_book_put_record",
            outcome: "error",
            bookId: book.id,
            error: response.data,
          });
          return;
        }

        const uri = (response.data as { uri: string }).uri;
        if (!uri || uri === book.hiveBookAtUri) return;

        await ctx.db
          .updateTable("hive_book")
          .set({ hiveBookAtUri: uri, hiveBookCatalogUpdatedAt: book.updatedAt })
          .where("id", "=", book.id)
          .execute();
      }),
    );
  }
}

class RateLimitError extends Error {
  constructor() {
    super("RateLimitExceeded");
    this.name = "RateLimitError";
  }
}

export interface BackfillProgress {
  status: "idle" | "running" | "completed" | "failed" | "interrupted";
  startedAt: string | null;
  completedAt: string | null;
  written: number;
  batches: number;
  totalPending: number | null;
  lastBatchAt: string | null;
  nextBatchExpectedAt: string | null;
  error: string | null;
}

const BACKFILL_KV_KEY = "backfill:catalog_progress";

let backfillProgress: BackfillProgress = {
  status: "idle",
  startedAt: null,
  completedAt: null,
  written: 0,
  batches: 0,
  totalPending: null,
  lastBatchAt: null,
  nextBatchExpectedAt: null,
  error: null,
};

/**
 * Mirror the in-memory progress into the KV so it survives a restart. Fire and
 * forget: this is observability for an admin endpoint, and failing to record it
 * must never interrupt the backfill itself.
 *
 * Stores the object, not `JSON.stringify` of it. unstorage runs `destr` over
 * whatever a driver returns, so a stored JSON *string* reads back as an object
 * — round-tripping it through `JSON.parse` then throws, and the persisted
 * progress is silently discarded. Same idiom as `enqueuePdsWrite`.
 */
function persistProgress(kv: Storage | undefined) {
  if (!kv) return;
  // A snapshot, not the mutable module-level object: the backfill keeps
  // mutating it while this write is in flight, and handing a driver a live
  // reference makes what actually lands depend on when it serialises.
  void kv.setItem(BACKFILL_KV_KEY, { ...backfillProgress }).catch(() => {});
}

/**
 * Progress of the catalog backfill. Reads the in-memory value while a run is
 * live in *this* process, and otherwise falls back to the KV — which is what
 * makes the answer meaningful after a restart, and across the other cluster
 * workers that never ran the backfill.
 *
 * A stored "running" status could mean the backfill is alive on another worker
 * (sleeping between batches) or that the process died mid-run.
 * `nextBatchExpectedAt` distinguishes the two: if the next batch is still
 * expected (plus a 60s grace period), report "running"; otherwise "interrupted".
 */
export async function getBackfillProgress(kv?: Storage): Promise<BackfillProgress> {
  if (backfillProgress.status !== "idle") return { ...backfillProgress };
  if (!kv) return { ...backfillProgress };
  const stored = await kv.getItem<BackfillProgress>(BACKFILL_KV_KEY);
  if (!stored || typeof stored !== "object" || typeof stored.status !== "string") {
    return { ...backfillProgress };
  }
  const parsed = { ...stored };
  if (parsed.status === "running") {
    const GRACE_MS = 60_000;
    const now = Date.now();
    let stillExpected = false;
    if (parsed.nextBatchExpectedAt) {
      stillExpected = now < new Date(parsed.nextBatchExpectedAt).getTime() + GRACE_MS;
    } else if (parsed.startedAt) {
      stillExpected = now < new Date(parsed.startedAt).getTime() + GRACE_MS;
    }
    if (!stillExpected) {
      parsed.status = "interrupted";
      parsed.completedAt = parsed.lastBatchAt;
      parsed.error = "Process restarted while backfill was running";
    }
  }
  return parsed;
}

/**
 * Iterates all enriched hive_book rows without hiveBookAtUri, writing them to @bookhive.buzz
 * in batches of 25.
 *
 * Rate limit target: 60% of the Bluesky relay limit (1,500 events/hr) to leave headroom
 * for real user activity → 900 events/hr → 36 batches/hr of 25 → 100s between batches.
 *
 * If a RateLimitExceeded error is returned mid-backfill (e.g. due to other activity on the
 * account), we pause for RATE_LIMIT_BACKOFF_MS before resuming.
 */
export async function backfillCatalogBooks(
  ctx: CatalogCtx,
): Promise<{ written: number; batches: number }> {
  if (!ctx.serviceAccountAgent) return { written: 0, batches: 0 };

  const BATCH_SIZE = 25;
  // 100s between batches → 36 batches/hr → 900 relay events/hr (60% of relay 1,500/hr limit)
  const BATCH_DELAY_MS = 100_000;
  // If we unexpectedly hit a rate limit, wait 65 minutes before resuming
  const RATE_LIMIT_BACKOFF_MS = 65 * 60 * 1000;

  let lastId = "";
  let written = 0;
  let batches = 0;
  const startTime = Date.now();

  const wideEvent: Record<string, unknown> = {
    job: "backfill_catalog_books",
  };

  const totalRow = await ctx.db
    .selectFrom("hive_book")
    .where("hiveBookAtUri", "is", null)
    .where("enrichedAt", "is not", null)
    .select((eb) => eb.fn.countAll<number>().as("count"))
    .executeTakeFirst();

  backfillProgress = {
    status: "running",
    startedAt: new Date().toISOString(),
    completedAt: null,
    written: 0,
    batches: 0,
    totalPending: totalRow ? Number(totalRow.count) : null,
    lastBatchAt: null,
    nextBatchExpectedAt: null,
    error: null,
  };
  persistProgress(ctx.kv);

  try {
    while (true) {
      const batch = await ctx.db
        .selectFrom("hive_book")
        .selectAll()
        .where("hiveBookAtUri", "is", null)
        .where("enrichedAt", "is not", null)
        .where("id", ">", lastId as HiveId)
        .orderBy("id")
        .limit(BATCH_SIZE)
        .execute();

      if (batch.length === 0) break;

      try {
        await writeCatalogBooksBatch(ctx, batch);
      } catch (err) {
        if (err instanceof RateLimitError) {
          ctx.logger?.warn({
            job: "backfill_catalog_books",
            outcome: "rate_limited",
            written,
            batches,
            backoff_ms: RATE_LIMIT_BACKOFF_MS,
          });
          backfillProgress.nextBatchExpectedAt = new Date(
            Date.now() + RATE_LIMIT_BACKOFF_MS,
          ).toISOString();
          persistProgress(ctx.kv);
          await new Promise((r) => setTimeout(r, RATE_LIMIT_BACKOFF_MS));
          // Retry the same batch (lastId not advanced)
          continue;
        }
        throw err;
      }

      lastId = batch[batch.length - 1]!.id;
      written += batch.length;
      batches++;
      backfillProgress.written = written;
      backfillProgress.batches = batches;
      backfillProgress.lastBatchAt = new Date().toISOString();
      backfillProgress.nextBatchExpectedAt = new Date(Date.now() + BATCH_DELAY_MS).toISOString();
      persistProgress(ctx.kv);

      await new Promise((r) => setTimeout(r, BATCH_DELAY_MS));
    }

    backfillProgress.status = "completed";
    backfillProgress.completedAt = new Date().toISOString();
    persistProgress(ctx.kv);
    wideEvent["outcome"] = "success";
    return { written, batches };
  } catch (err) {
    backfillProgress.status = "failed";
    backfillProgress.completedAt = new Date().toISOString();
    backfillProgress.error = err instanceof Error ? err.message : String(err);
    persistProgress(ctx.kv);
    wideEvent["outcome"] = "error";
    wideEvent["error"] =
      err instanceof Error ? { message: err.message, type: err.name } : String(err);
    throw err;
  } finally {
    wideEvent["written"] = written;
    wideEvent["batches"] = batches;
    wideEvent["duration_ms"] = Date.now() - startTime;
    ctx.logger?.info(wideEvent);
  }
}
