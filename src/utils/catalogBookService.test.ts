/**
 * Backfill progress persistence.
 *
 * `backfillCatalogBooks` runs for hours on the primary worker, but
 * `/admin/backfill-catalog/progress` is answered by whichever of the three
 * cluster workers the request lands on — and by a fresh process after any
 * restart. Without the KV mirror those requests reported `idle` for a job that
 * was running, or lost the outcome of one that had finished.
 */

import { describe, it, expect, beforeEach } from "bun:test";
import { createStorage } from "unstorage";
import memoryDriver from "unstorage/drivers/memory";
import type { Storage } from "unstorage";

import type { HiveBook } from "../types";
import { getBackfillProgress, type BackfillProgress } from "./catalogBookService";

const KEY = "backfill:catalog_progress";

let kv: Storage;

beforeEach(() => {
  kv = createStorage({ driver: memoryDriver() });
});

function stored(overrides: Partial<BackfillProgress>): BackfillProgress {
  return {
    status: "running",
    startedAt: "2026-08-01T00:00:00.000Z",
    completedAt: null,
    written: 120,
    batches: 5,
    totalPending: 900,
    lastBatchAt: "2026-08-01T00:20:00.000Z",
    nextBatchExpectedAt: null,
    error: null,
    ...overrides,
  };
}

describe("getBackfillProgress", () => {
  it("reports idle when nothing has ever run", async () => {
    expect((await getBackfillProgress(kv)).status).toBe("idle");
  });

  it("still answers without a KV, for callers that have none", async () => {
    expect((await getBackfillProgress()).status).toBe("idle");
  });

  it("reads a completed run back out of the KV", async () => {
    await kv.setItem(KEY, stored({ status: "completed", completedAt: "2026-08-01T01:00:00.000Z" }));
    const progress = await getBackfillProgress(kv);
    expect(progress.status).toBe("completed");
    expect(progress.written).toBe(120);
    expect(progress.batches).toBe(5);
  });

  it("reports a stored 'running' as interrupted when nextBatchExpectedAt has passed", async () => {
    const pastTime = new Date(Date.now() - 120_000).toISOString();
    await kv.setItem(KEY, stored({ status: "running", nextBatchExpectedAt: pastTime }));
    const progress = await getBackfillProgress(kv);
    expect(progress.status).toBe("interrupted");
    expect(progress.completedAt).toBe("2026-08-01T00:20:00.000Z");
    expect(progress.error).toContain("restarted");
  });

  it("reports a stored 'running' as interrupted when no nextBatchExpectedAt and startedAt is old", async () => {
    await kv.setItem(KEY, stored({ status: "running", nextBatchExpectedAt: null }));
    const progress = await getBackfillProgress(kv);
    expect(progress.status).toBe("interrupted");
  });

  it("reports running when nextBatchExpectedAt is in the future", async () => {
    const futureTime = new Date(Date.now() + 60_000).toISOString();
    await kv.setItem(KEY, stored({ status: "running", nextBatchExpectedAt: futureTime }));
    const progress = await getBackfillProgress(kv);
    expect(progress.status).toBe("running");
  });

  it("falls back to idle rather than throwing on an unusable entry", async () => {
    await kv.setItem(KEY, "{not json");
    expect((await getBackfillProgress(kv)).status).toBe("idle");
  });

  it("survives the JSON round trip unstorage actually performs", async () => {
    // The trap this pins: unstorage runs `destr` over what a driver returns, so
    // persisting `JSON.stringify(progress)` reads back as an object and any
    // `JSON.parse` of it throws — which silently discarded every stored run.
    // Store the object; let unstorage handle serialization.
    await kv.setItem(KEY, stored({ status: "completed" }));
    const raw = await kv.getItem(KEY);
    expect(typeof raw).toBe("object");
    expect((await getBackfillProgress(kv)).status).toBe("completed");
  });
});

describe("hiveBookFromCatalogRecord", () => {
  it("inverts buildCatalogBookValue", async () => {
    const { buildCatalogBookValue, hiveBookFromCatalogRecord } =
      await import("./catalogBookService");
    const book: HiveBook = {
      id: "bk_abc" as HiveBook["id"],
      title: "Dune",
      authors: "Frank Herbert\tSomeone Else",
      source: "Goodreads",
      sourceUrl: "https://www.goodreads.com/book/show/234225.Dune",
      sourceId: "234225",
      cover: "https://images.example/cover.jpg",
      thumbnail: "https://images.example/thumb.jpg",
      description: "Sand.",
      rating: 4230,
      ratingsCount: 1_000_000,
      createdAt: "2025-01-01T00:00:00.000Z",
      updatedAt: "2026-08-01T00:00:00.000Z",
      rawTitle: "Dune (Dune, #1)",
      series: JSON.stringify({ title: "Dune", position: "1", webUrl: "https://g/series/1" }),
      meta: JSON.stringify({
        numPages: 412,
        publicationYear: 1965,
        publisher: "Chilton",
        language: "English",
        isbn: "0441013597",
        isbn13: "9780441013593",
        authorBio: "Bio",
        secondaryAuthors: [{ name: "Someone Else", role: "Narrator" }],
        ratingsDistribution: [1, 2, 3, 4, 5],
      }),
      enrichedAt: "2026-08-01T00:00:00.000Z",
      enrichAttempts: 0,
      enrichFailedAt: null,
      identifiers: JSON.stringify({
        hiveId: "bk_abc",
        goodreadsId: "234225",
        isbn10: "0441013597",
        isbn13: "9780441013593",
      }),
      language: "English",
      hiveBookAtUri: null,
      hiveBookCatalogUpdatedAt: null,
    };
    const record = buildCatalogBookValue(book, undefined, ["Science Fiction", "Classics"]);
    const uri = "at://did:plc:enu2j5xjlqsjaylv3du4myh4/buzz.bookhive.catalogBook/bk_abc";
    const { book: back, genres } = hiveBookFromCatalogRecord(record as never, uri);

    expect(genres).toEqual(["Science Fiction", "Classics"]);
    expect(back).toMatchObject({
      id: "bk_abc",
      title: "Dune",
      authors: "Frank Herbert\tSomeone Else",
      source: "Goodreads",
      sourceUrl: book.sourceUrl,
      sourceId: "234225",
      cover: book.cover,
      thumbnail: book.thumbnail,
      description: "Sand.",
      rating: 4230,
      ratingsCount: 1_000_000,
      createdAt: book.createdAt,
      updatedAt: book.updatedAt,
      series: book.series,
      language: "English",
      identifiers: book.identifiers,
      // Set so the enrichment drain and the catalog writer both see nothing to do.
      enrichedAt: book.updatedAt,
      hiveBookAtUri: uri,
      hiveBookCatalogUpdatedAt: book.updatedAt,
    });
    // rawTitle is not in the lexicon; everything else in meta survives, ISBNs included.
    expect(back.rawTitle).toBeNull();
    expect(JSON.parse(back.meta!)).toMatchObject({
      numPages: 412,
      publicationYear: 1965,
      publisher: "Chilton",
      language: "English",
      isbn: "0441013597",
      isbn13: "9780441013593",
      authorBio: "Bio",
      secondaryAuthors: [{ name: "Someone Else", role: "Narrator" }],
      ratingsDistribution: [1, 2, 3, 4, 5],
    });
  });
});
