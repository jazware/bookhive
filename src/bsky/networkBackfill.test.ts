import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { Database as DatabaseSync } from "bun:sqlite";
import { Kysely, SqliteDialect } from "kysely";
import { createStorage, type Storage } from "unstorage";
import memoryDriver from "unstorage/drivers/memory";

import { wrapBunSqliteForKysely } from "../bun-sqlite-kysely";
import { BOOKHIVE_DID } from "../constants";
import { migrateToLatest, type Database, type DatabaseSchema } from "../db";
import {
  CATALOG_BACKFILL_KEY,
  IDLE_PROGRESS,
  NETWORK_BACKFILL_KEY,
  createProgressTracker,
  getNetworkBackfillProgress,
  runCatalogPass,
} from "./networkBackfill";

let kv: Storage;
beforeEach(() => {
  kv = createStorage({ driver: memoryDriver() });
});

describe("getNetworkBackfillProgress", () => {
  const running = {
    ...IDLE_PROGRESS,
    status: "running" as const,
    phase: "records" as const,
    startedAt: "2026-08-21T10:00:00.000Z",
    lastBatchAt: "2026-08-21T10:05:00.000Z",
  };
  const at = (iso: string) => Date.parse(iso);

  it("is idle with nothing stored or something malformed", async () => {
    expect((await getNetworkBackfillProgress(kv)).status).toBe("idle");
    await kv.setItem(NETWORK_BACKFILL_KEY, "garbage");
    expect((await getNetworkBackfillProgress(kv)).status).toBe("idle");
  });

  it("reports running while the last batch is recent", async () => {
    await kv.setItem(NETWORK_BACKFILL_KEY, running);
    expect((await getNetworkBackfillProgress(kv, at("2026-08-21T10:06:00Z"))).status).toBe(
      "running",
    );
  });

  it("reports a stale running job as interrupted", async () => {
    await kv.setItem(NETWORK_BACKFILL_KEY, running);
    expect((await getNetworkBackfillProgress(kv, at("2026-08-21T10:08:00Z"))).status).toBe(
      "interrupted",
    );
  });

  it("passes completed through untouched", async () => {
    await kv.setItem(NETWORK_BACKFILL_KEY, { ...running, status: "completed", events: 42 });
    const p = await getNetworkBackfillProgress(kv, at("2027-01-01T00:00:00Z"));
    expect(p.status).toBe("completed");
    expect(p.events).toBe(42);
  });

  it("tracker persists an object snapshot, coalescing updates", async () => {
    const t = createProgressTracker(kv, { debounceMs: 10_000 });
    t.update({ status: "running", events: 1 });
    t.update({ events: 2 });
    expect(await kv.getItem(NETWORK_BACKFILL_KEY)).toBeNull();
    await t.flush();
    const stored = (await kv.getItem(NETWORK_BACKFILL_KEY)) as { events: number };
    expect(typeof stored).toBe("object");
    expect(stored.events).toBe(2);
  });
});

async function createTestDb(): Promise<Database> {
  const sqlite = new DatabaseSync(":memory:");
  const db = new Kysely<DatabaseSchema>({
    dialect: new SqliteDialect({ database: wrapBunSqliteForKysely(sqlite) }),
  });
  await migrateToLatest(db, sqlite);
  return db;
}

const catalogRecord = (id: string, title: string, updatedAt = "2026-08-01T00:00:00.000Z") => ({
  $type: "buzz.bookhive.catalogBook",
  id,
  title,
  authors: "Frank Herbert",
  thumbnail: "https://images.example/thumb.jpg",
  cover: "https://images.example/cover.jpg",
  source: "Goodreads",
  sourceId: "234225",
  sourceUrl: "https://www.goodreads.com/book/show/234225.Dune",
  createdAt: "2025-01-01T00:00:00.000Z",
  updatedAt,
  genres: ["Science Fiction"],
  identifiers: { hiveId: id, isbn13: "9780441013593", goodreadsId: "234225" },
  language: "English",
  numPages: 412,
});

describe("runCatalogPass", () => {
  let db: Database;
  beforeEach(async () => {
    db = await createTestDb();
  });
  afterEach(async () => {
    await db.destroy();
  });

  const uriOf = (id: string) => `at://${BOOKHIVE_DID}/buzz.bookhive.catalogBook/${id}`;
  const entry = (rkey: string, record: object, collection = "buzz.bookhive.catalogBook") => ({
    collection,
    rkey,
    record,
  });
  const repo = (entries: ReturnType<typeof entry>[]) => {
    let calls = 0;
    const source = async function* () {
      calls++;
      for (const e of entries) yield e;
    };
    return { source, calls: () => calls };
  };

  it("seeds hive_book, genres and identifiers from the service repo", async () => {
    const { source, calls } = repo([
      entry("bk_a", catalogRecord("bk_a", "Dune", "2026-08-02T00:00:00.000Z")),
      entry("bk_bad", { $type: "buzz.bookhive.catalogBook", id: "bk_bad" }),
      entry(
        "3kself",
        { $type: "app.bsky.actor.profile", displayName: "BookHive" },
        "app.bsky.actor.profile",
      ),
      entry("bk_c", catalogRecord("bk_c", "Children of Dune")),
    ]);
    const signal = new AbortController().signal;
    const result = await runCatalogPass({ db, kv, signal, source });
    expect(result.books).toBe(2);

    const books = await db
      .selectFrom("hive_book")
      .select(["id", "title", "enrichedAt", "hiveBookAtUri"])
      .orderBy("id")
      .execute();
    expect(books).toEqual([
      {
        id: "bk_a",
        title: "Dune",
        enrichedAt: "2026-08-02T00:00:00.000Z",
        hiveBookAtUri: uriOf("bk_a"),
      },
      {
        id: "bk_c",
        title: "Children of Dune",
        enrichedAt: "2026-08-01T00:00:00.000Z",
        hiveBookAtUri: uriOf("bk_c"),
      },
    ]);
    expect(
      await db
        .selectFrom("hive_book_genre")
        .select(["hiveId", "genre"])
        .orderBy("hiveId")
        .execute(),
    ).toEqual([
      { hiveId: "bk_a", genre: "Science Fiction" },
      { hiveId: "bk_c", genre: "Science Fiction" },
    ]);
    expect(
      await db
        .selectFrom("book_id_map")
        .select(["hiveId", "isbn13", "goodreadsId"])
        .orderBy("hiveId")
        .execute(),
    ).toEqual([
      { hiveId: "bk_a", isbn13: "9780441013593", goodreadsId: "234225" },
      { hiveId: "bk_c", isbn13: "9780441013593", goodreadsId: "234225" },
    ]);
    expect(await kv.getItem(CATALOG_BACKFILL_KEY)).toEqual({ done: true });

    // A completed pass is not repeated.
    const again = await runCatalogPass({ db, kv, signal, source });
    expect(again.books).toBe(0);
    expect(calls()).toBe(1);
  });

  it("leaves a newer local row, and its genres, alone", async () => {
    await db
      .insertInto("hive_book")
      .values({
        id: "bk_c" as never,
        title: "Locally enriched",
        authors: "x",
        source: "Goodreads",
        thumbnail: "",
        createdAt: "2026-01-01T00:00:00.000Z",
        updatedAt: "2026-12-01T00:00:00.000Z",
      } as never)
      .execute();
    const { source } = repo([entry("bk_c", catalogRecord("bk_c", "Children of Dune"))]);
    await runCatalogPass({ db, kv, signal: new AbortController().signal, source });
    const row = await db
      .selectFrom("hive_book")
      .select("title")
      .where("id", "=", "bk_c" as never)
      .executeTakeFirst();
    expect(row?.title).toBe("Locally enriched");
    expect(await db.selectFrom("hive_book_genre").selectAll().execute()).toEqual([]);
    expect(await db.selectFrom("book_id_map").selectAll().execute()).toEqual([]);
  });

  it("does not mark the pass done when the stream fails", async () => {
    const source = async function* () {
      yield entry("bk_a", catalogRecord("bk_a", "Dune"));
      throw new Error("connection reset");
    };
    await expect(
      runCatalogPass({ db, kv, signal: new AbortController().signal, source }),
    ).rejects.toThrow("connection reset");
    expect(await kv.getItem(CATALOG_BACKFILL_KEY)).toBeNull();
  });
});
