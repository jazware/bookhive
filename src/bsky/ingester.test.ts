import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { encode as encodeCbor } from "@atcute/cbor";
import type { EventBatch, Jetstream, RawEvent } from "@bsky/jetstream";
import { Database as DatabaseSync } from "bun:sqlite";
import { Kysely, SqliteDialect } from "kysely";
import { createStorage, type Storage } from "unstorage";
import memoryDriver from "unstorage/drivers/memory";

import { wrapBunSqliteForKysely } from "../bun-sqlite-kysely";
import { migrateToLatest, type Database, type DatabaseSchema } from "../db";
import {
  createIngester,
  isArchiveAuthError,
  rawEventToIngesterEvent,
  resolveRunMode,
  type IngesterStatus,
} from "./ingester";
import { CURSOR_KEY } from "./jetstreamCursor";
import { NETWORK_BACKFILL_KEY, type NetworkBackfillProgress } from "./networkBackfill";

const DID = "did:plc:ingestertest000000000000";
const HIVE_ID = "bk_catalogued";
const BOOK_URI = `at://${DID}/buzz.bookhive.book/3kbook`;
const BUZZ_URI = `at://${DID}/buzz.bookhive.buzz/3kbuzz`;
const CID = "bafyreibrwf74y4vouq3woejwkqdvqw5orss67bzo43pnlqauqobiwq25gq";

const bookRecord = (status: string, hiveId = HIVE_ID) => ({
  $type: "buzz.bookhive.book",
  title: "Dune",
  authors: "Frank Herbert",
  hiveId,
  status,
  createdAt: "2026-01-01T00:00:00.000Z",
  cover: {
    $type: "blob",
    ref: { $link: "bafkreigh2akiscaildcqabsyg3dfr6chu3fgpregiymsck7e7aqa4s52zy" },
    mimeType: "image/jpeg",
    size: 10,
  },
});

const buzzRecord = {
  $type: "buzz.bookhive.buzz",
  comment: "Great",
  book: { uri: BOOK_URI, cid: CID },
  parent: { uri: BOOK_URI, cid: CID },
  createdAt: "2026-01-02T00:00:00.000Z",
  hiveId: HIVE_ID,
};

type Put = { seq: number; collection: string; rkey: string; record: object; archive: boolean };
type Del = { seq: number; collection: string; rkey: string };

function put({ seq, collection, rkey, record, archive }: Put): RawEvent {
  return {
    did: DID,
    seq,
    time: "2026-08-21T10:00:00.000000Z",
    kind: "commit",
    commit: {
      operation: "create",
      collection,
      rkey,
      rev: "3krev",
      cid: CID,
      record: archive ? encodeCbor(record) : record,
    },
  } as unknown as RawEvent;
}

function del({ seq, collection, rkey }: Del): RawEvent {
  return {
    did: DID,
    seq,
    time: "2026-08-21T10:00:01.000000Z",
    kind: "commit",
    commit: { operation: "delete", collection, rkey, rev: "3krev" },
  } as unknown as RawEvent;
}

const batch = (events: RawEvent[]): EventBatch<RawEvent> => ({
  events,
  lastCursor: events.at(-1)?.seq ?? 0,
});

/** Yields the given batches, then holds the stream open until aborted, like a live socket. */
function fakeJetstream(stream: { replay?: EventBatch<RawEvent>[]; live?: EventBatch<RawEvent>[] }) {
  const calls: string[] = [];
  const hold = (signal: AbortSignal) =>
    new Promise<void>((resolve) => {
      if (signal.aborted) resolve();
      signal.addEventListener("abort", () => resolve(), { once: true });
    });
  const js = {
    calls,
    async *replayRawBatches(opts: { signal: AbortSignal; afterSeq: number }) {
      calls.push(`replay:${opts.afterSeq}`);
      for (const b of stream.replay ?? []) yield b;
      await hold(opts.signal);
    },
    async *liveRawBatches(opts: { signal: AbortSignal; cursor?: { load(): Promise<unknown> } }) {
      calls.push(`live:${String(await opts.cursor?.load())}`);
      for (const b of stream.live ?? []) yield b;
      await hold(opts.signal);
    },
  };
  return js as typeof js & Jetstream;
}

async function createTestDb(): Promise<Database> {
  const sqlite = new DatabaseSync(":memory:");
  const db = new Kysely<DatabaseSchema>({
    dialect: new SqliteDialect({ database: wrapBunSqliteForKysely(sqlite) }),
  });
  await migrateToLatest(db, sqlite);
  return db;
}

describe("resolveRunMode", () => {
  const seq = { kind: "seq" as const, seq: 500, time: "t" };
  const legacy = { kind: "legacy" as const, cursor: 1.7e15 };
  const none = { kind: "none" as const };

  it("auto: a stored seq gap-fills via replay as the live phase", () => {
    expect(resolveRunMode("auto", seq)).toEqual({
      kind: "replay",
      afterSeq: 500,
      fullBackfill: false,
    });
  });
  it("auto: a stored seq mid-backfill resumes the backfill", () => {
    expect(resolveRunMode("auto", seq, { backfillIncomplete: true })).toEqual({
      kind: "replay",
      afterSeq: 500,
      fullBackfill: true,
    });
  });
  it("auto: a v1 cursor goes live from the timestamp — production's first v2 boot never replays", () => {
    expect(resolveRunMode("auto", legacy)).toEqual({ kind: "live", cursor: 1.7e15 });
  });
  it("auto: no cursor is a fresh DB and gets the whole archive", () => {
    expect(resolveRunMode("auto", none)).toEqual({
      kind: "replay",
      afterSeq: 0,
      fullBackfill: true,
    });
  });
  it("never: live only, from whatever cursor exists", () => {
    expect(resolveRunMode("never", seq)).toEqual({ kind: "live", cursor: 500 });
    expect(resolveRunMode("never", legacy)).toEqual({ kind: "live", cursor: 1.7e15 });
    expect(resolveRunMode("never", none)).toEqual({ kind: "live", cursor: undefined });
  });
  it("always: replays from the start regardless of cursor", () => {
    expect(resolveRunMode("always", seq)).toEqual({
      kind: "replay",
      afterSeq: 0,
      fullBackfill: true,
    });
  });
});

describe("rawEventToIngesterEvent", () => {
  it("decodes an archive record to the same shape as a live one", () => {
    const record = bookRecord("buzz.bookhive.defs#finished");
    const archive = rawEventToIngesterEvent(
      put({ seq: 1, collection: "buzz.bookhive.book", rkey: "r", record, archive: true }) as never,
    );
    const live = rawEventToIngesterEvent(
      put({ seq: 2, collection: "buzz.bookhive.book", rkey: "r", record, archive: false }) as never,
    );
    expect(JSON.parse(JSON.stringify(archive.record))).toEqual(live.record);
    expect(archive.uri.toString()).toBe(`at://${DID}/buzz.bookhive.book/r`);
    expect(archive.cid.toString()).toBe(CID);
    expect(archive.seq).toBe(1);
  });

  it("carries no record or cid for a delete", () => {
    const evt = rawEventToIngesterEvent(
      del({ seq: 3, collection: "buzz.bookhive.book", rkey: "r" }) as never,
    );
    expect(evt.event).toBe("delete");
    expect(evt.record).toBeUndefined();
    expect(evt.cid.toString()).toBe("");
  });
});

describe("isArchiveAuthError", () => {
  it("matches a 401/403 by status or message, nothing else", () => {
    expect(isArchiveAuthError(Object.assign(new Error("x"), { status: 401 }))).toBe(true);
    expect(isArchiveAuthError(new Error('HTTP 403: {"error":"invalid bearer credential"}'))).toBe(
      true,
    );
    expect(isArchiveAuthError(Object.assign(new Error("x"), { status: 429 }))).toBe(false);
    expect(isArchiveAuthError(new Error("socket hang up"))).toBe(false);
  });
});

describe("createIngester", () => {
  let db: Database;
  let kv: Storage;
  let wide: Record<string, unknown>[];
  let statuses: IngesterStatus[];

  beforeEach(async () => {
    db = await createTestDb();
    kv = createStorage({ driver: memoryDriver() });
    wide = [];
    statuses = [];
    await db
      .insertInto("hive_book")
      .values({
        id: HIVE_ID as never,
        title: "Dune",
        rawTitle: "Dune",
        authors: "Frank Herbert",
        source: "Goodreads",
        thumbnail: "",
        createdAt: new Date().toISOString(),
        updatedAt: new Date().toISOString(),
      } as never)
      .execute();
  });

  afterEach(async () => {
    await db.destroy();
  });

  function start(js: Jetstream, backfill: "auto" | "never" | "always" = "auto") {
    const cutover = new Promise<IngesterStatus>((resolve) => {
      statuses.push = (s: IngesterStatus) => {
        if (s.type === "cutover") resolve(s);
        return Array.prototype.push.call(statuses, s);
      };
    });
    const ingester = createIngester(db, kv, null, (e) => wide.push(e), {
      jetstream: js,
      backfill,
      catalogFromNetwork: false,
      onStatus: (s) => statuses.push(s),
    });
    ingester.start();
    return { ingester, cutover };
  }

  it("replays the archive as backfill, then cuts over to live", async () => {
    const js = fakeJetstream({
      replay: [
        batch([
          put({
            seq: 10,
            collection: "buzz.bookhive.book",
            rkey: "3kbook",
            record: bookRecord("buzz.bookhive.defs#reading"),
            archive: true,
          }),
          put({
            seq: 11,
            collection: "buzz.bookhive.book",
            rkey: "3kother",
            record: bookRecord("buzz.bookhive.defs#reading", "bk_not_in_catalog"),
            archive: true,
          }),
          put({
            seq: 12,
            collection: "buzz.bookhive.buzz",
            rkey: "3kbuzz",
            record: buzzRecord,
            archive: true,
          }),
        ]),
        batch([
          put({
            seq: 20,
            collection: "buzz.bookhive.book",
            rkey: "3kbook",
            record: bookRecord("buzz.bookhive.defs#finished"),
            archive: false,
          }),
          del({ seq: 21, collection: "buzz.bookhive.buzz", rkey: "3kbuzz" }),
        ]),
      ],
    });
    const { ingester, cutover } = start(js);
    const status = await cutover;
    expect(status).toMatchObject({ type: "cutover", seq: 20, events: 3, skippedUncatalogued: 1 });

    // Give the live batch a tick to land, then stop.
    await new Promise((r) => setTimeout(r, 50));
    await ingester.destroy();

    expect(js.calls).toEqual(["replay:0"]);
    const book = await db
      .selectFrom("user_book")
      .select(["status", "record", "hiveId"])
      .where("uri", "=", BOOK_URI)
      .executeTakeFirst();
    expect(book?.status).toBe("buzz.bookhive.defs#finished");
    // The archive's CBOR record was stored as plain JSON, cover link intact.
    expect(JSON.parse(book!.record!).cover.ref.$link).toBeString();
    expect(
      await db
        .selectFrom("user_book")
        .select("uri")
        .where("hiveId", "=", "bk_not_in_catalog" as never)
        .execute(),
    ).toEqual([]);
    expect(await db.selectFrom("buzz").select("uri").where("uri", "=", BUZZ_URI).execute()).toEqual(
      [],
    );

    expect(await kv.getItem(CURSOR_KEY)).toEqual({ seq: 21, time: "2026-08-21T10:00:01.000000Z" });
    expect(await kv.getItem(`backfill_done:${DID}`)).toBeTruthy();
    const progress = (await kv.getItem(NETWORK_BACKFILL_KEY)) as NetworkBackfillProgress;
    expect(progress.status).toBe("completed");
    expect(progress.skippedUncatalogued).toBe(1);

    // Backfill-phase successes are summarised per batch, not logged per event.
    expect(wide.filter((e) => e["msg"] === "ingester_batch")).toHaveLength(1);
    expect(wide.filter((e) => e["msg"] === "ingester" && e["phase"] === "backfill")).toEqual([]);
    expect(wide.filter((e) => e["msg"] === "ingester" && e["phase"] === "live")).toHaveLength(2);
  });

  it("archive 401: tries the next host, then falls back to live from the cursor", async () => {
    await kv.setItem(CURSOR_KEY, { seq: 900, time: "t" });
    const calls: string[] = [];
    let replays = 0;
    // Generators that never yield: the replay dies on its first plan, the live
    // socket stays open until aborted.
    const js = {
      service: "https://fake",
      async *replayRawBatches(opts: { afterSeq: number }) {
        calls.push(`replay:${opts.afterSeq}`);
        replays++;
        if (replays > 0) {
          throw Object.assign(new Error("Upstream server responded with a 401 error"), {
            status: 401,
          });
        }
        yield undefined as never;
      },
      async *liveRawBatches(opts: { signal: AbortSignal; cursor?: { load(): Promise<unknown> } }) {
        calls.push(`live:${String(await opts.cursor?.load())}`);
        await new Promise<void>((resolve) =>
          opts.signal.addEventListener("abort", () => resolve(), { once: true }),
        );
        if (calls.length < 0) yield undefined as never;
      },
    } as unknown as Jetstream;
    const ingester = createIngester(db, kv, null, (e) => wide.push(e), {
      jetstream: js,
      jetstreamUrls: ["https://a", "https://b"],
      backfill: "auto",
      catalogFromNetwork: false,
      restartBaseMs: 5,
      onStatus: (s) => statuses.push(s),
    });
    ingester.start();
    for (let i = 0; i < 50 && !calls.some((c) => c.startsWith("live:")); i++) {
      await new Promise((r) => setTimeout(r, 10));
    }
    await ingester.destroy();
    // One replay attempt per configured host, then live from the same seq.
    expect(replays).toBe(2);
    expect(calls).toEqual(["replay:900", "replay:900", "live:900"]);
    const auth = wide.filter((e) => e["outcome"] === "archive_auth_failed");
    expect(auth.map((e) => e["next"])).toEqual(["next_host", "live_only"]);
  });

  it("always: replays from 0 once, then a reconnect resumes from the cursor", async () => {
    await kv.setItem(CURSOR_KEY, { seq: 900, time: "t" });
    const calls: string[] = [];
    const js = {
      service: "https://fake",
      async *replayRawBatches(opts: { afterSeq: number; signal: AbortSignal }) {
        calls.push(`replay:${opts.afterSeq}`);
        if (calls.length === 1) {
          yield batch([
            put({
              seq: 10,
              collection: "buzz.bookhive.book",
              rkey: "3kbook",
              record: bookRecord("buzz.bookhive.defs#reading"),
              archive: true,
            }),
          ]);
          throw new Error("socket hang up");
        }
        await new Promise<void>((resolve) =>
          opts.signal.addEventListener("abort", () => resolve(), { once: true }),
        );
      },
    } as unknown as Jetstream;
    const ingester = createIngester(db, kv, null, () => {}, {
      jetstream: js,
      backfill: "always",
      catalogFromNetwork: false,
      restartBaseMs: 5,
    });
    ingester.start();
    for (let i = 0; i < 50 && calls.length < 2; i++) await new Promise((r) => setTimeout(r, 10));
    await ingester.destroy();
    // The second attempt resumes mid-backfill from the saved seq, still as a backfill.
    expect(calls).toEqual(["replay:0", "replay:10"]);
  });

  it("never: goes live from the stored cursor and touches no archive", async () => {
    await kv.setItem(CURSOR_KEY, { seq: 900, time: "t" });
    const js = fakeJetstream({
      live: [batch([del({ seq: 901, collection: "buzz.bookhive.buzz", rkey: "x" })])],
    });
    const ingester = createIngester(db, kv, null, () => {}, {
      jetstream: js,
      backfill: "never",
      catalogFromNetwork: false,
    });
    ingester.start();
    await new Promise((r) => setTimeout(r, 50));
    await ingester.destroy();
    expect(js.calls).toEqual(["live:900"]);
    expect(await kv.getItem(CURSOR_KEY)).toEqual({ seq: 901, time: "2026-08-21T10:00:01.000000Z" });
  });

  it("auto with only a v1 cursor goes live from the timestamp", async () => {
    await kv.setItem("jetstream:cursor", "1785849176574140");
    const js = fakeJetstream({});
    const ingester = createIngester(db, kv, null, () => {}, {
      jetstream: js,
      backfill: "auto",
      catalogFromNetwork: false,
    });
    ingester.start();
    await new Promise((r) => setTimeout(r, 50));
    await ingester.destroy();
    expect(js.calls).toEqual([`live:${1785849176574140 - 5 * 60 * 1_000_000}`]);
    expect(await kv.getItem(CURSOR_KEY)).toBeNull();
  });
});
