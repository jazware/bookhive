import { beforeEach, describe, expect, it } from "bun:test";
import { createStorage, type Storage } from "unstorage";
import memoryDriver from "unstorage/drivers/memory";

import {
  CURSOR_KEY,
  LEGACY_CURSOR_KEY,
  LEGACY_OVERLAP_US,
  createCursorWriter,
  readCursorStart,
} from "./jetstreamCursor";

let kv: Storage;
beforeEach(() => {
  kv = createStorage({ driver: memoryDriver() });
});

describe("readCursorStart", () => {
  it("is none on an empty KV", async () => {
    expect(await readCursorStart(kv)).toEqual({ kind: "none" });
  });

  it("prefers a v2 seq and reads it back as an object", async () => {
    await kv.setItem(CURSOR_KEY, { seq: 24_000_000_000, time: "2026-08-21T10:00:00Z" });
    await kv.setItem(LEGACY_CURSOR_KEY, "1785849176574140");
    expect(await readCursorStart(kv)).toEqual({
      kind: "seq",
      seq: 24_000_000_000,
      time: "2026-08-21T10:00:00Z",
    });
  });

  it("migrates a v1 time_us as a timestamp cursor, minus the overlap", async () => {
    // v1 wrote String(time_us); unstorage's destr may hand it back as a number.
    await kv.setItem(LEGACY_CURSOR_KEY, "1785849176574140");
    const start = await readCursorStart(kv);
    expect(start).toEqual({ kind: "legacy", cursor: 1785849176574140 - LEGACY_OVERLAP_US });
    // Still in the range the server reads as microseconds, never as a seq.
    expect((start as { cursor: number }).cursor).toBeGreaterThanOrEqual(1e15);
  });

  it("ignores a legacy value that could be mistaken for a seq", async () => {
    await kv.setItem(LEGACY_CURSOR_KEY, "123456");
    expect(await readCursorStart(kv)).toEqual({ kind: "none" });
  });

  it("ignores a malformed v2 entry", async () => {
    await kv.setItem(CURSOR_KEY, "not an object");
    expect(await readCursorStart(kv)).toEqual({ kind: "none" });
  });
});

describe("createCursorWriter", () => {
  it("coalesces notes and persists the newest on flush", async () => {
    const w = createCursorWriter(kv, { debounceMs: 10_000 });
    w.note(10, "t1");
    w.note(12, "t2");
    w.note(11, "stale");
    expect(await kv.getItem(CURSOR_KEY)).toBeNull();
    await w.flush();
    expect(await kv.getItem(CURSOR_KEY)).toEqual({ seq: 12, time: "t2" });
    expect(await kv.getItem(LEGACY_CURSOR_KEY)).toBeNull();
  });

  it("persists on the debounce timer without a flush", async () => {
    const w = createCursorWriter(kv, { debounceMs: 5 });
    w.note(7, "t");
    await new Promise((r) => setTimeout(r, 30));
    expect(await kv.getItem(CURSOR_KEY)).toEqual({ seq: 7, time: "t" });
  });

  it("flush with nothing noted writes nothing", async () => {
    const w = createCursorWriter(kv);
    await w.flush();
    expect(await kv.getItem(CURSOR_KEY)).toBeNull();
  });
});
