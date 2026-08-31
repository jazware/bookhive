import { afterEach, describe, expect, it } from "bun:test";

import {
  formatMetrics,
  ingesterCursorSeq,
  isIngesterMetric,
  registry,
  setIngesterMetricsSnapshot,
} from "./metrics";

describe("ingester metrics across the worker boundary", () => {
  afterEach(() => setIngesterMetricsSnapshot(""));

  it("serves the worker's snapshot instead of the main thread's always-zero copies", () => {
    // What the worker thread posts: only its ingester series.
    ingesterCursorSeq.set(42);
    const fromWorker = registry.format(isIngesterMetric);
    expect(fromWorker).toContain("bookhive_ingester_cursor_seq 42");
    expect(fromWorker).not.toContain("bookhive_active_operations");

    // The main thread never saw that set(), so without the snapshot it would lie.
    ingesterCursorSeq.set(0);
    setIngesterMetricsSnapshot(fromWorker);
    const served = formatMetrics();
    expect(served).toContain("bookhive_ingester_cursor_seq 42");
    expect(served.match(/^bookhive_ingester_cursor_seq /gm)).toHaveLength(1);
    expect(served).toContain("bookhive_active_operations");
  });
});
