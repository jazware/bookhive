/**
 * Run the ingester in the foreground, without the web server. For local dev:
 * a fresh DB backfills the whole network from the Jetstream archive, then
 * tails live. `bun run ingest:backfill` forces the archive from the start.
 */
import { createIngester } from "../src/bsky/ingester";
import { getNetworkBackfillProgress } from "../src/bsky/networkBackfill";
import { env } from "../src/env";
import { migrateToLatest } from "../src/db";
import { openIngesterDeps } from "../src/workers/ingesterDeps";

if (env.DB_PATH === ":memory:" || env.KV_DB_PATH === ":memory:") {
  console.error(
    "DB_PATH and KV_DB_PATH must be files (copy .env.template to .env): an in-memory DB is private to this process, so nothing ingested here would be visible to the web server.",
  );
  process.exit(1);
}

const { db, kv, serviceAccountAgent } = await openIngesterDeps();
// The web server normally migrates; a standalone ingester may run first.
await migrateToLatest(db);

const log = (o: Record<string, unknown>) => console.log(JSON.stringify(o));
let lastProgressLog = 0;

const ingester = createIngester(
  db,
  kv,
  serviceAccountAgent,
  (wideEvent) => {
    // Per-event wide events are too loud for a terminal; keep the interesting ones.
    if (wideEvent["outcome"] === "success" || wideEvent["outcome"] === "skipped") return;
    log(wideEvent);
  },
  {
    onStatus: (status) => {
      log({ msg: "ingester_status", ...status });
    },
  },
);

const progressTimer = setInterval(async () => {
  const p = await getNetworkBackfillProgress(kv);
  if (p.status !== "running") return;
  const now = Date.now();
  if (now - lastProgressLog < 5_000) return;
  lastProgressLog = now;
  log({
    msg: "backfill_progress",
    phase: p.phase,
    seq: p.seq,
    events: p.events,
    catalogBooks: p.catalogBooks,
    skippedUncatalogued: p.skippedUncatalogued,
    downloadedMB: Math.round(p.downloadedBytes / 1e5) / 10,
    elapsedSec: p.startedAt ? Math.round((now - Date.parse(p.startedAt)) / 1000) : null,
  });
}, 5_000);

const shutdown = async () => {
  clearInterval(progressTimer);
  await ingester.destroy();
  process.exit(0);
};
process.on("SIGINT", () => void shutdown());
process.on("SIGTERM", () => void shutdown());

ingester.start();
log({
  msg: "ingester started",
  db: env.DB_PATH,
  jetstream: env.JETSTREAM_URL,
  backfill: env.JETSTREAM_BACKFILL,
});
