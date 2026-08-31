/**
 * Ingester worker — runs the Jetstream firehose + backfill processing
 * in a separate thread to keep the main HTTP thread responsive.
 *
 * Communicates back to the main thread via postMessage for wide-event logging.
 */
import { createIngester } from "../bsky/ingester";
import { isIngesterMetric, registry } from "../metrics";
import { openIngesterDeps } from "./ingesterDeps";

const { db, kv, serviceAccountAgent } = await openIngesterDeps();

const ingester = createIngester(
  db,
  kv,
  serviceAccountAgent,
  (wideEvent) => {
    postMessage({ type: "wideEvent", payload: wideEvent });
  },
  {
    onStatus: (status) => {
      postMessage({ type: "status", payload: status });
    },
  },
);

ingester.start();
postMessage({ type: "ready" });

// This thread's registry is the only one that sees ingester metrics.
setInterval(() => {
  postMessage({ type: "metrics", payload: registry.format(isIngesterMetric) });
}, 15_000);
