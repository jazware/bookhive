/**
 * DB + KV connections for an ingester process. The worker thread and
 * `scripts/ingest.ts` both use this: `DatabaseSync` cannot cross threads, so
 * each opens its own.
 */
import { createStorage } from "unstorage";
import lruCacheDriver from "unstorage/drivers/lru-cache";
import { createDb } from "../db";
import { env } from "../env";
import sqliteKv, { createSharedKvDb } from "../sqlite-kv";
import { createServiceAccountAgent } from "../utils/catalogBookService";

export async function openIngesterDeps() {
  const { db } = createDb(env.DB_PATH);

  const { db: kvDb } = createSharedKvDb(env.KV_DB_PATH);
  const kv = createStorage({
    driver: sqliteKv({ table: "kv", db: kvDb }),
  });

  if (env.isProd) {
    kv.mount("search:", lruCacheDriver({ max: 1000 }));
  }
  kv.mount("profile:", sqliteKv({ table: "profile", db: kvDb }));
  kv.mount("identity:", sqliteKv({ table: "identity", db: kvDb }));
  kv.mount("follows_sync:", sqliteKv({ table: "follows_sync", db: kvDb }));
  // Shared with the HTTP worker processes so locks are visible across the fleet.
  kv.mount("book_lock:", sqliteKv({ table: "book_lock", db: kvDb }));

  const serviceAccountAgent =
    env.BOOKHIVE_SERVICE_HANDLE && env.BOOKHIVE_APP_PASSWORD
      ? await createServiceAccountAgent(env.BOOKHIVE_SERVICE_HANDLE, env.BOOKHIVE_APP_PASSWORD)
      : null;

  return { db, kv, serviceAccountAgent };
}
