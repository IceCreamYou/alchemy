import { Database } from "bun:sqlite";
import { describe, expect, it } from "bun:test";
import { createHash, randomBytes } from "node:crypto";
import { deflateSync } from "node:zlib";
import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";
import type { BlobStoreShape } from "../src/BlobStore.ts";
import { commitStagedSync, makeObjectStore, releaseStagedSync } from "../src/Store/ObjectStore.ts";
import { initRepoSchema, makeSqlClient, type SqlClient } from "../src/Store/Sql.ts";

/**
 * Two pushes that stage the same new object, against the Repo DO's
 * synchronous SQLite surface (bun:sqlite) and an in-memory blob store.
 */

const run = <A, E>(effect: Effect.Effect<A, E, any>): Promise<A> =>
  Effect.runPromise(effect as Effect.Effect<A, E, never>);

const makeSql = (): SqlClient => {
  const db = new Database(":memory:");
  const bind = (value: unknown) => (value instanceof ArrayBuffer ? new Uint8Array(value) : value);
  const raw = {
    exec: (query: string, ...bindings: Array<unknown>) => {
      const rows = db
        .query(query)
        .all(...(bindings.map(bind) as Array<never>))
        .map((row) => {
          const out = { ...(row as Record<string, unknown>) };
          for (const [key, value] of Object.entries(out))
            if (value instanceof Uint8Array)
              out[key] = value.buffer.slice(value.byteOffset, value.byteOffset + value.byteLength);
          return out;
        });
      const rowsWritten = (db.query("SELECT changes() AS c").get() as { c: number }).c;
      return { toArray: () => rows, one: () => rows[0], rowsWritten, rowsRead: rows.length };
    },
    get databaseSize() {
      return 0;
    },
  };
  let depth = 0;
  const transactionSync = <A>(body: () => A): A => {
    const name = `sp${depth++}`;
    db.run(`SAVEPOINT ${name}`);
    try {
      const out = body();
      db.run(`RELEASE ${name}`);
      return out;
    } catch (error) {
      db.run(`ROLLBACK TO ${name}`);
      db.run(`RELEASE ${name}`);
      throw error;
    } finally {
      depth--;
    }
  };
  return makeSqlClient({
    storage: { sql: { raw } },
    raw: { storage: { transactionSync } },
  } as never);
};

const makeBlobs = () => {
  const store = new Map<string, Uint8Array>();
  const body = (bytes: Uint8Array) => ({
    size: bytes.length,
    bytes: Effect.succeed(bytes),
    stream: Stream.succeed(bytes),
  });
  return {
    get: (key: string) =>
      Effect.sync(() => {
        const hit = store.get(key);
        return hit === undefined ? null : body(hit);
      }),
    put: (key: string, input: Uint8Array) => Effect.sync(() => void store.set(key, input)),
    head: (key: string) =>
      Effect.sync(() => {
        const hit = store.get(key);
        return hit === undefined ? null : { key, size: hit.length, uploaded: 0 };
      }),
    delete: (keys: string | ReadonlyArray<string>) =>
      Effect.sync(() => {
        for (const key of typeof keys === "string" ? [keys] : keys) store.delete(key);
      }),
    list: () => Stream.empty,
  } as unknown as BlobStoreShape;
};

const blobObject = (content: Uint8Array) => ({
  oid: createHash("sha1").update(`blob ${content.length}\0`).update(content).digest("hex") as never,
  type: 3 as never,
  size: content.length,
  zdata: new Uint8Array(deflateSync(content)),
});

describe("pushes staging the same new object", () => {
  it("keeps it whichever of them aborts", async () => {
    const sql = makeSql();
    await run(initRepoSchema(sql));
    const store = makeObjectStore({ sql, blobs: makeBlobs(), repoId: "repo1" });
    const small = blobObject(randomBytes(5000));
    const big = blobObject(randomBytes(1_500_000));
    const oids = [small.oid as string, big.oid as string];
    const begin = (push: string) =>
      run(
        sql.run(`INSERT INTO pushes (push_id, started_at, state) VALUES (?, 0, 'staging')`, push),
      );
    // The storage steps of the ref transaction and of `abortPush`.
    const commit = (push: string) =>
      run(
        sql.transactionSync((raw) => {
          commitStagedSync(raw, push);
          raw.exec(`UPDATE pushes SET state = 'committed' WHERE push_id = ?`, push);
        }),
      );
    const abort = (push: string) =>
      run(
        sql.transactionSync((raw) => {
          releaseStagedSync(raw, push);
          raw.exec(`DELETE FROM pushes WHERE push_id = ?`, push);
        }),
      );
    const stage = async (push: string) => {
      await run(store.insertStagedBatch(push, [small]));
      await run(store.insertStaged(push, big));
    };
    const live = async (oid: string) =>
      (
        await run(
          sql.all(
            `SELECT 1 FROM objects WHERE oid = ? AND (staged_push IS NULL OR staged_push IN (SELECT push_id FROM pushes WHERE state = 'committed'))`,
            oid,
          ),
        )
      ).length === 1;
    const present = async (oid: string) =>
      (await run(sql.all(`SELECT 1 FROM objects WHERE oid = ?`, oid))).length === 1;
    const clear = () => run(sql.run(`DELETE FROM objects`));

    // The first commits (its branch names the objects); the second loses the race and aborts.
    await begin("p1");
    await begin("p2");
    await stage("p1");
    await stage("p2");
    for (const push of ["p1", "p2"])
      for (const oid of oids)
        expect(await run(store.readPrepared(push, oid as never, 10_000_000))).toBeDefined();
    expect(await run(store.missingObjects(oids as never, "p1"))).toEqual([]);
    expect(await run(store.missingObjects(oids as never, "p2"))).toEqual([]);
    await commit("p1");
    await abort("p2");
    for (const oid of oids) expect(await live(oid)).toBe(true);
    await clear();

    // The first aborts; the second commits.
    await begin("p3");
    await begin("p4");
    await stage("p3");
    await stage("p4");
    await abort("p3");
    for (const oid of oids) expect(await present(oid)).toBe(true);
    await commit("p4");
    for (const oid of oids) expect(await live(oid)).toBe(true);
    await clear();

    // Both abort: gone, with no owner left behind.
    await begin("p5");
    await begin("p6");
    await stage("p5");
    await stage("p6");
    await abort("p6");
    await abort("p5");
    for (const oid of oids) expect(await present(oid)).toBe(false);
    expect(await run(sql.all(`SELECT * FROM staged_owners`))).toEqual([]);
  });
});
