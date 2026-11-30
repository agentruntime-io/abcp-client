// `listKeyspaces` (spec/09 §9.11, experimental) through the real transport against the real Go server (V101 N-F1): the switch off and on
// (`experimental_features`, [XKS-1]), the callers ([XKS-2]), the filters ([XKS-3]), what the caller may read ([XKS-4]), the lifecycle ([XKS-5])
// and the pages ([XKS-6]). Two servers, one for each setting of the switch, shared by the cases of their `describe`; the memory store only.

import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { create } from "@bufbuild/protobuf";
import { timestampMs } from "@bufbuild/protobuf/wkt";
import { RpcError } from "../../src/engine/index.js";
import { AdminService, ArchiveKeyspaceRequestSchema, DeleteKeyspaceRequestSchema } from "../../src/gen/abcp/v2/admin_pb.js";
import { ListKeyspacesRequestSchema, type ListKeyspacesRequest, type ListedKeyspace } from "../../src/gen/abcp/v2/sync_pb.js";
import { KeyspaceLifecycle } from "../../src/gen/abcp/v2/types_pb.js";
import { Env, type TestClient } from "./harness/env.js";
import { goAvailable, SKIP_REASON } from "./harness/server.js";

if (!goAvailable) console.warn(`[integration] ${SKIP_REASON}`);

const FEATURE = "x-list-keyspaces.v1";
const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));

const req = (o: Partial<Pick<ListKeyspacesRequest, "kind" | "keyspacePattern" | "includeArchived" | "pageToken" | "pageSize">> = {}): ListKeyspacesRequest => create(ListKeyspacesRequestSchema, o);
const ids = (ks: readonly ListedKeyspace[]): string[] => ks.map((k) => k.keyspaceId);

/** Creates the keyspaces one after the other, a few milliseconds apart: the creation order is then the listing order ([XKS-6]). */
async function createAll(c: TestClient, spec: readonly (readonly [string, string])[]): Promise<void> {
  for (const [id, kind] of spec) {
    expect((await c.engine.createKeyspace(id, kind)).created).toBe(true);
    await sleep(5);
  }
}

describe.skipIf(!goAvailable)("ListKeyspaces against the Go server, the switch off (no experimental_features)", () => {
  let env: Env;
  beforeAll(async () => {
    env = await Env.start();
  }, 180_000);
  afterAll(async () => {
    await env?.close();
  });

  it("15 [COMPAT-28] [XKS-1]: ServerInfo.features does not name the feature, and ListKeyspaces answers Unimplemented", async () => {
    const svc = env.serviceToken({ sub: "relay", grants: [{ ks: "acme/**", actions: ["read"] }] });
    expect(await env.serverFeatures(svc)).not.toContain(FEATURE);
    const c = await env.client({ sub: "relay", start: false, token: svc });
    const err = await (c.net as NonNullable<typeof c.net>).transport.listKeyspaces(req()).then(
      () => undefined,
      (e: unknown) => e,
    );
    expect(err).toBeInstanceOf(RpcError);
    expect(err).toMatchObject({ status: "Unimplemented" });
  });
});

describe.skipIf(!goAvailable)("ListKeyspaces against the Go server, the switch on", () => {
  let env: Env;
  let svc: TestClient; // a SERVICE principal: read on acme/pub/** (and write only on acme/wo/**)
  let life: TestClient; // a SERVICE principal: read on acme/life/**
  let user: TestClient; // a USER principal that reads everything it created
  const ADMIN = "root";

  // creation order: the interleaving of what `svc` may read and what it may not
  const PUB: readonly (readonly [string, string])[] = [
    ["acme/pub/k1", "team"],
    ["acme/priv/p1", "team"],
    ["acme/pub/k2", "room"],
    ["globex/g1", "team"],
    ["acme/wo/w1", "team"],
    ["acme/pub/k3", "team"],
    ["acme/priv/p2", "room"],
    ["acme/pub/k4", "room"],
    ["acme/pub/k5", "team"],
    ["acme/pub/k6", "team"],
    ["acme/pub/k7", "room"],
  ];
  const READABLE = ["acme/pub/k1", "acme/pub/k2", "acme/pub/k3", "acme/pub/k4", "acme/pub/k5", "acme/pub/k6", "acme/pub/k7"];
  const LIFE: readonly (readonly [string, string])[] = [
    ["acme/life/live", "team"],
    ["acme/life/arch", "room"],
    ["acme/life/del", "team"],
    ["acme/life/room2", "room"],
  ];

  beforeAll(async () => {
    env = await Env.start({ config: { experimental_features: [FEATURE] } });
    const creator = await env.client({
      sub: "creator",
      grants: [
        { ks: "acme/**", actions: ["read", "write:*", "keyspace:create"] },
        { ks: "globex/**", actions: ["read", "write:*", "keyspace:create"] },
      ],
    });
    await createAll(creator, PUB);
    await createAll(creator, LIFE);
    // the service principals: the engine is not started, the transport carries the token of the principal (a TokenStore reads it for each call)
    svc = await env.client({ sub: "relay", start: false, token: env.serviceToken({ sub: "relay", grants: [{ ks: "acme/pub/**", actions: ["read"] }, { ks: "acme/wo/**", actions: ["write:*"] }] }) });
    life = await env.client({ sub: "lifer", start: false, token: env.serviceToken({ sub: "lifer", grants: [{ ks: "acme/life/**", actions: ["read"] }] }) });
    user = await env.client({ sub: "ana", start: false, grants: [{ ks: "acme/**", actions: ["read"] }] });
  }, 180_000);
  afterAll(async () => {
    await env?.close();
  });

  const list = (c: TestClient, r: ListKeyspacesRequest) => (c.net as NonNullable<typeof c.net>).transport.listKeyspaces(r);
  /** Every page of a listing, followed by the token until it is empty (a page may end early, [XKS-6]); the pages' sizes are checked against the bound. */
  async function all(c: TestClient, r: ListKeyspacesRequest): Promise<{ entries: ListedKeyspace[]; pages: number; sizes: number[] }> {
    const entries: ListedKeyspace[] = [];
    const sizes: number[] = [];
    let token = "";
    for (let i = 0; i < 100; i++) {
      const page = await list(c, create(ListKeyspacesRequestSchema, { ...r, pageToken: token }));
      entries.push(...page.keyspaces);
      sizes.push(page.keyspaces.length);
      token = page.nextPageToken;
      if (token === "") return { entries, pages: i + 1, sizes };
    }
    throw new Error("the listing did not end in 100 pages");
  }

  it("15 [COMPAT-23] [XKS-1]: ServerInfo.features names x-list-keyspaces.v1", async () => {
    expect(await env.serverFeatures(env.serviceToken({ sub: "relay" }))).toContain(FEATURE);
  });

  it("[XKS-4] [XKS-6] [XKS-9]: a service lists exactly the keyspaces it may read, in creation order, with their kind, creation time and lifecycle", async () => {
    const { entries, pages } = await all(svc, req());
    expect(pages).toBeGreaterThanOrEqual(1);
    // read on acme/pub/** only: not acme/priv/**, not globex/**, and not acme/wo/** (write is not read)
    expect(ids(entries)).toEqual(READABLE);
    expect(entries.map((k) => k.kind)).toEqual(PUB.filter(([id]) => READABLE.includes(id)).map(([, kind]) => kind));
    expect(entries.every((k) => k.lifecycle === KeyspaceLifecycle.ACTIVE)).toBe(true);
    const at = entries.map((k) => (k.createdAt === undefined ? Number.NaN : timestampMs(k.createdAt)));
    expect(at.some(Number.isNaN)).toBe(false);
    for (let i = 1; i < at.length; i++) expect(at[i]).toBeGreaterThanOrEqual(at[i - 1] as number);
    // nothing outside the grants, by id (and the other service sees its own)
    for (const k of entries) expect(k.keyspaceId.startsWith("acme/pub/")).toBe(true);
    expect(ids((await all(life, req())).entries)).toEqual(["acme/life/live", "acme/life/arch", "acme/life/del", "acme/life/room2"]);
  });

  it("[XKS-6]: with more keyspaces than page_size every keyspace comes once across the pages, and no page is larger than page_size", async () => {
    for (const size of [1, 2, 3]) {
      const { entries, sizes } = await all(svc, req({ pageSize: size }));
      expect(ids(entries)).toEqual(READABLE);
      expect(Math.max(...sizes)).toBeLessThanOrEqual(size);
      expect(sizes.length).toBeGreaterThan(READABLE.length / size - 1); // the token carried the listing over several pages
    }
    // the first page of a page size 3 has a token (more follow), and a page of the whole size has none or an empty page after it
    const first = await list(svc, req({ pageSize: 3 }));
    expect(first.keyspaces.length).toBeLessThanOrEqual(3);
    expect(first.nextPageToken).not.toBe("");
    // the pattern filter ([XKS-3]) beside the pages
    expect(ids((await all(svc, req({ keyspacePattern: "acme/pub/*", pageSize: 2 }))).entries)).toEqual(READABLE);
    expect((await all(svc, req({ keyspacePattern: "acme/priv/**" }))).entries).toEqual([]);
    // a pattern that narrows the readable set: the listing is exactly that subset, so a server that ignored the filter fails here ([XKS-3])
    expect(ids((await all(svc, req({ keyspacePattern: "acme/pub/k1" }))).entries)).toEqual(["acme/pub/k1"]);
    expect(ids((await all(svc, req({ keyspacePattern: "acme/pub/k4", pageSize: 2 }))).entries)).toEqual(["acme/pub/k4"]);
  });

  it("[XKS-3] [XKS-5]: the kind filter, include_archived, and a deleted keyspace never listed", async () => {
    const admin = env.rpc(AdminService, env.adminToken(ADMIN));
    // before: all four are active
    expect(ids((await all(life, req())).entries)).toEqual(["acme/life/live", "acme/life/arch", "acme/life/del", "acme/life/room2"]);
    await admin.archiveKeyspace(create(ArchiveKeyspaceRequestSchema, { keyspaceId: "acme/life/arch", reason: "a7 test" }));
    await admin.deleteKeyspace(create(DeleteKeyspaceRequestSchema, { keyspaceId: "acme/life/del", reason: "a7 test" }));

    // [XKS-5]: an archived keyspace only with include_archived (lifecycle ARCHIVED), a deleted one never
    const active = await all(life, req());
    expect(ids(active.entries)).toEqual(["acme/life/live", "acme/life/room2"]);
    const withArchived = await all(life, req({ includeArchived: true }));
    expect(ids(withArchived.entries)).toEqual(["acme/life/live", "acme/life/arch", "acme/life/room2"]);
    expect(withArchived.entries.find((k) => k.keyspaceId === "acme/life/arch")?.lifecycle).toBe(KeyspaceLifecycle.ARCHIVED);
    expect(withArchived.entries.find((k) => k.keyspaceId === "acme/life/live")?.lifecycle).toBe(KeyspaceLifecycle.ACTIVE);

    // [XKS-3]: the kind; a kind that no manifest declares is not an error, it lists nothing
    expect(ids((await all(life, req({ kind: "room" }))).entries)).toEqual(["acme/life/room2"]);
    expect(ids((await all(life, req({ kind: "room", includeArchived: true }))).entries)).toEqual(["acme/life/arch", "acme/life/room2"]);
    expect(ids((await all(life, req({ kind: "team" }))).entries)).toEqual(["acme/life/live"]);
    expect((await all(life, req({ kind: "ghost", includeArchived: true }))).entries).toEqual([]);
  });

  it("[XKS-2]: a USER principal gets PermissionDenied", async () => {
    const err = await list(user, req()).then(
      () => undefined,
      (e: unknown) => e,
    );
    expect(err).toBeInstanceOf(RpcError);
    expect(err).toMatchObject({ status: "PermissionDenied" });
    // judged before the form of the request ([XKS-2]): a bad kind is still PermissionDenied for a user
    await expect(list(user, req({ kind: "Not A Kind" }))).rejects.toMatchObject({ status: "PermissionDenied" });
  });
});
