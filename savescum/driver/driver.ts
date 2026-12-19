import * as sdk from "@jakubsokolowski/savescum";

const CHROMA_URL = (process.env.CHROMA_URL ?? "http://chroma:8000").replace(/\/+$/, "");
const BASE = "/api/v2/tenants/default_tenant/databases/default_database";
const WORKER_COUNT = 3;

interface ApiResp {
  ok: boolean;
  status: number;
  json: Record<string, unknown> | null;
}

async function req(
  method: string,
  path: string,
  body?: unknown,
  timeoutMs = 1500
): Promise<ApiResp> {
  try {
    const res = await fetch(`${CHROMA_URL}${path}`, {
      method,
      headers: body !== undefined ? { "content-type": "application/json" } : undefined,
      body: body !== undefined ? JSON.stringify(body) : undefined,
      signal: AbortSignal.timeout(timeoutMs),
    });
    const text = await res.text();
    let json: Record<string, unknown> | null = null;
    if (text.length > 0) {
      try {
        json = JSON.parse(text) as Record<string, unknown>;
      } catch {
        // Truncated HTTP body mid-kill/power_loss is a transport failure
        return { ok: false, status: 0, json: null };
      }
    }
    return { ok: true, status: res.status, json };
  } catch {
    return { ok: false, status: 0, json: null };
  }
}

function makeVec(seed: number): number[] {
  const raw = [
    ((seed * 17) % 101) / 100 + 0.05,
    ((seed * 31) % 97) / 100 + 0.05,
    ((seed * 47) % 89) / 100 + 0.05,
    ((seed * 61) % 83) / 100 + 0.05,
    ((seed * 73) % 79) / 100 + 0.05,
    ((seed * 89) % 71) / 100 + 0.05,
    ((seed * 97) % 67) / 100 + 0.05,
    ((seed * 103) % 61) / 100 + 0.05,
  ];
  const norm = Math.sqrt(raw.reduce((acc, x) => acc + x * x, 0));
  return raw.map((x) => Number((x / norm).toFixed(6)));
}

async function waitForReady(): Promise<void> {
  console.log(`driver: waiting for Chroma at ${CHROMA_URL}`);
  for (let attempt = 1; attempt <= 300; attempt++) {
    const r = await req("GET", "/api/v2/heartbeat", undefined, 500);
    if (r.ok && r.status === 200) {
      console.log(`driver: Chroma healthy attempt=${attempt}`);
      return;
    }
    await Bun.sleep(100);
  }
  throw new Error("timed out waiting for Chroma");
}

async function initCollection(): Promise<string> {
  for (let attempt = 1; attempt <= 60; attempt++) {
    const r = await req(
      "POST",
      `${BASE}/collections`,
      {
        name: "hunt_col",
        get_or_create: true,
        configuration: {
          hnsw: {
            space: "cosine",
            sync_threshold: 16,
            batch_size: 16,
          },
        },
      },
      2000
    );
    if (r.ok && (r.status === 200 || r.status === 201) && r.json?.id) {
      const colId = String(r.json.id);
      console.log(`driver: collection hunt_col ready id=${colId} attempt=${attempt}`);
      return colId;
    }
    await Bun.sleep(100);
  }
  throw new Error("failed to create Chroma collection");
}

await waitForReady();
const COL_ID = await initCollection();
const prepared = await sdk.prepareWorkload({ defaultEngine: "swarm" });
sdk.setupComplete();
await sdk.flush();
console.log(`driver: setup_complete sent, starting Chroma ${prepared.engine} workload`);

// Confirmed append-only records
const ackedRecords = new Map<string, { tag: string; doc: string; vec: number[] }>();
let nextRecSeq = 1;

// Clean per-worker monotonic records
interface MonoTracker {
  id: string;
  ackedVer: number;
  nextVer: number;
  clean: boolean;
}
let nextMonoSeq = 1;
const workerMono: MonoTracker[] = Array.from({ length: WORKER_COUNT + 1 }, () => ({
  id: `mono_${nextMonoSeq++}`,
  ackedVer: 0,
  nextVer: 0,
  clean: true,
}));
const allAckedMono = new Map<string, { ackedVer: number; clean: boolean }>();

// Clean create-once, delete-once slots
let nextSlotSeq = 1;
const liveSlots: Array<{ id: string; tag: string; vec: number[] }> = [];
const deletedSlots = new Map<string, { tag: string; vec: number[] }>();

async function opAdd(workerId: number): Promise<void> {
  const batchSize = sdk.randomInt(4) + 1;
  const ids: string[] = [];
  const embeddings: number[][] = [];
  const metadatas: Array<Record<string, unknown>> = [];
  const documents: string[] = [];
  const entries: Array<{ id: string; tag: string; doc: string; vec: number[] }> = [];

  for (let i = 0; i < batchSize; i++) {
    const seq = nextRecSeq++;
    const id = `rec_${seq}`;
    const tag = `t_${seq}_w${workerId}_${sdk.randomU32().toString(16)}`;
    const doc = `doc_${seq}_${tag}_` + "payload ".repeat(20 + sdk.randomInt(40));
    const vec = makeVec(seq);
    ids.push(id);
    embeddings.push(vec);
    metadatas.push({ kind: "append", seq, tag });
    documents.push(doc);
    entries.push({ id, tag, doc, vec });
  }

  const r = await req(
    "POST",
    `${BASE}/collections/${COL_ID}/add`,
    { ids, embeddings, metadatas, documents },
    1500
  );
  if (r.ok && (r.status === 200 || r.status === 201)) {
    for (const e of entries) {
      ackedRecords.set(e.id, { tag: e.tag, doc: e.doc, vec: e.vec });
    }
    sdk.reachable("add_acked");
    sdk.explore("acked_count", String(Math.min(50, ackedRecords.size)));
  } else {
    sdk.reachable("add_failed");
  }
}

async function opMonoUpsert(workerId: number): Promise<void> {
  const tracker = workerMono[workerId];
  const nextVer = tracker.nextVer + 1;
  tracker.nextVer = nextVer;
  const tag = `m_${tracker.id}_v${nextVer}`;
  const r = await req(
    "POST",
    `${BASE}/collections/${COL_ID}/upsert`,
    {
      ids: [tracker.id],
      embeddings: [makeVec(10000 + nextVer + workerId * 13)],
      metadatas: [{ kind: "mono", ver: nextVer, tag }],
      documents: [`${tag} monotonic`],
    },
    1500
  );
  if (r.ok && (r.status === 200 || r.status === 201)) {
    tracker.ackedVer = nextVer;
    allAckedMono.set(tracker.id, { ackedVer: nextVer, clean: tracker.clean });
    sdk.reachable("mono_upsert_acked");
    sdk.explore("mono_ver", String(Math.min(20, nextVer)));
  } else {
    const existing = allAckedMono.get(tracker.id);
    if (existing) existing.clean = false;
    workerMono[workerId] = {
      id: `mono_${nextMonoSeq++}`,
      ackedVer: 0,
      nextVer: 0,
      clean: true,
    };
    sdk.reachable("mono_upsert_failed");
  }
}

async function opSlotLifecycle(): Promise<void> {
  const shouldDelete = liveSlots.length > 0 && sdk.randomInt(2) === 0;
  if (!shouldDelete) {
    const seq = nextSlotSeq++;
    const id = `slot_${seq}`;
    const tag = `s_${seq}_${sdk.randomU32().toString(16)}`;
    const vec = makeVec(50000 + seq);
    const r = await req(
      "POST",
      `${BASE}/collections/${COL_ID}/add`,
      {
        ids: [id],
        embeddings: [vec],
        metadatas: [{ kind: "slot", tag }],
        documents: [`slot ${tag}`],
      },
      1500
    );
    if (r.ok && (r.status === 200 || r.status === 201)) {
      liveSlots.push({ id, tag, vec });
      sdk.reachable("slot_created");
    }
  } else {
    const idx = sdk.randomInt(liveSlots.length);
    const slot = liveSlots[idx];
    liveSlots.splice(idx, 1);
    const r = await req(
      "POST",
      `${BASE}/collections/${COL_ID}/delete`,
      { ids: [slot.id] },
      1500
    );
    if (r.ok && r.status === 200) {
      deletedSlots.set(slot.id, { tag: slot.tag, vec: slot.vec });
      sdk.reachable("slot_deleted");
    }
  }
}

async function opVerify(): Promise<void> {
  // 1. Verify acked records via direct GET AND via HNSW vector QUERY
  if (ackedRecords.size > 0) {
    const ids = Array.from(ackedRecords.keys());
    const id = ids[sdk.randomInt(ids.length)];
    const exp = ackedRecords.get(id)!;

    const g = await req(
      "POST",
      `${BASE}/collections/${COL_ID}/get`,
      { ids: [id], include: ["metadatas", "documents"] },
      1200
    );
    if (g.ok && g.status === 200 && g.json) {
      const gotIds = (g.json.ids as string[] | undefined) ?? [];
      const gotMetas = (g.json.metadatas as Array<Record<string, unknown> | null> | undefined) ?? [];
      const gotDocs = (g.json.documents as Array<string | null> | undefined) ?? [];
      const idx = gotIds.indexOf(id);
      const exists = idx !== -1;
      sdk.always("chroma_acked_record_durable", exists, `id=${id}_got=${gotIds.length}`);
      if (!exists) {
        console.error(`DEFECT chroma_acked_record_durable id=${id} missing from GET!`);
        await sdk.flush();
      } else {
        const intact = gotMetas[idx]?.tag === exp.tag && gotDocs[idx] === exp.doc;
        sdk.always("chroma_record_data_intact", intact, `id=${id}_gotTag=${gotMetas[idx]?.tag}`);
        if (!intact) {
          console.error(
            `DEFECT chroma_record_data_intact id=${id} gotTag=${gotMetas[idx]?.tag} expTag=${exp.tag}`
          );
          await sdk.flush();
        }
      }
    }

    const q = await req(
      "POST",
      `${BASE}/collections/${COL_ID}/query`,
      {
        query_embeddings: [exp.vec],
        n_results: 5,
        where: { tag: exp.tag },
        include: ["metadatas"],
      },
      1200
    );
    if (q.ok && q.status === 200 && q.json) {
      const qIds = ((q.json.ids as string[][] | undefined)?.[0]) ?? [];
      const found = qIds.includes(id);
      sdk.always("chroma_hnsw_matches_store", found, `id=${id}_tag=${exp.tag}_hits=${qIds.length}`);
      if (!found) {
        console.error(`DEFECT chroma_hnsw_matches_store id=${id} missing from HNSW query!`);
        await sdk.flush();
      } else {
        sdk.reachable("hnsw_verified");
      }
    }
  }

  // 2. Verify clean monotonic records
  if (allAckedMono.size > 0) {
    const ids = Array.from(allAckedMono.keys());
    const id = ids[sdk.randomInt(ids.length)];
    const exp = allAckedMono.get(id)!;
    const g = await req(
      "POST",
      `${BASE}/collections/${COL_ID}/get`,
      { ids: [id], include: ["metadatas"] },
      1200
    );
    if (g.ok && g.status === 200 && g.json) {
      const gotIds = (g.json.ids as string[] | undefined) ?? [];
      const gotMetas = (g.json.metadatas as Array<Record<string, unknown> | null> | undefined) ?? [];
      const idx = gotIds.indexOf(id);
      const exists = idx !== -1;
      sdk.always("chroma_mono_never_vanishes", exists, `id=${id}`);
      if (!exists) {
        console.error(`DEFECT chroma_mono_never_vanishes id=${id} vanished!`);
        await sdk.flush();
      } else if (exp.clean) {
        const gotVer = Number(gotMetas[idx]?.ver ?? 0);
        const ok = gotVer >= exp.ackedVer;
        sdk.always("chroma_mono_no_rollback", ok, `id=${id}_got=${gotVer}_exp=${exp.ackedVer}`);
        if (!ok) {
          console.error(`DEFECT chroma_mono_no_rollback id=${id} got=${gotVer} < acked=${exp.ackedVer}`);
          await sdk.flush();
        }
      }
    }
  }

  // 3. Verify deleted clean slots never resurrect
  if (deletedSlots.size > 0) {
    const ids = Array.from(deletedSlots.keys());
    const id = ids[sdk.randomInt(ids.length)];
    const exp = deletedSlots.get(id)!;
    const g = await req(
      "POST",
      `${BASE}/collections/${COL_ID}/get`,
      { ids: [id], include: ["metadatas"] },
      1200
    );
    if (g.ok && g.status === 200 && g.json) {
      const gotIds = (g.json.ids as string[] | undefined) ?? [];
      const ok = !gotIds.includes(id);
      sdk.always("chroma_delete_stays_deleted", ok, `id=${id}`);
      if (!ok) {
        console.error(`DEFECT chroma_delete_stays_deleted id=${id} resurrected in GET!`);
        await sdk.flush();
      }
    }
    const q = await req(
      "POST",
      `${BASE}/collections/${COL_ID}/query`,
      {
        query_embeddings: [exp.vec],
        n_results: 5,
        where: { tag: exp.tag },
        include: ["metadatas"],
      },
      1200
    );
    if (q.ok && q.status === 200 && q.json) {
      const qIds = ((q.json.ids as string[][] | undefined)?.[0]) ?? [];
      const ok = !qIds.includes(id);
      sdk.always("chroma_deleted_not_in_hnsw", ok, `id=${id}`);
      if (!ok) {
        console.error(`DEFECT chroma_deleted_not_in_hnsw id=${id} resurrected in HNSW query!`);
        await sdk.flush();
      }
    }
  }
}

const WORKLOAD_FEATURES = ["add_records", "mono_upsert", "slot_lifecycle"] as const;
type WorkloadFeature = (typeof WORKLOAD_FEATURES)[number];

async function workerLoop(
  workerId: number,
  enabled: Record<WorkloadFeature, boolean>
): Promise<void> {
  while (true) {
    const weighted: Array<readonly [number, () => Promise<void>]> = [];
    if (enabled.add_records) weighted.push([36, () => opAdd(workerId)]);
    if (enabled.mono_upsert) weighted.push([22, () => opMonoUpsert(workerId)]);
    if (enabled.slot_lifecycle) weighted.push([18, () => opSlotLifecycle()]);
    weighted.push([24, () => opVerify()]);
    const action = sdk.drawWeighted(weighted);
    await action();
    await Bun.sleep(sdk.randomInt(12) + 4);
  }
}

if (prepared.engine === "legacy") {
  sdk.explore("workload_engine", "legacy");
  const allOn: Record<WorkloadFeature, boolean> = {
    add_records: true,
    mono_upsert: true,
    slot_lifecycle: true,
  };
  await Promise.all(
    Array.from({ length: WORKER_COUNT }, (_, i) => workerLoop(i + 1, allOn))
  );
} else if (prepared.engine === "swarm") {
  sdk.explore("workload_engine", "swarm");
  const features = sdk.swarmFeatures(WORKLOAD_FEATURES, {
    minActive: 1,
    allOnProbability: 0.15,
  });
  await Promise.all(
    Array.from({ length: WORKER_COUNT }, (_, i) => workerLoop(i + 1, features))
  );
} else {
  await sdk.runWorkload({
    prepared,
    stepCount: 1000,
    initialState: () => ({ step: 0 }),
    rules: {
      add_records: {
        weight: 3,
        apply: async (ctx, s) => {
          const w = ctx.drawInt(1, WORKER_COUNT);
          await opAdd(w);
          s.step += 1;
        },
      },
      mono_upsert: {
        weight: 2,
        apply: async (ctx, s) => {
          const w = ctx.drawInt(1, WORKER_COUNT);
          await opMonoUpsert(w);
          s.step += 1;
        },
      },
      slot_lifecycle: {
        weight: 2,
        apply: async (_ctx, s) => {
          await opSlotLifecycle();
          s.step += 1;
        },
      },
    },
    invariants: {
      verify: {
        pauseFaults: true,
        check: async () => {
          await opVerify();
        },
      },
    },
  });
}
