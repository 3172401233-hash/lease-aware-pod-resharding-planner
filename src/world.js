import { SimClock } from "./clock.js";
import { Network } from "./network.js";
import { FencedLeaseStore } from "./lease-store.js";
import { TaskLedger } from "./task-ledger.js";
import { FencedEffectGateway } from "./effect-gateway.js";
import { Worker } from "./worker.js";
import { Coordinator } from "./coordinator.js";

export function createWorld(opts = {}) {
  const clock = new SimClock();
  const network = new Network(clock, opts.latencyMs ?? 20, opts.jitterMs ?? 0);
  const store = new FencedLeaseStore(clock, {
    ttlMs: opts.ttlMs ?? 4000,
    rateLimitPerSecond: opts.rateLimitPerSecond ?? 1000,
  });
  const ledger = new TaskLedger(clock);
  const gateway = new FencedEffectGateway();
  network.register(store);
  network.register(ledger);
  network.register(gateway);

  const workers = new Map();
  for (let i = 0; i < (opts.workerCount ?? 3); i += 1) {
    const worker = new Worker(
      `worker-${i + 1}`,
      clock,
      network,
      store,
      ledger,
      gateway,
      { heartbeatMs: opts.heartbeatMs ?? 1000 },
    );
    workers.set(worker.id, worker);
    network.register(worker);
  }

  const coordinator = new Coordinator("coordinator", clock, network, store, workers);
  network.register(coordinator);

  store.watch((event) => {
    if (event.type === "expired") {
      coordinator.reassign(event.shardId);
      ledger.bumpEpoch(event.shardId, event.epoch);
      gateway.bumpEpoch(event.shardId, event.epoch);
    } else if (event.type === "lease") {
      ledger.bumpEpoch(event.shardId, event.epoch);
      gateway.bumpEpoch(event.shardId, event.epoch);
    }
    for (const worker of workers.values()) worker.onFenced(event);
  });

  const shardIds = opts.shardIds ?? ["s1", "s2", "s3", "s4"];
  let taskSeq = 0;
  const enqueue = (shardId) => {
    taskSeq += 1;
    const taskId = `t${String(taskSeq).padStart(4, "0")}`;
    ledger.enqueue({ taskId, shardId, payload: { n: taskSeq } });
    const lease = store.get(shardId);
    if (lease?.ownerId) workers.get(lease.ownerId)?.notify(shardId);
    return taskId;
  };

  const start = () => {
    for (const worker of workers.values()) worker.start();
    coordinator.start(shardIds);
  };

  const ownerOf = (shardId) => store.get(shardId)?.ownerId ?? null;

  const failoverTimeMs = (shardId, failAt, fromEpoch) => {
    const startEpoch = fromEpoch ?? (store.get(shardId) ? store.get(shardId).epoch : 0);
    if (startEpoch === 0) return Number.POSITIVE_INFINITY;
    let elapsed = 0;
    while (elapsed <= 30000) {
      clock.advance(clock.nowMs + 100);
      elapsed = clock.nowMs - failAt;
      const lease = store.get(shardId);
      if (lease && lease.ownerId && lease.epoch > startEpoch) {
        return elapsed;
      }
    }
    return Number.POSITIVE_INFINITY;
  };

  return {
    clock,
    network,
    store,
    ledger,
    gateway,
    workers,
    coordinator,
    shardIds,
    enqueue,
    start,
    ownerOf,
    failoverTimeMs,
  };
}
