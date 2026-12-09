import test from "node:test";
import assert from "node:assert/strict";
import { createWorld } from "../src/world.js";

test("控制请求速率和状态内存都在硬上限内", () => {
  const shardCount = 4;
  const rateLimitPerSecond = 64;
  const world = createWorld({
    shardIds: Array.from({ length: shardCount }, (_, i) => `s${i + 1}`),
    workerCount: 3,
    rateLimitPerSecond,
  });
  world.start();
  const { clock, store, ledger, gateway, workers } = world;

  for (let i = 0; i < 40; i += 1) {
    const shardId = world.shardIds[i % shardCount];
    world.enqueue(shardId);
  }

  clock.advance(clock.nowMs + 20000);
  const victim = store.get("s1");
  world.network.fail(victim.ownerId);
  clock.advance(clock.nowMs + 8000);
  world.network.recover(victim.ownerId);
  clock.advance(clock.nowMs + 20000);

  const elapsedSec = clock.nowMs / 1000;
  const observedRps = store.requestCount / elapsedSec;
  assert.ok(observedRps <= rateLimitPerSecond, `observed average ${observedRps} rps`);
  const steadyPeak = shardCount * 4;
  assert.ok(store.peakBucketCount <= rateLimitPerSecond,
    `peak ${store.peakBucketCount} rps exceeds cap ${rateLimitPerSecond}`);
  assert.ok(observedRps <= steadyPeak + 2,
    `steady-state average ${observedRps} rps exceeds heartbeat budget`);
  assert.equal(store.rejectedByRate, 0);

  const shardMemoryCap = shardCount * 8192;
  const totalState = store.stateBytes() + ledger.stateBytes() + gateway.stateBytes()
    + [...workers.values()].reduce((sum, worker) => sum + worker.localStateBytes(), 0);
  assert.ok(totalState <= shardMemoryCap, `state ${totalState} bytes`);
});

test("单个分片重排期间，未受影响分片吞吐保持基线 90% 以上", () => {
  const world = createWorld({ shardIds: ["s1", "s2", "s3", "s4"], workerCount: 3 });
  world.start();
  world.clock.advance(200);
  const { ledger, store, clock, network } = world;

  const measure = (durationMs, injectAt) => {
    const start = clock.nowMs;
    const startCommitted = ledger.states().COMMITTED;
    let injected = false;
    while (clock.nowMs < start + durationMs) {
      for (const shardId of world.shardIds) world.enqueue(shardId);
      clock.advance(clock.nowMs + 250);
      if (!injected && clock.nowMs >= start + injectAt) {
        const lease = store.get("s1");
        network.fail(lease.ownerId);
        injected = true;
      }
    }
    return ledger.states().COMMITTED - startCommitted;
  };

  const baseline = measure(10000, Number.POSITIVE_INFINITY);
  const baselineS2 = baseline / 4;

  const s2Before = [...ledger.tasks.values()]
    .filter((task) => task.shardId === "s2" && task.status === "COMMITTED").length;
  measure(10000, 1000);
  const s2After = [...ledger.tasks.values()]
    .filter((task) => task.shardId === "s2" && task.status === "COMMITTED").length;
  const s2During = s2After - s2Before;

  assert.ok(s2During >= baselineS2 * 0.9,
    `s2 throughput ${s2During} vs baseline ${baselineS2}`);
});
