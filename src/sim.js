import { createWorld } from "./world.js";

function line(title) {
  console.log(`\n== ${title} ==`);
}

const world = createWorld({
  shardIds: ["s1", "s2", "s3", "s4"],
  workerCount: 3,
  ttlMs: 4000,
  heartbeatMs: 1000,
  rateLimitPerSecond: 64,
});

world.start();
world.clock.advance(world.clock.nowMs + 300);

for (let i = 0; i < 40; i += 1) {
  world.enqueue(world.shardIds[i % world.shardIds.length]);
}
world.clock.advance(world.clock.nowMs + 3000);

line("初始所有权");
for (const shardId of world.shardIds) {
  const lease = world.store.get(shardId);
  console.log(`${shardId} -> ${lease.ownerId} epoch=${lease.epoch}`);
}

const victimLease = world.store.get("s1");
const victim = world.workers.get(victimLease.ownerId);
const failAt = world.clock.nowMs;
line("故障注入");
console.log(`t=${failAt}ms 分区 ${victim.id} <-> store，s1 epoch=${victimLease.epoch}`);
world.network.partition(victim.id, world.store.id);

const failoverMs = world.failoverTimeMs("s1", failAt, victimLease.epoch);
const newLease = world.store.get("s1");
console.log(`t=${world.clock.nowMs}ms 新 owner=${newLease.ownerId} epoch=${newLease.epoch}`);
console.log(`收敛耗时=${failoverMs}ms（上限 15000ms）`);

line("延迟心跳验证");
world.network.heal(victim.id, world.store.id);
world.clock.advance(world.clock.nowMs + 2000);
const afterHeal = world.store.get("s1");
console.log(`恢复链路后所有权仍为 ${afterHeal.ownerId} epoch=${afterHeal.epoch}`);
console.log(`旧节点被 fence 次数=${victim.metrics.selfFenced}，心跳被拒=${victim.metrics.heartbeatsRejected}`);

world.clock.advance(world.clock.nowMs + 6000);

line("任务与副作用结果");
const states = world.ledger.states();
console.log(`任务状态=${JSON.stringify(states)}`);
console.log(`副作用记录数=${world.gateway.effects.size}，重复拒绝=${world.gateway.duplicateRejected}，旧 epoch 拒绝=${world.gateway.staleEpochRejected}`);

line("资源占用");
const stateBytes = world.store.stateBytes() + world.ledger.stateBytes()
  + world.gateway.stateBytes()
  + [...world.workers.values()].reduce((sum, worker) => sum + worker.localStateBytes(), 0);
const elapsedSec = world.clock.nowMs / 1000;
console.log(`状态内存=${stateBytes}B（硬上限 ${world.shardIds.length * 8192}B）`);
console.log(`控制请求=${world.store.requestCount}，平均=${(world.store.requestCount / elapsedSec).toFixed(2)} rps，峰值秒桶=${world.store.peakBucketCount}`);

line("结论");
const ok = failoverMs <= 15000
  && afterHeal.ownerId === newLease.ownerId
  && states.PENDING === 0
  && states.RUNNING === 0
  && world.gateway.duplicateRejected === 0
  && stateBytes <= world.shardIds.length * 8192;
console.log(ok ? "全部不变量满足" : "存在违反不变量的情况");
