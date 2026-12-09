import test from "node:test";
import assert from "node:assert/strict";
import { createWorld } from "../src/world.js";

function seededWorld() {
  const world = createWorld({ shardIds: ["s1", "s2", "s3", "s4"], workerCount: 3 });
  world.start();
  world.clock.advance(200);
  return world;
}

test("租约 TTL 失效后，新 owner 在 15 秒内拿到更高 epoch", () => {
  const world = seededWorld();
  const { store, clock } = world;
  const before = store.get("s1");
  assert.ok(before.ownerId);
  assert.equal(before.epoch > 0, true);

  world.network.fail(before.ownerId);
  const failAt = clock.nowMs;
  const failoverMs = world.failoverTimeMs("s1", failAt, before.epoch);

  const after = store.get("s1");
  assert.ok(after.ownerId);
  assert.notEqual(after.ownerId, before.ownerId);
  assert.ok(after.epoch > before.epoch);
  assert.ok(failoverMs <= 15000, `failover took ${failoverMs}ms`);
});

test("延迟到达的旧 epoch 心跳被拒绝，所有权不会回退", () => {
  const world = seededWorld();
  const { store, network, clock } = world;
  const lease = store.get("s1");
  const oldOwner = world.workers.get(lease.ownerId);

  network.partition(oldOwner.id, store.id);
  const failAt = clock.nowMs;
  clock.advance(clock.nowMs + 5000);
  const failoverMs = world.failoverTimeMs("s1", failAt, lease.epoch);
  const newLease = store.get("s1");
  assert.ok(newLease.epoch > lease.epoch);
  assert.throws(
    () => store.renew("s1", oldOwner.id, lease.epoch),
    /stale renew/,
  );

  network.heal(oldOwner.id, store.id);
  clock.advance(clock.nowMs + 1500);
  const finalLease = store.get("s1");
  assert.equal(finalLease.ownerId, newLease.ownerId);
  assert.equal(finalLease.epoch, newLease.epoch);
  assert.equal(oldOwner.ownedShards().includes("s1"), false);
  assert.ok(failoverMs <= 15000);
});

test("hold 链路下补发的旧心跳同样被 fencing", () => {
  const world = seededWorld();
  const { store, network, clock } = world;
  const lease = store.get("s1");
  const oldOwner = world.workers.get(lease.ownerId);

  network.partition(oldOwner.id, store.id);
  network.hold(oldOwner.id, store.id);
  const failAt = clock.nowMs;
  clock.advance(clock.nowMs + 4500);
  world.failoverTimeMs("s1", failAt, lease.epoch);
  network.heal(oldOwner.id, store.id);
  network.release(oldOwner.id, store.id);
  clock.advance(clock.nowMs + 1500);

  const after = store.get("s1");
  assert.ok(after.epoch > lease.epoch);
  assert.notEqual(after.ownerId, oldOwner.id);
  assert.equal(oldOwner.ownedShards().includes("s1"), false);
});
