import test from "node:test";
import assert from "node:assert/strict";
import { createWorld } from "../src/world.js";

test("提交结果不可被旧 owner 覆盖，副作用每个任务恰好一次", () => {
  const world = createWorld({ shardIds: ["s1"], workerCount: 2 });
  world.start();
  world.clock.advance(200);
  const { ledger, gateway, store, clock, network } = world;

  for (let i = 0; i < 12; i += 1) world.enqueue("s1");
  clock.advance(clock.nowMs + 3000);

  const firstLease = store.get("s1");
  const firstOwner = world.workers.get(firstLease.ownerId);
  const committedBefore = ledger.states().COMMITTED;
  assert.ok(committedBefore > 0);

  network.fail(firstOwner.id);
  world.failoverTimeMs("s1", clock.nowMs, firstLease.epoch);
  const secondLease = store.get("s1");
  assert.notEqual(secondLease.ownerId, firstOwner.id);
  assert.ok(secondLease.epoch > firstLease.epoch);

  network.recover(firstOwner.id);
  clock.advance(clock.nowMs + 3000);

  const effects = [...gateway.effects.values()];
  const taskIds = new Set();
  for (const [taskId, entry] of gateway.effects.entries()) {
    assert.equal(taskIds.has(taskId), false);
    taskIds.add(taskId);
    assert.ok(entry.epoch >= firstLease.epoch);
  }
  assert.equal(effects.length, taskIds.size);

  for (const task of ledger.tasks.values()) {
    if (task.status === "COMMITTED") {
      const entry = gateway.effects.get(task.taskId);
      assert.ok(entry);
      assert.deepEqual(task.result, entry.result);
    }
  }
  assert.equal(firstOwner.metrics.effectsFenced + firstOwner.metrics.staleWrites > 0
    || !firstOwner.ownedShards().includes("s1"), true);
});

test("执行中途被接管后，新 owner 从检查点恢复且不丢任务", () => {
  const world = createWorld({ shardIds: ["s1"], workerCount: 2 });
  world.start();
  world.clock.advance(world.clock.nowMs + 200);
  const { ledger, store, clock, network } = world;

  for (let i = 0; i < 6; i += 1) world.enqueue("s1");
  const firstLease = store.get("s1");
  const firstOwner = world.workers.get(firstLease.ownerId);
  firstOwner.freezeAfterCheckpoint.add("s1");
  clock.advance(clock.nowMs + 250);

  const checkpointsBefore = [...ledger.tasks.values()].filter((task) => task.checkpoint).length;
  assert.ok(checkpointsBefore > 0);
  assert.equal(ledger.states().COMMITTED, 0);

  network.fail(firstOwner.id);
  world.failoverTimeMs("s1", clock.nowMs, firstLease.epoch);
  const secondLease = store.get("s1");
  const secondOwner = world.workers.get(secondLease.ownerId);
  clock.advance(clock.nowMs + 4000);

  const states = ledger.states();
  assert.equal(states.COMMITTED, 6);
  assert.equal(states.RUNNING + states.PENDING, 0);
  assert.ok(secondOwner.metrics.tasksRecovered > 0);
});
