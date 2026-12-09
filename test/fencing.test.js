import test from "node:test";
import assert from "node:assert/strict";
import { FencedEffectGateway } from "../src/effect-gateway.js";
import { TaskLedger, StaleWrite } from "../src/task-ledger.js";
import { SimClock } from "../src/clock.js";

test("副作用网关拒绝旧 epoch 并对同任务幂等", () => {
  const gateway = new FencedEffectGateway();
  const first = gateway.apply("t1", 5, { shardId: "s1", at: 10 });
  assert.equal(first.applied, true);

  const retry = gateway.apply("t1", 5, { shardId: "s1", at: 20 });
  assert.equal(retry.duplicate, true);
  assert.equal(retry.applied, false);

  gateway.bumpEpoch("s1", 6);
  const stale = gateway.apply("t2", 5, { shardId: "s1", at: 30 });
  assert.equal(stale.fenced, true);

  const current = gateway.apply("t2", 6, { shardId: "s1", at: 40 });
  assert.equal(current.applied, true);
  assert.equal(gateway.staleEpochRejected, 1);
});

test("任务台账拒绝旧 owner 的检查点与提交", () => {
  const clock = new SimClock();
  const ledger = new TaskLedger(clock);
  ledger.enqueue({ taskId: "t1", shardId: "s1", payload: {} });
  ledger.claim("t1", "worker-1", 5);
  ledger.bumpEpoch("s1", 6);
  ledger.claim("t1", "worker-2", 6);

  assert.throws(
    () => ledger.saveCheckpoint("t1", "worker-1", 5, { step: 1 }),
    StaleWrite,
  );
  assert.throws(
    () => ledger.commit("t1", "worker-1", 5, { value: "stale" }),
    StaleWrite,
  );

  assert.doesNotThrow(() => ledger.saveCheckpoint("t1", "worker-2", 6, { step: 1 }));
  const reply = ledger.commit("t1", "worker-2", 6, { value: "ok" });
  assert.equal(reply.committed, true);
  assert.deepEqual(ledger.view("t1").result, { value: "ok" });
});
