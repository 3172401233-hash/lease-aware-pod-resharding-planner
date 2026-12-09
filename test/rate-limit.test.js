import test from "node:test";
import assert from "node:assert/strict";
import { FencedLeaseStore, LeaseRejected } from "../src/lease-store.js";
import { SimClock } from "../src/clock.js";

test("租约存储在每秒硬上限之外拒绝控制请求", () => {
  const clock = new SimClock();
  const store = new FencedLeaseStore(clock, { rateLimitPerSecond: 5 });
  for (let i = 0; i < 4; i += 1) {
    store.acquire(`shard-${i}`, "worker-1");
  }
  assert.doesNotThrow(() => store.acquire("shard-ok", "worker-1"));
  assert.throws(() => store.acquire("shard-extra", "worker-1"), LeaseRejected);
  assert.equal(store.rejectedByRate, 1);

  clock.advance(1000);
  assert.doesNotThrow(() => store.acquire("shard-extra", "worker-1"));
});
