import { LeaseRejected } from "./lease-store.js";
import { StaleWrite } from "./task-ledger.js";

export class Worker {
  constructor(id, clock, network, store, ledger, gateway, opts = {}) {
    this.id = id;
    this.clock = clock;
    this.network = network;
    this.store = store;
    this.ledger = ledger;
    this.gateway = gateway;
    this.heartbeatMs = opts.heartbeatMs ?? 1000;
    this.effectDelayMs = opts.effectDelayMs ?? 150;
    this.owned = new Map();
    this.paused = new Set();
    this.freezeAfterCheckpoint = new Set();
    this.metrics = {
      effectsApplied: 0,
      effectsFenced: 0,
      checkpoints: 0,
      staleWrites: 0,
      tasksCommitted: 0,
      tasksRecovered: 0,
      heartbeatsRejected: 0,
      selfFenced: 0,
      tasksProcessed: 0,
    };
  }

  start() {
    this.timer = this.clock.schedule(this.heartbeatMs, () => this.tick());
  }

  onAssigned(lease) {
    if (lease.ownerId !== this.id) return;
    this.owned.set(lease.shardId, { ...lease, recoverDone: false });
    this.clock.schedule(0, () => this.runShard(lease.shardId));
  }

  onMessage(src, req) {
    if (req.method === "assign") {
      this.onAssigned(req.lease);
      return { ok: true };
    }
    return { ok: false, error: new Error(`unknown method ${req.method}`) };
  }

  onFenced(event) {
    const local = this.owned.get(event.shardId);
    if (!local || local.epoch >= event.epoch) return;
    this.#fence(event.shardId, "watch");
  }

  pauseShard(shardId) {
    this.paused.add(shardId);
  }

  resumeShard(shardId) {
    this.paused.delete(shardId);
    this.clock.schedule(0, () => this.runShard(shardId));
  }

  notify(shardId) {
    if (this.owned.has(shardId) && !this.paused.has(shardId)) {
      this.clock.schedule(0, () => this.runShard(shardId));
    }
  }

  ownedShards() {
    return [...this.owned.keys()];
  }

  tick() {
    for (const shardId of [...this.owned.keys()]) {
      this.renew(shardId);
    }
    this.timer = this.clock.schedule(this.heartbeatMs, () => this.tick());
  }

  renew(shardId) {
    const local = this.owned.get(shardId);
    if (!local) return;
    this.network.call(this.id, this.store.id, {
      method: "renew",
      shardId,
      ownerId: this.id,
      epoch: local.epoch,
    }, {
      onReply: (message) => this.onRenewReply(shardId, message),
    });
  }

  onRenewReply(shardId, message) {
    if (message.ok) {
      const local = this.owned.get(shardId);
      if (local && local.epoch === message.lease.epoch) {
        local.expiresAt = message.lease.expiresAt;
      }
      return;
    }
    this.metrics.heartbeatsRejected += 1;
    if (message.error instanceof LeaseRejected || message.error?.name === "LeaseRejected") {
      this.#fence(shardId, "stale-heartbeat");
    }
  }

  #fence(shardId, reason) {
    if (!this.owned.has(shardId)) return;
    this.owned.delete(shardId);
    this.paused.delete(shardId);
    this.metrics.selfFenced += 1;
    this.metrics.fenceReason = reason;
  }

  runShard(shardId) {
    const local = this.owned.get(shardId);
    if (!local || this.paused.has(shardId)) return;
    if (!local.recoverDone) {
      local.recoverDone = true;
      const recoverable = this.ledger.recoverable(shardId);
      for (const task of recoverable) {
        if (task.checkpoint) this.metrics.tasksRecovered += 1;
      }
    }
    const task = this.ledger.recoverable(shardId)
      .sort((a, b) => a.taskId.localeCompare(b.taskId))[0];
    if (!task) {
      this.clock.schedule(this.heartbeatMs, () => this.runShard(shardId));
      return;
    }
    this.processTask(local, task);
  }

  processTask(local, task) {
    const shardId = local.shardId;
    const claim = this.ledger.claim(task.taskId, this.id, local.epoch);
    if (!claim) {
      this.clock.schedule(50, () => this.runShard(shardId));
      return;
    }
    const started = this.clock.nowMs;
    const step = claim.checkpoint ? claim.checkpoint.step + 1 : 1;
    this.#persistCheckpoint(local, claim, step, () => {
      if (!this.owned.has(shardId) || this.owned.get(shardId).epoch !== local.epoch) return;
      this.#applyEffect(local, claim, started, () => {
        if (!this.owned.has(shardId) || this.owned.get(shardId).epoch !== local.epoch) return;
        this.#commitResult(local, claim);
      });
    });
  }

  #persistCheckpoint(local, task, step, done) {
    try {
      const saved = this.ledger.saveCheckpoint(task.taskId, this.id, local.epoch, {
        step,
        cursor: task.taskId,
      });
      if (saved) this.metrics.checkpoints += 1;
    } catch (error) {
      if (error instanceof StaleWrite) {
        this.metrics.staleWrites += 1;
        return;
      }
      throw error;
    }
    if (this.freezeAfterCheckpoint.has(local.shardId)) return;
    done();
  }

  #applyEffect(local, task, started, done) {
    const shardId = local.shardId;
    this.clock.schedule(this.effectDelayMs, () => {
      const stillOwner = this.owned.has(shardId) && this.owned.get(shardId).epoch === local.epoch;
      if (!stillOwner) {
        this.metrics.effectsFenced += 1;
        return;
      }
      const reply = this.gateway.apply(task.taskId, local.epoch, {
        shardId,
        at: this.clock.nowMs,
      });
      if (reply.fenced) {
        this.metrics.effectsFenced += 1;
        this.#fence(shardId, "gateway-fence");
        return;
      }
      this.metrics.effectsApplied += 1;
      this.metrics.tasksProcessed += 1;
      task.pendingResult = reply.result;
      task.startedAt = started;
      done();
    });
  }

  #commitResult(local, task) {
    try {
      const reply = this.ledger.commit(task.taskId, this.id, local.epoch, task.pendingResult);
      if (reply.committed) this.metrics.tasksCommitted += 1;
    } catch (error) {
      if (error instanceof StaleWrite) {
        this.metrics.staleWrites += 1;
        return;
      }
      throw error;
    }
    this.ledger.retireCommitted(local.shardId);
    this.clock.schedule(0, () => this.runShard(local.shardId));
  }

  localStateBytes() {
    return this.owned.size * 128;
  }
}
