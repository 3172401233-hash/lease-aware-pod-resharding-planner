export class Coordinator {
  constructor(id, clock, network, store, workers, opts = {}) {
    this.id = id;
    this.clock = clock;
    this.network = network;
    this.store = store;
    this.workers = workers;
    this.scanMs = opts.scanMs ?? 500;
    this.reassignments = [];
    this.nextWorker = 0;
  }

  start(shardIds) {
    this.clock.schedule(0, () => this.bootstrap(shardIds));
    this.clock.schedule(this.scanMs, () => this.scan());
  }

  bootstrap(shardIds) {
    for (const shardId of shardIds) {
      this.reassign(shardId);
    }
  }

  scan() {
    this.store.sweepExpired();
    for (const lease of this.store.snapshot()) {
      if (lease.ownerId === null) this.reassign(lease.shardId);
    }
    this.clock.schedule(this.scanMs, () => this.scan());
  }

  onStoreEvent(event) {
    if (event.type === "expired") {
      this.reassign(event.shardId);
    }
  }

  reassign(shardId) {
    const target = this.#pickWorker();
    if (!target) return;
    this.network.call(this.id, this.store.id, {
      method: "acquire",
      shardId,
      ownerId: target,
    }, {
      onReply: (message) => this.onAcquireReply(shardId, target, message),
    });
  }

  onAcquireReply(shardId, target, message) {
    if (!message.ok) {
      if (message.error?.name === "LeaseRejected") {
        this.clock.schedule(this.scanMs, () => this.reassign(shardId));
      }
      return;
    }
    this.reassignments.push({ at: this.clock.nowMs, shardId, ownerId: target, epoch: message.lease.epoch });
    this.workers.get(target).onAssigned(message.lease);
  }

  #pickWorker() {
    const candidates = [...this.workers.values()].filter(
      (worker) => !this.network.down.has(worker.id),
    );
    if (candidates.length === 0) return null;
    const rotated = candidates.map((_, idx) => candidates[(idx + this.nextWorker) % candidates.length]);
    this.nextWorker = (this.nextWorker + 1) % candidates.length;
    let best = rotated[0];
    let bestLoad = Number.POSITIVE_INFINITY;
    for (const worker of rotated) {
      const load = worker.ownedShards().length;
      if (load < bestLoad) {
        best = worker;
        bestLoad = load;
      }
    }
    return best.id;
  }
}
