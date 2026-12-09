export class LeaseRejected extends Error {
  constructor(message) {
    super(message);
    this.name = "LeaseRejected";
  }
}

export class FencedLeaseStore {
  constructor(clock, opts = {}) {
    this.id = "store";
    this.clock = clock;
    this.ttlMs = opts.ttlMs ?? 4000;
    this.rateLimitPerSecond = opts.rateLimitPerSecond ?? 5;
    this.shards = new Map();
    this.watchers = new Set();
    this.epochSeq = 0;
    this.requestCount = 0;
    this.rejectedByRate = 0;
    this.bucketStart = 0;
    this.bucketCount = 0;
    this.peakBucketCount = 0;
  }

  watch(handler) {
    this.watchers.add(handler);
    return () => this.watchers.delete(handler);
  }

  onMessage(src, req) {
    try {
      if (req.method === "acquire") {
        return { ok: true, lease: this.acquire(req.shardId, req.ownerId) };
      }
      if (req.method === "renew") {
        return { ok: true, lease: this.renew(req.shardId, req.ownerId, req.epoch) };
      }
      if (req.method === "sweep") {
        this.sweepExpired();
        return { ok: true };
      }
      return { ok: false, error: new Error(`unknown method ${req.method}`) };
    } catch (error) {
      return { ok: false, error };
    }
  }

  acquire(shardId, ownerId) {
    this.#admit();
    const now = this.clock.nowMs;
    let entry = this.shards.get(shardId);
    if (!entry) {
      entry = { shardId, ownerId: null, epoch: 0, expiresAt: 0, version: 0 };
      this.shards.set(shardId, entry);
    }
    if (entry.ownerId && entry.expiresAt > now) {
      throw new LeaseRejected(`shard ${shardId} still owned by ${entry.ownerId}`);
    }
    entry.ownerId = ownerId;
    entry.epoch = ++this.epochSeq;
    entry.expiresAt = now + this.ttlMs;
    entry.version += 1;
    this.#emit({ type: "lease", shardId, ownerId, epoch: entry.epoch });
    return this.#view(entry);
  }

  renew(shardId, ownerId, epoch) {
    this.#admit();
    const now = this.clock.nowMs;
    const entry = this.shards.get(shardId);
    if (!entry || entry.ownerId !== ownerId || entry.epoch !== epoch) {
      throw new LeaseRejected(`stale renew from ${ownerId} epoch ${epoch}`);
    }
    if (entry.expiresAt <= now) {
      throw new LeaseRejected(`lease ${shardId} already expired`);
    }
    entry.expiresAt = now + this.ttlMs;
    entry.version += 1;
    return this.#view(entry);
  }

  sweepExpired() {
    const now = this.clock.nowMs;
    for (const entry of this.shards.values()) {
      if (entry.ownerId && entry.expiresAt <= now) {
        const previous = entry.ownerId;
        const previousEpoch = entry.epoch;
        entry.ownerId = null;
        entry.expiresAt = 0;
        entry.version += 1;
        this.#emit({
          type: "expired",
          shardId: entry.shardId,
          ownerId: previous,
          epoch: previousEpoch,
        });
      }
    }
  }

  get(shardId) {
    const entry = this.shards.get(shardId);
    return entry ? this.#view(entry) : null;
  }

  snapshot() {
    return [...this.shards.values()].map((entry) => this.#view(entry));
  }

  controlRequestsPerSecond(windowMs = 1000) {
    if (windowMs <= 0) return 0;
    return this.requestCount * (1000 / windowMs);
  }

  stateBytes() {
    let bytes = 0;
    for (const entry of this.shards.values()) {
      bytes += 96 + entry.shardId.length * 2 + (entry.ownerId ? entry.ownerId.length * 2 : 0);
    }
    return bytes;
  }

  #admit() {
    const now = this.clock.nowMs;
    if (this.bucketCount === 0 || now - this.bucketStart >= 1000) {
      this.bucketStart = now;
      this.bucketCount = 0;
    }
    this.requestCount += 1;
    this.bucketCount += 1;
    this.peakBucketCount = Math.max(this.peakBucketCount, this.bucketCount);
    if (this.bucketCount > this.rateLimitPerSecond) {
      this.rejectedByRate += 1;
      throw new LeaseRejected("control plane rate limit exceeded");
    }
  }

  #emit(event) {
    for (const handler of this.watchers) handler(event);
  }

  #view(entry) {
    return {
      shardId: entry.shardId,
      ownerId: entry.ownerId,
      epoch: entry.epoch,
      expiresAt: entry.expiresAt,
      version: entry.version,
    };
  }
}
