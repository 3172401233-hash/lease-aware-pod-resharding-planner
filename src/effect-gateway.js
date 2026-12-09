export class FencedEffectGateway {
  constructor(opts = {}) {
    this.id = "gateway";
    this.highWater = new Map();
    this.effects = new Map();
    this.duplicateRejected = 0;
    this.staleEpochRejected = 0;
  }

  apply(taskId, epoch, payload) {
    const seen = this.effects.get(taskId);
    if (seen) {
      this.duplicateRejected += 1;
      return { applied: false, duplicate: true, result: seen.result };
    }
    const watermark = this.highWater.get(payload.shardId) ?? 0;
    if (epoch < watermark) {
      this.staleEpochRejected += 1;
      return { applied: false, duplicate: false, fenced: true };
    }
    this.highWater.set(payload.shardId, epoch);
    const result = { value: `effect:${taskId}`, at: payload.at ?? 0 };
    this.effects.set(taskId, { epoch, result });
    return { applied: true, duplicate: false, result };
  }

  bumpEpoch(shardId, epoch) {
    const current = this.highWater.get(shardId) ?? 0;
    if (epoch > current) this.highWater.set(shardId, epoch);
  }

  stateBytes() {
    return this.effects.size * 96 + this.highWater.size * 48;
  }
}
