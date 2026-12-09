const PENDING = "PENDING";
const RUNNING = "RUNNING";
const COMMITTED = "COMMITTED";

export class StaleWrite extends Error {
  constructor(message) {
    super(message);
    this.name = "StaleWrite";
  }
}

export class TaskLedger {
  constructor(clock, opts = {}) {
    this.id = "ledger";
    this.clock = clock;
    this.tasks = new Map();
    this.highEpoch = new Map();
    this.checkpointLimitPerShard = opts.checkpointLimitPerShard ?? 8;
    this.retiredCommittedPerShard = opts.retiredCommittedPerShard ?? 64;
  }

  bumpEpoch(shardId, epoch) {
    const current = this.highEpoch.get(shardId) ?? 0;
    if (epoch > current) this.highEpoch.set(shardId, epoch);
  }

  enqueue(task) {
    const now = this.clock.nowMs;
    this.tasks.set(task.taskId, {
      ...task,
      status: PENDING,
      ownerId: null,
      epoch: 0,
      checkpoint: null,
      result: null,
      updatedAt: now,
      retired: false,
    });
  }

  claim(taskId, ownerId, epoch) {
    const task = this.tasks.get(taskId);
    if (!task || task.status === COMMITTED) return null;
    if (task.status === RUNNING && task.epoch >= epoch) return null;
    this.bumpEpoch(task.shardId, epoch);
    task.status = RUNNING;
    task.ownerId = ownerId;
    task.epoch = epoch;
    task.updatedAt = this.clock.nowMs;
    return this.view(taskId);
  }

  saveCheckpoint(taskId, ownerId, epoch, checkpoint) {
    const task = this.#require(taskId);
    if (task.status === COMMITTED) return false;
    this.#assertEpoch(task, epoch, "checkpoint");
    task.checkpoint = { ...checkpoint, at: this.clock.nowMs };
    task.updatedAt = this.clock.nowMs;
    this.#pruneCheckpoints(task.shardId);
    return true;
  }

  commit(taskId, ownerId, epoch, result) {
    const task = this.#require(taskId);
    if (task.status === COMMITTED) {
      return { committed: false, already: true, view: this.view(taskId) };
    }
    this.#assertEpoch(task, epoch, "commit");
    task.status = COMMITTED;
    task.result = result;
    task.updatedAt = this.clock.nowMs;
    return { committed: true, already: false, view: this.view(taskId) };
  }

  recoverable(shardId) {
    return [...this.tasks.values()]
      .filter((task) => task.shardId === shardId && task.status !== COMMITTED && !task.retired)
      .map((task) => this.#view(task));
  }

  retireCommitted(shardId) {
    const committed = [...this.tasks.values()].filter(
      (task) => task.shardId === shardId && task.status === COMMITTED && !task.retired,
    );
    if (committed.length <= this.retiredCommittedPerShard) return;
    committed
      .sort((a, b) => a.updatedAt - b.updatedAt)
      .slice(0, committed.length - this.retiredCommittedPerShard)
      .forEach((task) => {
        task.retired = true;
      });
  }

  view(taskId) {
    const task = this.tasks.get(taskId);
    return task ? this.#view(task) : null;
  }

  states() {
    const counts = { PENDING: 0, RUNNING: 0, COMMITTED: 0 };
    for (const task of this.tasks.values()) {
      if (!task.retired) counts[task.status] += 1;
    }
    return counts;
  }

  stateBytes() {
    let bytes = 0;
    for (const task of this.tasks.values()) {
      if (task.retired) continue;
      bytes += 128 + task.taskId.length * 2 + task.shardId.length * 2;
      if (task.checkpoint) bytes += 64 + JSON.stringify(task.checkpoint).length * 2;
      if (task.result) bytes += 64 + JSON.stringify(task.result).length * 2;
    }
    return bytes;
  }

  #pruneCheckpoints(shardId) {
    const running = [...this.tasks.values()].filter(
      (task) => task.shardId === shardId && task.checkpoint && !task.retired,
    );
    if (running.length <= this.checkpointLimitPerShard) return;
    running
      .sort((a, b) => a.checkpoint.at - b.checkpoint.at)
      .slice(0, running.length - this.checkpointLimitPerShard)
      .forEach((task) => {
        task.checkpoint = null;
      });
  }

  #require(taskId) {
    const task = this.tasks.get(taskId);
    if (!task) throw new Error(`unknown task ${taskId}`);
    return task;
  }

  #assertEpoch(task, epoch, action) {
    const watermark = this.highEpoch.get(task.shardId) ?? 0;
    if (epoch < watermark) {
      throw new StaleWrite(`${action} rejected for ${task.taskId}`);
    }
  }

  #view(task) {
    return {
      taskId: task.taskId,
      shardId: task.shardId,
      status: task.status,
      ownerId: task.ownerId,
      epoch: task.epoch,
      checkpoint: task.checkpoint ? { ...task.checkpoint } : null,
      result: task.result,
      updatedAt: task.updatedAt,
    };
  }
}

export const TASK_STATUS = Object.freeze({ PENDING, RUNNING, COMMITTED });
