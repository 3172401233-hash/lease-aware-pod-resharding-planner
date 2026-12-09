export class Network {
  constructor(clock, baseLatencyMs = 20, jitterMs = 0) {
    this.clock = clock;
    this.baseLatencyMs = baseLatencyMs;
    this.jitterMs = jitterMs;
    this.down = new Set();
    this.partitions = new Set();
    this.held = [];
    this.nodes = new Map();
  }

  register(node) {
    this.nodes.set(node.id, node);
  }

  fail(node) {
    this.down.add(node);
  }

  recover(node) {
    this.down.delete(node);
  }

  partition(a, b) {
    this.partitions.add(this.#key(a, b));
  }

  heal(a, b) {
    this.partitions.delete(this.#key(a, b));
  }

  hold(a, b) {
    const key = this.#key(a, b);
    const entry = this.held.find((item) => item.key === key);
    if (entry) return;
    this.held.push({ key, messages: [] });
  }

  release(a, b) {
    const key = this.#key(a, b);
    const idx = this.held.findIndex((item) => item.key === key);
    if (idx < 0) return;
    const [{ messages }] = this.held.splice(idx, 1);
    for (const message of messages) this.#deliver(message);
  }

  call(src, dst, payload, handle) {
    const message = { src, dst, payload, handle };
    if (this.#blocked(src, dst)) {
      const entry = this.held.find((item) => item.key === this.#key(src, dst));
      if (entry) entry.messages.push(message);
      return;
    }
    this.#deliver(message);
  }

  #deliver(message) {
    const latency = this.baseLatencyMs + Math.floor(Math.random() * (this.jitterMs + 1));
    this.clock.schedule(latency, () => {
      if (this.#blocked(message.src, message.dst)) {
        const entry = this.held.find((item) => item.key === this.#key(message.src, message.dst));
        if (entry) entry.messages.push(message);
        return;
      }
      const handle = message.handle;
      const dst = this.nodes.get(message.dst);
      if (!dst || typeof dst.onMessage !== "function") return;
      const reply = dst.onMessage(message.src, message.payload);
      if (reply && message.handle && typeof message.handle.onReply === "function") {
        this.clock.schedule(
          this.baseLatencyMs + Math.floor(Math.random() * (this.jitterMs + 1)),
          () => message.handle.onReply(reply),
        );
      }
    });
  }

  #blocked(a, b) {
    return this.down.has(a) || this.down.has(b) || this.partitions.has(this.#key(a, b));
  }

  #key(a, b) {
    return [a, b].sort().join("::");
  }
}
