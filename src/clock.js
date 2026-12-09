export class SimClock {
  constructor() {
    this.nowMs = 0;
    this.heap = [];
    this.seq = 0;
  }

  schedule(delayMs, fn) {
    const id = ++this.seq;
    const node = { at: this.nowMs + Math.max(0, delayMs), id, fn };
    const h = this.heap;
    h.push(node);
    let i = h.length - 1;
    while (i > 0) {
      const parent = (i - 1) >> 1;
      if (!this.#less(h[i], h[parent])) break;
      [h[i], h[parent]] = [h[parent], h[i]];
      i = parent;
    }
    return id;
  }

  advance(untilMs) {
    while (this.heap.length && this.nowMs < untilMs) {
      const next = this.heap[0];
      if (next.at > untilMs) break;
      this.heap[0] = this.heap[this.heap.length - 1];
      this.heap.pop();
      if (this.heap.length) this.#siftDown(0);
      this.nowMs = next.at;
      next.fn();
    }
    this.nowMs = untilMs;
  }

  pending() {
    return this.heap.length;
  }

  #less(a, b) {
    return a.at < b.at || (a.at === b.at && a.id < b.id);
  }

  #siftDown(i) {
    const h = this.heap;
    const n = h.length;
    const node = h[i];
    while (true) {
      const l = i * 2 + 1;
      const r = l + 1;
      let smallest = i;
      if (l < n && this.#less(h[l], h[smallest])) smallest = l;
      if (r < n && this.#less(h[r], h[smallest])) smallest = r;
      if (smallest === i) {
        h[i] = node;
        return;
      }
      h[i] = h[smallest];
      i = smallest;
    }
  }
}
