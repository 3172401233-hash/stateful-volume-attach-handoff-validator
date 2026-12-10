/**
 * Deterministic virtual clock. All timed work in the simulator is scheduled
 * here so tests are reproducible and do not depend on wall time.
 */
export class Clock {
  constructor() {
    this.nowMs = 0;
    this.queue = [];
    this.seq = 0;
  }

  schedule(delayMs, fn) {
    const id = ++this.seq;
    this.queue.push({ at: this.nowMs + Math.max(0, delayMs), id, fn });
    this.queue.sort((a, b) => a.at - b.at || a.id - b.id);
    return id;
  }

  cancel(id) {
    this.queue = this.queue.filter((job) => job.id !== id);
  }

  advance(ms) {
    const deadline = this.nowMs + ms;
    while (this.queue.length > 0 && this.queue[0].at <= deadline) {
      const job = this.queue.shift();
      this.nowMs = job.at;
      job.fn();
    }
    this.nowMs = deadline;
  }

  advanceUntil(deadlineMs, predicate) {
    while (this.nowMs < deadlineMs) {
      if (this.queue.length === 0 || this.queue[0].at > deadlineMs) {
        this.nowMs = deadlineMs;
        break;
      }
      const job = this.queue.shift();
      this.nowMs = job.at;
      job.fn();
      if (predicate()) return true;
    }
    return predicate();
  }
}
