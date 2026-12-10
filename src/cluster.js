import { Clock } from "./clock.js";
import { NodeAgent } from "./node-agent.js";
import { PersistentStore } from "./storage.js";
import { VolumeController } from "./volume-controller.js";

export const DEFAULT_CONFIG = {
  leaseTtlMs: 5_000,
  detectionMs: 4_000,
  fencingMs: 1_500,
  attachMs: 3_000,
  ioLatencyMs: 10,
  writeIntervalMs: 10,
  maxPendingPerVolume: 10_000,
  maxWaitingPodsPerVolume: 1_000,
  maxInFlightPerNode: 1_024,
};

export class Cluster {
  constructor(config = {}) {
    this.config = { ...DEFAULT_CONFIG, ...config };
    this.clock = new Clock();
    this.store = new PersistentStore();
    this.eventLog = [];
    this.nodes = new Map();
    this.controller = new VolumeController(
      this.clock,
      this.store,
      this.nodes,
      this.eventLog,
      this.config,
    );
    this.workloads = new Map();
  }

  addNode(nodeId) {
    const node = new NodeAgent(
      nodeId,
      this.clock,
      this.store,
      this.eventLog,
      this.config,
    );
    this.nodes.set(nodeId, node);
    return node;
  }

  createVolume(volumeId) {
    return this.store.initVolume(volumeId, {
      maxPending: this.config.maxPendingPerVolume,
    });
  }

  attach(volumeId, nodeId, devicePath) {
    return this.controller.initialAttach(volumeId, nodeId, devicePath);
  }

  /**
   * Full failure-driven rescheduling path. Detection and fencing/attach are
   * modeled as timed phases so total handoff latency is measurable.
   */
  failover(volumeId, oldNodeId, newNodeId, newDevicePath) {
    const oldNode = this.nodes.get(oldNodeId);
    oldNode.fail();
    const failAt = this.clock.nowMs;
    this.eventLog.push({
      t: failAt,
      type: "node-failed",
      node: oldNodeId,
      volumeId,
    });

    this.clock.schedule(this.config.detectionMs, () => {
      this.eventLog.push({
        t: this.clock.nowMs,
        type: "failure-detected",
        node: oldNodeId,
        volumeId,
      });
    });

    this.clock.schedule(this.config.detectionMs + this.config.fencingMs, () => {
      this.controller.failover(volumeId, newNodeId, newDevicePath);
    });

    const totalMs =
      this.config.detectionMs + this.config.fencingMs + this.config.attachMs;
    this.clock.schedule(totalMs, () => {
      this.eventLog.push({
        t: this.clock.nowMs,
        type: "new-node-ready",
        node: newNodeId,
        volumeId,
      });
    });
    return totalMs;
  }

  recoverNode(nodeId) {
    this.clock.schedule(0, () => this.nodes.get(nodeId).recover());
  }

  startWriteWorkload(volumeId, nodeId, options = {}) {
    const interval = options.intervalMs ?? this.config.writeIntervalMs;
    const durationMs = options.durationMs ?? 10_000;
    const node = this.nodes.get(nodeId);
    const startedAt = this.clock.nowMs;
    const stats = {
      submitted: 0,
      accepted: 0,
      rejected: 0,
      latencies: [],
    };

    const tick = () => {
      if (this.clock.nowMs - startedAt >= durationMs) return;
      const enqueueAt = this.clock.nowMs;
      const result = node.submitWrite(volumeId, {
        tick: stats.submitted + 1,
      });
      stats.submitted++;
      if (result.ok) {
        stats.accepted++;
        stats.latencies.push(this.config.ioLatencyMs);
      } else {
        stats.rejected++;
      }
      this.clock.schedule(interval, tick);
    };
    this.clock.schedule(0, tick);
    this.workloads.set(volumeId, { nodeId, stats, interval, durationMs });
    return stats;
  }

  advance(ms) {
    this.clock.advance(ms);
  }

  eventsOfType(type) {
    return this.eventLog.filter((event) => event.type === type);
  }

  writerNodes(volumeId) {
    const writers = new Set();
    for (const event of this.eventLog) {
      if (
        event.type === "write-committed" &&
        event.volumeId === volumeId
      ) {
        writers.add(`${event.node}@e${event.epoch}`);
      }
    }
    return [...writers];
  }

  percentile(values, p) {
    if (values.length === 0) return 0;
    const sorted = [...values].sort((a, b) => a - b);
    const index = Math.min(
      sorted.length - 1,
      Math.ceil((p / 100) * sorted.length) - 1,
    );
    return sorted[index];
  }

  /**
   * Bounded-memory audit. Every collection that can grow under failure is
   * checked against explicit caps instead of relying on garbage collection.
   */
  memoryAudit() {
    const volumeReports = [];
    for (const [volumeId] of this.store.volumes) {
      const snapshot = this.store.snapshot(volumeId);
      const waiting = this.controller.waitingPods.get(volumeId)?.length ?? 0;
      volumeReports.push({
        volumeId,
        pendingWrites: snapshot.pendingCount,
        waitingPods: waiting,
        pendingWithinCap: snapshot.pendingCount <= this.config.maxPendingPerVolume,
        waitingWithinCap: waiting <= this.config.maxWaitingPodsPerVolume,
      });
    }
    const nodeReports = [...this.nodes.values()].map((node) => ({
      nodeId: node.nodeId,
      ...node.memoryFootprint(),
      inFlightWithinCap:
        node.metrics.inFlight <= this.config.maxInFlightPerNode,
    }));
    return {
      volumes: volumeReports,
      nodes: nodeReports,
      controller: this.controller.memoryFootprint(),
    };
  }
}
