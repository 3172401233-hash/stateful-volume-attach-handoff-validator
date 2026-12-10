/**
 * Attachment/lease controller. Only one controller instance acts at a time,
 * but it is crash-safe: all decisions are persisted through CAS and a
 * restarted controller rebuilds from the store instead of trusting its cache.
 */
export class VolumeController {
  constructor(clock, store, nodes, eventLog, config) {
    this.clock = clock;
    this.store = store;
    this.nodes = nodes;
    this.eventLog = eventLog;
    this.config = config;
    // Cache is advisory only. Every mutating decision carries an expected
    // epoch, so a stale post-restart cache fails rather than overwrites.
    this.cache = new Map();
    this.waitingPods = new Map();
    this.leaseTimers = new Map();
    this.alive = true;
    this.metrics = {
      handoffs: 0,
      leaseRevocations: 0,
      casRetries: 0,
      reconcileRuns: 0,
    };
  }

  crash() {
    this.alive = false;
    for (const id of [...this.leaseTimers.values()]) this.clock.cancel(id);
    this.leaseTimers.clear();
    this.eventLog.push({ t: this.clock.nowMs, type: "controller-crash" });
  }

  restart() {
    this.alive = true;
    this.cache.clear();
    this.eventLog.push({ t: this.clock.nowMs, type: "controller-restart" });
    for (const volumeId of this.store.volumes.keys()) {
      this.reconcile(volumeId);
    }
  }

  initialAttach(volumeId, nodeId, devicePath) {
    const record = this.store.getVolume(volumeId);
    const generation = this.store.bumpDeviceGeneration(volumeId);
    const leaseId = `lease:${volumeId}`;
    const fencingToken = 1;
    const lease = {
      leaseId,
      volumeId,
      nodeId,
      epoch: 1,
      fencingToken,
      expiresAt: this.clock.nowMs + this.config.leaseTtlMs,
      state: "active",
    };
    this.store.putLease(lease);
    const result = this.store.compareAndSwapAttachment(volumeId, record.epoch, {
      volumeId,
      nodeId,
      devicePath,
      deviceGeneration: generation,
      leaseId,
      fencingToken,
      attachedAt: this.clock.nowMs,
    });
    if (!result.ok) throw new Error("initial attach CAS failed");
    const snapshot = result.current;
    this.cache.set(volumeId, snapshot);
    this.nodes.get(nodeId).installCredentials(volumeId, snapshot.attachment);
    this.startLeaseTimers(volumeId);
    this.eventLog.push({
      t: this.clock.nowMs,
      type: "initial-attach",
      volumeId,
      nodeId,
      epoch: snapshot.epoch,
      devicePath,
      deviceGeneration: generation,
    });
    return snapshot;
  }

  enqueuePod(volumeId, podId, nodeId) {
    if (!this.waitingPods.has(volumeId)) this.waitingPods.set(volumeId, []);
    const queue = this.waitingPods.get(volumeId);
    if (queue.some((pod) => pod.podId === podId)) return;
    queue.push({ podId, nodeId, enqueuedAt: this.clock.nowMs });
  }

  /**
   * Failover sequence (the ordering is the safety invariant):
   *   1. revoke old lease with a higher fencing token
   *   2. bump device generation (old path binding is dead)
   *   3. CAS attachment from expected epoch to the new node
   *   4. install credentials only after persistence succeeds
   */
  failover(volumeId, newNodeId, newDevicePath) {
    const startedAt = this.clock.nowMs;
    let expected = this.store.snapshot(volumeId);
    const oldAttachment = expected.attachment;
    if (oldAttachment && oldAttachment.nodeId === newNodeId) {
      return { ok: false, reason: "already-writer" };
    }

    const leaseId = `lease:${volumeId}`;
    const oldLease = this.store.getLease(leaseId);
    const nextToken = (oldLease ? oldLease.fencingToken : 0) + 1;
    const nextEpoch = expected.epoch + 1;
    const revokeResult = this.store.putLease({
      leaseId,
      volumeId,
      nodeId: newNodeId,
      epoch: nextEpoch,
      fencingToken: nextToken,
      expiresAt: this.clock.nowMs + this.config.leaseTtlMs,
      state: "active",
    });
    if (!revokeResult.ok) {
      this.metrics.casRetries++;
      return { ok: false, reason: "lease-token-conflict" };
    }
    this.metrics.leaseRevocations++;
    this.eventLog.push({
      t: this.clock.nowMs,
      type: "lease-revoked",
      volumeId,
      oldNode: oldAttachment ? oldAttachment.nodeId : null,
      newNode: newNodeId,
      fencingToken: nextToken,
    });

    const generation = this.store.bumpDeviceGeneration(volumeId);
    const priorPathOwners = [];
    for (const [nodeId, node] of this.nodes) {
      const snapshot = node.devices.mappings.get(volumeId);
      if (snapshot && snapshot.devicePath === newDevicePath && nodeId !== newNodeId) {
        priorPathOwners.push(nodeId);
      }
    }
    if (priorPathOwners.length > 0) {
      this.eventLog.push({
        t: this.clock.nowMs,
        type: "device-path-recycle",
        volumeId,
        devicePath: newDevicePath,
        heldBy: priorPathOwners,
        claimingNode: newNodeId,
      });
    }
    const result = this.store.compareAndSwapAttachment(volumeId, expected.epoch, {
      volumeId,
      nodeId: newNodeId,
      devicePath: newDevicePath,
      deviceGeneration: generation,
      leaseId,
      fencingToken: nextToken,
      attachedAt: this.clock.nowMs,
    });
    if (!result.ok) {
      this.metrics.casRetries++;
      this.eventLog.push({
        t: this.clock.nowMs,
        type: "stale-attachment-cas-rejected",
        volumeId,
        staleEpoch: expected.epoch,
        currentEpoch: result.current.epoch,
      });
      return { ok: false, reason: "stale-epoch", current: result.current };
    }

    this.cache.set(volumeId, result.current);
    this.nodes.get(newNodeId).installCredentials(volumeId, result.current.attachment);
    this.transferPendingWrites(volumeId, newNodeId);
    // Do not wipe the old node's kernel mapping remotely here: when the old
    // node is partitioned it cannot receive RPCs anyway. It keeps the stale
    // mapping until recovery, then self-fences against the durable epoch.
    if (oldAttachment) {
      const oldNode = this.nodes.get(oldAttachment.nodeId);
      if (oldNode && oldNode.healthy) oldNode.forceDetach(volumeId);
    }
    this.metrics.handoffs++;
    this.eventLog.push({
      t: this.clock.nowMs,
      type: "handoff-complete",
      volumeId,
      oldNode: oldAttachment ? oldAttachment.nodeId : null,
      newNode: newNodeId,
      epoch: result.current.epoch,
      fencingToken: nextToken,
      deviceGeneration: generation,
      durationMs: this.clock.nowMs - startedAt,
    });
    this.scheduleWaitingPod(volumeId);
    return { ok: true, current: result.current, durationMs: this.clock.nowMs - startedAt };
  }

  scheduleWaitingPod(volumeId) {
    const queue = this.waitingPods.get(volumeId);
    if (!queue || queue.length === 0) return;
    const pod = queue.shift();
    this.eventLog.push({
      t: this.clock.nowMs,
      type: "pod-scheduled",
      volumeId,
      podId: pod.podId,
      nodeId: pod.nodeId,
      waitMs: this.clock.nowMs - pod.enqueuedAt,
    });
  }

  /**
   * Persisted WAL entries from a failed writer are re-owned by the new epoch.
   * Entries were durably stored before being acknowledged, so handoff replays
   * them instead of dropping data.
   */
  transferPendingWrites(volumeId, newNodeId) {
    const record = this.store.getVolume(volumeId);
    for (const entry of record.pendingWrites) {
      const originalNode = entry.ownerNode;
      entry.ownerNode = newNodeId;
      entry.epoch = record.epoch;
      this.eventLog.push({
        t: this.clock.nowMs,
        type: "write-handoff-replay",
        volumeId,
        seq: entry.seq,
        originalNode,
        newNode: newNodeId,
      });
    }
    const newNode = this.nodes.get(newNodeId);
    newNode.replayPending(volumeId);
  }

  startLeaseTimers(volumeId) {
    if (this.leaseTimers.has(volumeId)) this.clock.cancel(this.leaseTimers.get(volumeId));
    const timer = this.clock.schedule(this.config.leaseTtlMs, () => {
      if (!this.alive) return;
      this.reconcile(volumeId);
    });
    this.leaseTimers.set(volumeId, timer);
  }

  reconcile(volumeId) {
    if (!this.alive) return;
    this.metrics.reconcileRuns++;
    const snapshot = this.store.snapshot(volumeId);
    this.cache.set(volumeId, snapshot);
    this.startLeaseTimers(volumeId);
  }

  /**
   * Simulates a restarted controller replaying its stale in-memory record.
   * The CAS must reject it because the store epoch has advanced.
   */
  replayStaleAttachment(volumeId, staleAttachment, staleEpoch) {
    const result = this.store.compareAndSwapAttachment(
      volumeId,
      staleEpoch,
      staleAttachment,
    );
    this.eventLog.push({
      t: this.clock.nowMs,
      type: result.ok ? "stale-replay-accepted" : "stale-replay-rejected",
      volumeId,
      staleEpoch,
      currentEpoch: result.current.epoch,
    });
    return result;
  }

  memoryFootprint() {
    let waitingPods = 0;
    for (const queue of this.waitingPods.values()) waitingPods += queue.length;
    return {
      cachedVolumes: this.cache.size,
      waitingPods,
      leaseTimers: this.leaseTimers.size,
    };
  }

  capWaitingPods(volumeId) {
    const queue = this.waitingPods.get(volumeId);
    if (!queue) return 0;
    const cap = this.config.maxWaitingPodsPerVolume;
    const dropped = Math.max(0, queue.length - cap);
    if (dropped > 0) {
      queue.splice(cap, dropped);
      this.eventLog.push({
        t: this.clock.nowMs,
        type: "waiting-pods-capped",
        volumeId,
        dropped,
        retained: queue.length,
      });
    }
    return dropped;
  }
}
