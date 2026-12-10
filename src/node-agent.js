import { DeviceManager } from "./device-manager.js";

/**
 * Per-node kubelet/CSI-node style agent. It owns the local device mapping and
 * write pipeline, and treats every credential as revocable:
 *   1. attachment epoch must equal the store's current epoch
 *   2. lease fencing token must be the latest token for that lease
 *   3. local device generation must match the store's binding
 */
export class NodeAgent {
  constructor(nodeId, clock, store, eventLog, config) {
    this.nodeId = nodeId;
    this.clock = clock;
    this.store = store;
    this.eventLog = eventLog;
    this.config = config;
    this.devices = new DeviceManager(nodeId, clock, eventLog);
    this.credentials = new Map();
    this.ioLatency = config.ioLatencyMs;
    this.healthy = true;
    this.metrics = {
      writesAccepted: 0,
      writesRejected: 0,
      writesReplayed: 0,
      fenceChecks: 0,
      inFlight: 0,
      peakInFlight: 0,
    };
  }

  fail() {
    this.healthy = false;
  }

  recover() {
    this.healthy = true;
    for (const volumeId of [...this.credentials.keys()]) {
      this.reconcileAfterRecovery(volumeId);
    }
    // Partition recovery can also find volumes whose credentials were
    // installed before a local crash; scan known volume mappings too.
    for (const volumeId of [...this.devices.mappings.keys()]) {
      if (!this.credentials.has(volumeId)) {
        this.eventLog.push({
          t: this.clock.nowMs,
          type: "self-fence",
          node: this.nodeId,
          volumeId,
          reason: "orphan-mapping",
        });
        this.devices.detach(volumeId);
      }
    }
  }

  installCredentials(volumeId, attachment) {
    this.credentials.set(volumeId, {
      epoch: attachment.epoch,
      leaseId: attachment.leaseId,
      fencingToken: attachment.fencingToken,
      deviceGeneration: attachment.deviceGeneration,
    });
    this.devices.attach(
      volumeId,
      attachment.devicePath,
      attachment.deviceGeneration,
    );
  }

  /**
   * On recovery a node re-reads durable state before issuing anything. If its
   * cached epoch/token is stale it forcibly unmounts and drops all local I/O
   * state, so an old lease and old device path can never resume writes.
   */
  reconcileAfterRecovery(volumeId) {
    const cached = this.credentials.get(volumeId);
    if (!cached) return;
    const volume = this.store.snapshot(volumeId);
    const lease = this.store.getLease(cached.leaseId);
    const stillWriter =
      volume.attachment &&
      volume.attachment.nodeId === this.nodeId &&
      volume.epoch === cached.epoch &&
      lease &&
      lease.fencingToken === cached.fencingToken &&
      lease.epoch === cached.epoch &&
      volume.deviceGeneration === cached.deviceGeneration;

    this.metrics.fenceChecks++;
    if (stillWriter) {
      this.eventLog.push({
        t: this.clock.nowMs,
        type: "recovery-revalidated",
        node: this.nodeId,
        volumeId,
        epoch: cached.epoch,
      });
      this.replayPending(volumeId);
      return;
    }

    this.eventLog.push({
      t: this.clock.nowMs,
      type: "self-fence",
      node: this.nodeId,
      volumeId,
      cachedEpoch: cached.epoch,
      currentEpoch: volume.epoch,
    });
    this.devices.detach(volumeId);
    this.credentials.delete(volumeId);
  }

  replayPending(volumeId) {
    const record = this.store.getVolume(volumeId);
    for (const entry of [...record.pendingWrites]) {
      if (entry.ownerNode !== this.nodeId) continue;
      this.metrics.writesReplayed++;
      this.eventLog.push({
        t: this.clock.nowMs,
        type: "write-replay",
        node: this.nodeId,
        volumeId,
        seq: entry.seq,
      });
      this.store.removePending(volumeId, entry.seq);
      this.store.commitSeq(volumeId, entry.seq);
      this.eventLog.push({
        t: this.clock.nowMs,
        type: "write-committed",
        node: this.nodeId,
        volumeId,
        seq: entry.seq,
        epoch: this.credentials.get(volumeId)?.epoch ?? entry.epoch,
        replayed: true,
      });
    }
  }

  isAuthorizedWriter(volumeId) {
    const cached = this.credentials.get(volumeId);
    if (!cached || !this.healthy) return false;
    const volume = this.store.snapshot(volumeId);
    const lease = this.store.getLease(cached.leaseId);
    this.metrics.fenceChecks++;
    return (
      volume.epoch === cached.epoch &&
      volume.attachment !== null &&
      volume.attachment.nodeId === this.nodeId &&
      lease !== null &&
      lease.epoch === cached.epoch &&
      lease.fencingToken === cached.fencingToken &&
      lease.nodeId === this.nodeId &&
      this.devices.authorizeIo(volumeId, cached.deviceGeneration)
    );
  }

  submitWrite(volumeId, payload) {
    if (!this.healthy) {
      this.metrics.writesRejected++;
      return { ok: false, reason: "node-unhealthy" };
    }
    if (!this.isAuthorizedWriter(volumeId)) {
      this.metrics.writesRejected++;
      this.eventLog.push({
        t: this.clock.nowMs,
        type: "write-fenced",
        node: this.nodeId,
        volumeId,
      });
      return { ok: false, reason: "fenced" };
    }

    const cached = this.credentials.get(volumeId);
    const record = this.store.getVolume(volumeId);
    if (record.pendingWrites.length >= record.config.maxPending) {
      this.metrics.writesRejected++;
      return { ok: false, reason: "wal-capacity-exceeded" };
    }
    const seq = this.store.allocateSeq(volumeId);
    const appended = this.store.appendPending(volumeId, {
      seq,
      ownerNode: this.nodeId,
      epoch: cached.epoch,
      payload,
      enqueuedAt: this.clock.nowMs,
    });
    if (!appended) {
      this.metrics.writesRejected++;
      return { ok: false, reason: "wal-capacity-exceeded" };
    }

    this.metrics.inFlight++;
    this.metrics.peakInFlight = Math.max(
      this.metrics.peakInFlight,
      this.metrics.inFlight,
    );
    this.clock.schedule(this.ioLatency, () => {
      this.metrics.inFlight--;
      if (!this.isAuthorizedWriter(volumeId)) {
        this.metrics.writesRejected++;
        this.eventLog.push({
          t: this.clock.nowMs,
          type: "write-aborted-after-fence",
          node: this.nodeId,
          volumeId,
          seq,
        });
        // The entry remains in the durable WAL. The next valid writer owns
        // replay via transferPendingWrites; the fenced node must not remove it.
        return;
      }
      this.store.removePending(volumeId, seq);
      this.store.commitSeq(volumeId, seq);
      this.metrics.writesAccepted++;
      this.eventLog.push({
        t: this.clock.nowMs,
        type: "write-committed",
        node: this.nodeId,
        volumeId,
        seq,
        epoch: cached.epoch,
      });
    });
    return { ok: true, seq };
  }

  forceDetach(volumeId) {
    this.devices.detach(volumeId);
    this.credentials.delete(volumeId);
  }

  memoryFootprint() {
    return {
      credentialEntries: this.credentials.size,
      deviceMappings: this.devices.mappings.size,
      inFlightWrites: this.metrics.inFlight,
    };
  }
}
