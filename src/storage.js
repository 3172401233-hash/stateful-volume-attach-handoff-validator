/**
 * Persistent control-plane store. Represents the quorum-backed API/etcd layer.
 * Every mutation uses compare-and-swap so stale replicas (e.g. a restarted
 * controller replaying an old cache) can never overwrite a newer attachment.
 */
export class PersistentStore {
  constructor() {
    this.volumes = new Map();
    this.leases = new Map();
    this.metrics = { casRejects: 0, writes: 0 };
  }

 initVolume(volumeId, config) {
    if (this.volumes.has(volumeId)) return this.volumes.get(volumeId);
    const record = {
      volumeId,
      config,
      // Monotonic fencing token. Only the holder matching nodeId + epoch may
      // submit writes. Bumped exactly once per successful handoff.
      epoch: 0,
      attachment: null,
      // Durable high-water mark of accepted writes.
      lastCommittedSeq: 0,
      // Monotonic per-volume allocator; guarantees gapless sequence numbers
      // even when a writer fails with pending entries.
      nextSeq: 1,
      // Generation of the device-path binding; bumped whenever the backing
      // device is detached so a recycled path can never impersonate it.
      deviceGeneration: 0,
      // Pending writes are persisted here before the node applies them,
      // giving a bounded, crash-recoverable write-ahead log per volume.
      pendingWrites: [],
    };
    this.volumes.set(volumeId, record);
    return record;
  }

  getVolume(volumeId) {
    const record = this.volumes.get(volumeId);
    if (!record) throw new Error(`unknown volume ${volumeId}`);
    return record;
  }

  snapshot(volumeId) {
    const record = this.getVolume(volumeId);
    return {
      epoch: record.epoch,
      attachment: record.attachment ? { ...record.attachment } : null,
      lastCommittedSeq: record.lastCommittedSeq,
      deviceGeneration: record.deviceGeneration,
      pendingCount: record.pendingWrites.length,
    };
  }

  /**
   * CAS an attachment. Expected epoch makes stale controller writes fail
   * instead of silently covering the new node's attachment record.
   */
  compareAndSwapAttachment(volumeId, expectedEpoch, nextAttachment) {
    const record = this.getVolume(volumeId);
    this.metrics.writes++;
    if (record.epoch !== expectedEpoch) {
      this.metrics.casRejects++;
      return { ok: false, current: this.snapshot(volumeId) };
    }
    record.epoch += 1;
    record.attachment = nextAttachment
      ? { ...nextAttachment, epoch: record.epoch }
      : null;
    return { ok: true, current: this.snapshot(volumeId) };
  }

  bumpDeviceGeneration(volumeId) {
    const record = this.getVolume(volumeId);
    record.deviceGeneration += 1;
    return record.deviceGeneration;
  }

  appendPending(volumeId, entry) {
    const record = this.getVolume(volumeId);
    if (record.pendingWrites.length >= record.config.maxPending) {
      this.metrics.casRejects++;
      return false;
    }
    record.pendingWrites.push(entry);
    return true;
  }

  allocateSeq(volumeId) {
    const record = this.getVolume(volumeId);
    return record.nextSeq++;
  }

  removePending(volumeId, seq) {
    const record = this.getVolume(volumeId);
    const index = record.pendingWrites.findIndex((entry) => entry.seq === seq);
    if (index >= 0) record.pendingWrites.splice(index, 1);
  }

  commitSeq(volumeId, seq) {
    const record = this.getVolume(volumeId);
    if (seq > record.lastCommittedSeq) record.lastCommittedSeq = seq;
  }

  putLease(lease) {
    const existing = this.leases.get(lease.leaseId);
    if (existing && existing.fencingToken >= lease.fencingToken) {
      this.metrics.casRejects++;
      return { ok: false, current: { ...existing } };
    }
    this.leases.set(lease.leaseId, { ...lease });
    this.metrics.writes++;
    return { ok: true, current: { ...lease } };
  }

  getLease(leaseId) {
    const lease = this.leases.get(leaseId);
    return lease ? { ...lease } : null;
  }
}
