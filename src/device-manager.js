/**
 * Node-local block device registry. It maps stable volume IDs to host device
 * paths and stamps every mapping with the store's device generation. When a
 * path is detached and later recycled for a different disk, the generation
 * check rejects any I/O carrying a stale mapping.
 */
export class DeviceManager {
  constructor(nodeId, clock, eventLog) {
    this.nodeId = nodeId;
    this.clock = clock;
    this.eventLog = eventLog;
    this.mappings = new Map();
    this.pathOwners = new Map();
    this.metrics = { staleIoRejected: 0, mappingsCreated: 0 };
  }

  attach(volumeId, devicePath, deviceGeneration) {
    const owner = this.pathOwners.get(devicePath);
    if (owner && owner !== volumeId) {
      this.eventLog.push({
        t: this.clock.nowMs,
        type: "device-path-recycle",
        node: this.nodeId,
        volumeId,
        devicePath,
        heldBy: owner,
      });
    }
    const mapping = { volumeId, devicePath, deviceGeneration };
    this.mappings.set(volumeId, mapping);
    this.pathOwners.set(devicePath, volumeId);
    this.metrics.mappingsCreated++;
    return { ...mapping };
  }

  detach(volumeId) {
    const mapping = this.mappings.get(volumeId);
    if (!mapping) return;
    if (this.pathOwners.get(mapping.devicePath) === volumeId) {
      this.pathOwners.delete(mapping.devicePath);
    }
    this.mappings.delete(volumeId);
  }

  /**
   * Gate before any I/O syscall. Both the volume mapping and its generation
   * must match; a recycled device path therefore fails closed.
   */
  authorizeIo(volumeId, deviceGeneration) {
    const mapping = this.mappings.get(volumeId);
    if (!mapping || mapping.deviceGeneration !== deviceGeneration) {
      this.metrics.staleIoRejected++;
      this.eventLog.push({
        t: this.clock.nowMs,
        type: "stale-device-io-rejected",
        node: this.nodeId,
        volumeId,
        expectedGeneration: mapping ? mapping.deviceGeneration : null,
        presentedGeneration: deviceGeneration,
      });
      return false;
    }
    return true;
  }

  hasMapping(volumeId) {
    return this.mappings.has(volumeId);
  }
}
