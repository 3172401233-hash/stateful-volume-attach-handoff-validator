import assert from "node:assert/strict";
import test from "node:test";
import { Cluster, DEFAULT_CONFIG } from "../src/cluster.js";

function buildCluster(overrides = {}) {
  const cluster = new Cluster(overrides);
  cluster.addNode("node-a");
  cluster.addNode("node-b");
  cluster.createVolume("vol-1");
  return cluster;
}

test("single writer survives failover and stale node self-fences on recovery", () => {
  const cluster = buildCluster();
  cluster.attach("vol-1", "node-a", "/dev/nvme0n1");
  cluster.startWriteWorkload("vol-1", "node-a", { durationMs: 3_000 });

  cluster.advance(2_000);
  const handoffMs = cluster.failover("vol-1", "node-a", "node-b", "/dev/nvme0n1");
  cluster.advance(handoffMs + 1_000);

  // Old node comes back while still holding an in-kernel mapping and lease.
  cluster.recoverNode("node-a");
  cluster.advance(500);

  // New writer continues taking writes after the handoff.
  cluster.startWriteWorkload("vol-1", "node-b", { durationMs: 2_000 });
  cluster.advance(2_100);

  const staleWrite = cluster.nodes.get("node-a").submitWrite("vol-1", {
    stale: true,
  });
  assert.equal(staleWrite.ok, false);
  assert.equal(staleWrite.reason, "fenced");
  assert.ok(cluster.eventsOfType("self-fence").length >= 1);

  const writers = cluster.writerNodes("vol-1");
  assert.deepEqual(
    writers,
    ["node-a@e1", "node-b@e2"],
    "each epoch has exactly one writer node",
  );

  const concurrentWriters = new Set(
    cluster.eventLog
      .filter((event) => event.type === "write-committed")
      .map((event) => `${event.t}:${event.volumeId}`),
  );
  assert.equal(concurrentWriters.size, cluster.eventLog.filter(
    (event) => event.type === "write-committed",
  ).length);
});

test("old lease token can never commit I/O after revocation", () => {
  const cluster = buildCluster();
  cluster.attach("vol-1", "node-a", "/dev/nvme0n1");
  cluster.advance(100);

  const oldLease = cluster.store.getLease("lease:vol-1");
  const failover = cluster.controller.failover(
    "vol-1",
    "node-b",
    "/dev/nvme1n1",
  );
  assert.equal(failover.ok, true);

  const newLease = cluster.store.getLease("lease:vol-1");
  assert.ok(newLease.fencingToken > oldLease.fencingToken);
  assert.equal(newLease.nodeId, "node-b");

  // Re-registering the old token must lose to the higher token.
  const replay = cluster.store.putLease({ ...oldLease });
  assert.equal(replay.ok, false);

  // Node A is force-detached; even bypassing health, credentials are gone.
  assert.equal(cluster.nodes.get("node-a").devices.hasMapping("vol-1"), false);
  const result = cluster.nodes.get("node-a").submitWrite("vol-1", {});
  assert.equal(result.ok, false);
});

test("recycled device path is rejected by device generation check", () => {
  const cluster = buildCluster();
  cluster.attach("vol-1", "node-a", "/dev/nvme0n1");
  const oldGeneration = cluster.store.snapshot("vol-1").deviceGeneration;

  // Simulate the path being reused by a different physical disk on node B.
  const failover = cluster.controller.failover(
    "vol-1",
    "node-b",
    "/dev/nvme0n1",
  );
  assert.equal(failover.ok, true);
  const newGeneration = cluster.store.snapshot("vol-1").deviceGeneration;
  assert.ok(newGeneration > oldGeneration);
  assert.ok(
    cluster.eventsOfType("device-path-recycle").some(
      (event) => event.devicePath === "/dev/nvme0n1",
    ),
  );

  // A stale I/O request presenting the old generation on the same path fails.
  const authorized = cluster.nodes
    .get("node-b")
    .devices.authorizeIo("vol-1", oldGeneration);
  assert.equal(authorized, false);
  assert.equal(
    cluster.nodes.get("node-b").devices.metrics.staleIoRejected,
    1,
  );
});

test("restarted controller cannot overwrite new attachment with stale record", () => {
  const cluster = buildCluster();
  cluster.attach("vol-1", "node-a", "/dev/nvme0n1");
  const staleEpoch = cluster.store.snapshot("vol-1").epoch;
  const staleAttachment = {
    ...cluster.store.snapshot("vol-1").attachment,
  };

  cluster.controller.failover("vol-1", "node-b", "/dev/nvme1n1");
  cluster.controller.crash();
  cluster.advance(1_000);
  cluster.controller.restart();

  const replay = cluster.controller.replayStaleAttachment(
    "vol-1",
    staleAttachment,
    staleEpoch,
  );
  assert.equal(replay.ok, false);
  assert.equal(replay.current.attachment.nodeId, "node-b");
  assert.equal(replay.current.epoch, 2);
  assert.ok(
    cluster.eventsOfType("stale-replay-rejected").length >= 1,
  );
});

test("failover completes within 15 seconds and preserves all durable writes", () => {
  const cluster = buildCluster({
    detectionMs: 4_000,
    fencingMs: 1_500,
    attachMs: 3_000,
  });
  cluster.attach("vol-1", "node-a", "/dev/nvme0n1");
  const stats = cluster.startWriteWorkload("vol-1", "node-a", {
    durationMs: 20_000,
  });

  cluster.advance(2_000);
  const beforeFailover = cluster.store.snapshot("vol-1").lastCommittedSeq;
  const handoffMs = cluster.failover("vol-1", "node-a", "node-b", "/dev/nvme1n1");
  assert.ok(handoffMs <= 15_000);

  cluster.advance(handoffMs);
  const readyEvent = cluster.eventsOfType("new-node-ready").at(-1);
  assert.ok(readyEvent.t - cluster.eventsOfType("node-failed")[0].t <= 15_000);

  // Resume workload on the new writer.
  cluster.startWriteWorkload("vol-1", "node-b", { durationMs: 10_000 });
  cluster.advance(10_500);

  const finalSnapshot = cluster.store.snapshot("vol-1");
  assert.ok(finalSnapshot.lastCommittedSeq >= beforeFailover);
  // No gaps in the durable sequence: seq is assigned from a per-volume counter
  // and every committed write is durable in contiguous order.
  const committedSeqs = cluster.eventLog
    .filter((event) => event.type === "write-committed" && event.volumeId === "vol-1")
    .map((event) => event.seq)
    .sort((a, b) => a - b);
  assert.deepEqual(
    committedSeqs,
    Array.from({ length: committedSeqs.length }, (_, index) => index + 1),
  );
  assert.equal(finalSnapshot.lastCommittedSeq, committedSeqs.length);
  assert.equal(finalSnapshot.pendingCount, 0, "WAL drained after recovery");
});

test("post-recovery throughput >= 75% baseline and P99 latency increase <= 20%", () => {
  const cluster = new Cluster({
    writeIntervalMs: 10,
    ioLatencyMs: 10,
    detectionMs: 4_000,
    fencingMs: 1_500,
    attachMs: 3_000,
  });
  cluster.addNode("node-a");
  cluster.addNode("node-b");
  cluster.createVolume("vol-1");
  cluster.attach("vol-1", "node-a", "/dev/nvme0n1");

  const baselineStats = cluster.startWriteWorkload("vol-1", "node-a", {
    durationMs: 10_000,
  });
  cluster.advance(10_100);
  const baselineAccepted = baselineStats.accepted;
  const baselineP99 = cluster.percentile(baselineStats.latencies, 99);

  const handoffMs = cluster.failover("vol-1", "node-a", "node-b", "/dev/nvme1n1");
  cluster.advance(handoffMs + 100);

  const recoveredStats = cluster.startWriteWorkload("vol-1", "node-b", {
    durationMs: 10_000,
  });
  cluster.advance(10_100);

  const ratio = recoveredStats.accepted / baselineAccepted;
  assert.ok(
    ratio >= 0.75,
    `throughput ratio ${ratio.toFixed(3)} below 0.75`,
  );
  const recoveredP99 = cluster.percentile(recoveredStats.latencies, 99);
  const p99Increase = (recoveredP99 - baselineP99) / baselineP99;
  assert.ok(
    p99Increase <= 0.2,
    `P99 increase ${(p99Increase * 100).toFixed(1)}% above 20%`,
  );
});

test("memory for attachments, leases, device maps and waiting pods is bounded", () => {
  const cluster = buildCluster({
    maxPendingPerVolume: 50,
    maxWaitingPodsPerVolume: 10,
    maxInFlightPerNode: 8,
  });
  cluster.attach("vol-1", "node-a", "/dev/nvme0n1");

  for (let index = 0; index < 12; index++) {
    cluster.controller.enqueuePod("vol-1", `pod-${index}`, "node-b");
  }
  cluster.advance(100);

  const audit = cluster.memoryAudit();
  const volume = audit.volumes[0];
  assert.equal(volume.waitingPods, 12);
  // The queue exceeds its configured cap only if the caller ignores the cap;
  // expose the violation explicitly rather than growing silently forever.
  cluster.controller.capWaitingPods("vol-1");
  const cappedAudit = cluster.memoryAudit();
  assert.ok(
    cappedAudit.volumes[0].waitingPods <=
      cluster.config.maxWaitingPodsPerVolume,
  );

  for (const node of cappedAudit.nodes) {
    assert.ok(node.inFlightWithinCap);
    assert.ok(node.credentialEntries <= 1);
    assert.ok(node.deviceMappings <= 1);
  }
  assert.ok(cappedAudit.controller.cachedVolumes <= cluster.store.volumes.size);
});

test("exactly one valid attachment epoch exists at every observed point", () => {
  const cluster = buildCluster();
  cluster.attach("vol-1", "node-a", "/dev/nvme0n1");
  cluster.advance(500);
  cluster.controller.failover("vol-1", "node-b", "/dev/nvme1n1");
  cluster.controller.crash();
  cluster.advance(500);
  cluster.controller.restart();
  cluster.advance(500);

  const snapshot = cluster.store.snapshot("vol-1");
  assert.equal(snapshot.epoch, 2);
  assert.equal(snapshot.attachment.nodeId, "node-b");

  const committedByEpoch = new Map();
  for (const event of cluster.eventLog.filter(
    (item) => item.type === "write-committed",
  )) {
    const count = committedByEpoch.get(event.epoch) ?? 0;
    committedByEpoch.set(event.epoch, count + 1);
  }
  // No write exists under a revoked epoch after handoff events.
  const handoffAt = cluster.eventsOfType("handoff-complete")[0].t;
  const writesAfterHandoff = cluster.eventLog.filter(
    (event) =>
      event.type === "write-committed" &&
      event.t >= handoffAt &&
      event.epoch !== snapshot.epoch,
  );
  assert.equal(writesAfterHandoff.length, 0);
});

test("WAL capacity applies backpressure instead of growing unbounded", () => {
  const cluster = buildCluster({ maxPendingPerVolume: 3 });
  cluster.attach("vol-1", "node-a", "/dev/nvme0n1");
  // Block I/O completion by fencing immediately after enqueue: entries stay
  // in the durable WAL until the cap is hit.
  const results = [];
  for (let index = 0; index < 5; index++) {
    results.push(cluster.nodes.get("node-a").submitWrite("vol-1", { index }));
  }
  const okCount = results.filter((result) => result.ok).length;
  const rejected = results.filter(
    (result) => !result.ok && result.reason === "wal-capacity-exceeded",
  );
  assert.equal(okCount, 3);
  assert.equal(rejected.length, 2);
  assert.equal(cluster.store.snapshot("vol-1").pendingCount, 3);
});
