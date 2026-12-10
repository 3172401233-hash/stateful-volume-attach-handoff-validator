import { Cluster } from "../src/cluster.js";

const cluster = new Cluster({
  detectionMs: 4_000,
  fencingMs: 1_500,
  attachMs: 3_000,
  writeIntervalMs: 10,
  ioLatencyMs: 10,
});

cluster.addNode("node-a");
cluster.addNode("node-b");
cluster.createVolume("vol-payments");
cluster.attach("vol-payments", "node-a", "/dev/nvme0n1");

for (let index = 0; index < 5; index++) {
  cluster.controller.enqueuePod(
    "vol-payments",
    `waiting-pod-${index}`,
    "node-b",
  );
}

const baseline = cluster.startWriteWorkload("vol-payments", "node-a", {
  durationMs: 10_000,
});
cluster.advance(10_100);

const failAt = cluster.clock.nowMs;
const handoffMs = cluster.failover(
  "vol-payments",
  "node-a",
  "node-b",
  "/dev/nvme0n1",
);
cluster.advance(handoffMs + 100);

const recovered = cluster.startWriteWorkload("vol-payments", "node-b", {
  durationMs: 10_000,
});
cluster.advance(10_100);

// Old node returns with stale kernel mapping and old lease still in memory.
cluster.recoverNode("node-a");
cluster.advance(500);
const staleResult = cluster.nodes
  .get("node-a")
  .submitWrite("vol-payments", { stale: true });

const readyEvent = cluster.eventsOfType("new-node-ready")[0];
const handoffSeconds = (readyEvent.t - failAt) / 1000;
const throughputRatio = recovered.accepted / baseline.accepted;
const baselineP99 = cluster.percentile(baseline.latencies, 99);
const recoveredP99 = cluster.percentile(recovered.latencies, 99);
const p99Increase = (recoveredP99 - baselineP99) / baselineP99;

console.log("=== stateful volume attach handoff demo ===");
console.log(`handoff latency        : ${handoffSeconds.toFixed(2)}s (limit 15s)`);
console.log(
  `throughput ratio       : ${(throughputRatio * 100).toFixed(1)}% (limit >=75%)`,
);
console.log(
  `P99 latency increase   : ${(p99Increase * 100).toFixed(1)}% (limit <=20%)`,
);
console.log(`stale write from node-a: ${JSON.stringify(staleResult)}`);
console.log(`durable commit watermark: ${cluster.store.snapshot("vol-payments").lastCommittedSeq}`);
console.log(`writers observed       : ${cluster.writerNodes("vol-payments").join(", ")}`);
console.log("memory audit           :", JSON.stringify(cluster.memoryAudit(), null, 2));
console.log("key events:");
for (const event of cluster.eventLog.filter((item) =>
  [
    "node-failed",
    "lease-revoked",
    "device-path-recycle",
    "handoff-complete",
    "self-fence",
    "stale-device-io-rejected",
    "write-fenced",
  ].includes(item.type),
)) {
  console.log(`  t=${event.t} ${event.type}`, JSON.stringify(event));
}
