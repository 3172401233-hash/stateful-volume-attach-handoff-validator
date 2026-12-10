# 有状态卷挂载切换（Attach Handoff）设计与验证

## 1. 问题与安全目标

节点分区触发 Pod 重调度后，新节点挂载同一持久卷，旧节点恢复时仍持有内核设备映射和写租约，可能造成：

- 双挂载下的交错写（split brain）。
- 设备路径被另一块盘复用后，旧路径 I/O 写错目标。
- 卷控制器重启后用内存中的旧 attachment 覆盖新节点记录。

硬性不变量：

1. 同一持久卷任意时刻只有一个有效写入节点。
2. 旧租约、旧 attachment 代次、旧设备路径不能再提交任何 I/O。
3. 已确认（已进入持久 WAL）的写入不能丢失。
4. 卷重新挂载前必须形成唯一且持久化的 attachment 代次（epoch）。

SLO：

- 故障重调度 ≤ 15s。
- 恢复后吞吐 ≥ 基线 75%。
- P99 延迟增幅 ≤ 20%。
- attachment、租约、设备映射、等待 Pod、在途写入均有显式内存上限。

## 2. 核心机制：三代次 fencing

每个卷同时维护三个独立单调量，任一不匹配即 fail-closed：

| 代次 | 持有者 | 作用 |
| --- | --- | --- |
| attachment `epoch` | 持久存储（quorum/etcd） | 标识唯一有效 writer，CAS 递增 |
| lease `fencingToken` | 持久租约记录 | 吊销旧节点写权限，新 token 恒大于旧 token |
| `deviceGeneration` | 持久存储 + 节点本地映射 | 设备路径复用时阻断旧路径 I/O |

写入路径的三道闸门（见 `src/node-agent.js` 的 `isAuthorizedWriter`）：

1. 缓存 epoch 等于存储当前 epoch，且 attachment 指向本节点。
2. 租约存在、归属本节点，且 fencing token 与缓存完全一致。
3. 本地设备映射存在，且设备代次与存储绑定一致。

三道闸门在 I/O 提交前和 I/O 完成回调时各检查一次，覆盖“提交后被 fence”的窗口。

## 3. 故障切换时序

`VolumeController.failover` 严格按以下顺序持久化，顺序本身即是安全协议：

1. 故障检测（默认 4s，可配置）。
2. 以更高 fencing token 写新租约，旧 token 立即失效（默认 fencing 1.5s）。
3. 递增 `deviceGeneration`，旧设备路径绑定死亡。
4. 对 attachment 做带 expected-epoch 的 CAS，成功才产生新 epoch（挂载 3s）。
5. 仅在持久化成功后向新节点安装凭证与设备映射。
6. 旧节点分区期间无法接收 RPC，保留其过期内核映射；恢复时通过 `reconcileAfterRecovery` 自我 fence 并强制卸载。

总预算：4s + 1.5s + 3s = 8.5s，满足 ≤15s。

### 3.1 控制器重启

控制器缓存仅作加速，所有变更都带 expected epoch 的 CAS。重启后：

- 从持久存储重建全部卷状态（`restart` → `reconcile`）。
- 若旧控制器实例回放过期 attachment，CAS 因 epoch 已推进而被拒绝并记录 `stale-replay-rejected`，不可能覆盖新节点。

### 3.2 设备路径复用

`/dev/nvme0n1` 等主机路径可被新磁盘复用。设备映射以 `(volumeId, deviceGeneration)` 绑定而非路径字符串；旧代次 I/O 在 `DeviceManager.authorizeIo` 被拒绝并记录 `stale-device-io-rejected`。

## 4. 写入不丢：持久 WAL 与交接重放

- 每个卷有持久化 `pendingWrites`（WAL）和单调 `nextSeq` 分配器，序列号无空洞。
- 写入先持久化 WAL 再执行 I/O；正常完成后移除 WAL 并推进 `lastCommittedSeq`。
- 若 I/O 完成时节点已被 fence，条目保留在 WAL 中，fenced 节点无权删除。
- 新 writer 在 `transferPendingWrites` 中接管全部遗留条目，重放并提交，保证已确认写入不丢且序号连续。

## 5. 内存上限

所有可能随故障累积的集合均有显式上限（`DEFAULT_CONFIG`）：

| 对象 | 上限配置 | 审计入口 |
| --- | --- | --- |
| 每卷 WAL 条目 | `maxPendingPerVolume=10000` | `Cluster.memoryAudit` |
| 每卷等待 Pod | `maxWaitingPodsPerVolume=1000`，`capWaitingPods` 截断 | memory audit |
| 每节点在途 I/O | `maxInFlightPerNode=1024` | node footprint |
| 节点凭证/设备映射 | 每卷至多 1 条，随卷数线性 | node footprint |
| 控制器缓存/定时器 | 与卷数 1:1 | controller footprint |

内存复杂度为 O(卷数 + 有上限的每卷队列)，不会因反复故障无限增长。

## 6. 代码结构

- `src/clock.js`：确定性虚拟时钟，测试可复现。
- `src/storage.js`：quorum 存储模型，attachment CAS、租约 token、WAL、设备代次。
- `src/device-manager.js`：节点本地设备映射与代次校验。
- `src/node-agent.js`：写路径三闸门、恢复自 fence、WAL 重放。
- `src/volume-controller.js`：故障切换、租约吊销、CAS、重启重建、等待队列封顶。
- `src/cluster.js`：装配、故障注入、工作负载、百分位与内存审计。
- `test/scenarios.test.js`：8 个场景覆盖全部不变量与 SLO。
- `demo/run-demo.js`：端到端时间线与指标演示。

## 7. 验证矩阵

| 场景 | 断言 |
| --- | --- |
| 分区 + 恢复 | 旧节点 self-fence，过期写被拒；每 epoch 仅一个 writer |
| 旧租约 token | token 比较拒绝旧租约，旧节点映射被摘除 |
| 设备路径复用 | 代次不匹配拒绝 I/O 并记录 recycle 事件 |
| 控制器重启回放 | 过期 CAS 被拒，新 attachment 保持不变 |
| 15s 切换与不丢写 | 切换 ≤15s，提交序号 1..N 连续，WAL 排空 |
| 吞吐/P99 | 恢复吞吐 ≥75%，P99 增幅 ≤20% |
| 内存上限 | 等待队列可封顶，在途/凭证/映射均在 cap 内 |
| 单 attachment 代次 | handoff 后无任何过期 epoch 提交 |

运行：

```bash
npm test
npm run demo
```
