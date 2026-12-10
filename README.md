# stateful-volume-attach-handoff-validator

确定性事件驱动模拟器，验证有状态持久卷在节点分区/重调度下的单写者挂载切换协议。

覆盖的安全不变量：

- 同一卷任意时刻只有一个有效 attachment 代次与写入节点。
- 旧租约 fencing token、旧 epoch、旧设备路径代次均无法继续提交 I/O。
- 控制器重启后过期 attachment 不能覆盖新节点（CAS 拒绝）。
- 已进入持久 WAL 的写入在切换时由新 writer 重放，不丢失、序列号无空洞。

SLO 验证：故障重调度 ≤15s、恢复吞吐 ≥基线 75%、P99 增幅 ≤20%，且 attachment、
租约、设备映射、等待 Pod 与在途 I/O 均有显式内存上限。

## 运行

```bash
npm test
npm run demo
```

设计与协议细节见 [DESIGN.md](./DESIGN.md)。
