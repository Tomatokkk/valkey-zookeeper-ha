# ZooKeeper HA 实际构建与测试记录

最近更新：2026-08-12。

## 环境

- Valkey：压缩包中的原生 8.1.9 源码。
- ZooKeeper：3.8.4 源码；C 客户端使用 Autotools 构建的 `libzookeeper_mt`。
- ZooKeeper 服务端：由 3.8.4 源码的 `zookeeper-assembly` 生成。
- 编译器：CentOS 8 / GCC；HA 构建使用 `MALLOC=libc`，链接 ZooKeeper 3.8.4 多线程 C 客户端。
- Valkey HA 扩展语言：C；没有新增 Java 或 C++ 业务实现。Java 只运行官方 ZooKeeper 服务端。

## 构建结果

| 构建 | 结果 |
|---|---|
| `BUILD_ZK_HA=no` 默认构建 | 通过 |
| 默认构建 PING / SET / GET 冒烟 | 通过 |
| `BUILD_ZK_HA=yes` + `libzookeeper_mt` | 通过 |
| 三 ZooKeeper ensemble 构建与链接 | 通过 |

## 三节点集成测试

执行 `tests/zkha/run_all.sh` 的最终结果为 `failed=0 skipped=1 total=10`。

| 测试 | 结果 | 验证点 |
|---|---|---|
| `test_election.sh` | PASS | 单 Leader、Follower fencing、角色可观测性 |
| `test_forwarding.sh` | PASS | 字符串、Hash、List、Set、ZSet、Bitmap、HyperLogLog、Geo、Stream 等普通数据读写全部代理 Leader |
| `test_command_classification.sh` | PASS | SELECT 前端本地执行；阻塞、事务、脚本、Pub/Sub、其他连接状态、跨库和 FLUSH 命令明确拒绝；管理查询本地执行 |
| `test_pipeline_fifo.sh` | PASS | 8 客户端、8000 条命令，Batch/Pipeline 响应保持单客户端 FIFO |
| `test_db_forwarding.sh` | PASS | DB1/2/3 独立连接池、混合 SELECT Pipeline、连接重建重新 SELECT、Leader 切换及跨 DB 命令拒绝 |
| `test_leader_exit.sh` | PASS | Leader 退出、存活节点选主及 endpoint 收敛 |
| `test_session_expire.sh` | SKIP (77) | 单机未提供仅隔离 Leader 的网络命令；没有用删除 znode 冒充 Session 过期 |
| `test_pending_cleanup.sh` | PASS | 客户端提前断开、Pending 清理 |
| `test_replication_mode.sh` | PASS | `valkey-replica` 跟随、异步复制和切主后数据检查 |
| `test_external_primary.sh` | PASS | 只有当前 native primary 参选，中心内主从切换后重新注册 |

`valkey-replica` 测试通过不代表零 RPO；该模式仍使用 Valkey 原生异步复制。

## 三 ZooKeeper 故障回归

执行 `tests/zkha/run_ensemble.sh`：

| 测试 | 结果 | 验证点 |
|---|---|---|
| `test_ensemble_reconnect.sh` | PASS | 当前连接的一台 ZK 停止后切换到存活成员，Session、选举节点和 Leader 身份不变 |
| `test_ensemble_session_expire.sh` | PASS | 隔离全部 ZK 时读写 fail-closed；Session 过期后生成新 Session/顺序节点并重新选举 |

## 双中心 Cluster 组级选举

执行 `tests/zkha/test_cluster_group.sh`，在同一台 CentOS 8 测试机启动两个相互独立的三主三从
Valkey Cluster（共 12 个进程）：

| 验证点 | 结果 |
|---|---|
| center-a/center-b 每组恰好一个 ZK owner 和一个全局顺序候选 | PASS |
| 全局只选出一个 Leader group，获胜组 3 个 primary 开闸、replica 关闸 | PASS |
| losing group 先代理到 winning seed，再由 Cluster 客户端跟随 MOVED | PASS |
| 单分片手工 `CLUSTER FAILOVER` 后 group/顺序候选保持，写资格转移到新 primary | PASS |
| 整个 center-a 停止后 center-b 重新当选，3 个 primary 开闸并可写 | PASS |
