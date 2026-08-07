# ZooKeeper HA 实际构建与测试记录

记录日期：2026-08-07。

## 环境

- Valkey：压缩包中的原生 8.1.9 源码。
- ZooKeeper：3.8.4 源码；C 客户端使用 Autotools 构建的 `libzookeeper_mt`。
- ZooKeeper 服务端：由 3.8.4 源码的 `zookeeper-assembly` 生成。
- 编译器：Alpine Linux / GCC 14.2.0，严格警告选项，最终 HA 构建使用 `MALLOC=libc OPTIMIZATION=-O2`。
- Valkey HA 扩展语言：C；没有新增 Java 或 C++ 业务实现。Java 只运行官方 ZooKeeper 服务端。

## 构建结果

| 构建 | 结果 |
|---|---|
| `BUILD_ZK_HA=no` 默认构建 | 通过 |
| 默认构建 PING / SET / GET 冒烟 | 通过 |
| `BUILD_ZK_HA=yes` + `libzookeeper_mt` | 通过 |
| AddressSanitizer 源文件编译 | 通过 |
| AddressSanitizer 最终链接 | 环境未满足：Alpine 3.22/GCC 包未提供 `libasan` 运行库 |

ASan 链接限制不计为测试通过，也没有用非 Sanitizer 构建替代其结果。

## 三节点集成测试

执行 `tests/zkha/run_all.sh` 的最终结果为 `failed=0 skipped=1 total=7`。

| 测试 | 结果 | 验证点 |
|---|---|---|
| `test_election.sh` | PASS | 单 Leader、Follower fencing、角色可观测性 |
| `test_forwarding.sh` | PASS | Follower SET/INCR/DEL 异步转发 |
| `test_pipeline_fifo.sh` | PASS | Batch/Pipeline 响应 FIFO |
| `test_leader_exit.sh` | PASS | Leader 退出、存活节点选主及 endpoint 收敛 |
| `test_session_expire.sh` | SKIP (77) | 单机未提供仅隔离 Leader 的网络命令；没有用删除 znode 冒充 Session 过期 |
| `test_pending_cleanup.sh` | PASS | 客户端提前断开、Pending 清理 |
| `test_replication_mode.sh` | PASS | `valkey-replica` 跟随、异步复制和切主后数据检查 |

`valkey-replica` 测试通过不代表零 RPO；该模式仍使用 Valkey 原生异步复制。

## 额外回归

修复前驱链 endpoint 传播后，最终最小改动版本又单独重跑了 `test_leader_exit.sh` 与 `test_replication_mode.sh`，两项均通过。所有 shell 脚本均通过 `bash -n` 语法检查。
