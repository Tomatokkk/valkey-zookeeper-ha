# Valkey 8.1.9 + ZooKeeper 3.8.4 主备抢主与写转发

这是原生 Valkey 8.1.9 的可选编译功能。ZooKeeper 只提供 Leader 选举、Leader 元数据、Session 管理和变更通知；它不复制 Valkey 数据，也不提供多数派日志提交。

## 工作方式

每个节点在 `/valkey/leader` 下创建 `EPHEMERAL | SEQUENCE` 节点。序号最小者成为 ZooKeeper Leader；Follower 只对自己的前驱节点注册一次性数据 watch。角色重新计算后节点会更新自身临时节点的版本，使新 Leader endpoint 沿前驱链逐级传播，避免所有 Follower 同时监听 Leader。任何断连、Session 过期、选举节点丢失、endpoint 不可确认或 shutdown 都先关闭原子 write gate。

Leader 的普通非阻塞数据读写命令走原生本地执行路径。Follower 根据 Valkey 8.1.9 的命令标志分类，把普通数据读写的 `argc/argv` 编码成完整 RESP 请求，通过异步 TCP 连接池 Batch/Pipeline 到 Leader。每个客户端固定映射到一条连接，响应按连接 FIFO 返回。Pending 只保存客户端 ID；客户端提前断开后响应被安全丢弃。

## 一致性边界

- `zk-replication-mode disabled`：只做选主、fencing 和请求转发。Leader 切换后不保证新 Leader 拥有旧 Leader 的数据。
- `zk-replication-mode valkey-replica`：ZooKeeper Leader 调用原生接口成为 Valkey primary，Follower 跟随当前 Leader。Valkey 复制仍是异步复制，故障时存在 RPO 窗口。
- `zk-replication-mode external-primary`：面向双中心已有主从 HA 的模式。只有中心内当前 primary 注册 ZooKeeper 临时顺序节点；replica 只观察全局 Leader，不参加竞争。中心内主从切换由外部 HA 管理，新 primary 自动注册成为候选；ZKHA 不调用 `REPLICAOF` 强制调整主从。
- 本方案不是 Raft，不保证零 RPO，也没有多数派日志 commit。ZK authority 有效时，业务数据读统一到当前 Leader，避免 Follower 本地旧读；这不等同于 Raft 的多数派线性一致性提交。
- `zk-forward-reads` 仅为配置兼容保留；启用 ZKHA 后，Follower 的普通数据读始终代理到 Leader。

## 构建

### 双中心已有主从 HA

双中心部署选择 `zk-replication-mode external-primary`。六个 Valkey 进程都运行 ZKHA，但只有中心内 HA 当前确认的 primary 创建 ZooKeeper 临时顺序节点；正常情况下 ZooKeeper 候选集合只有 A、B 两个中心的当前 primary。Replica 只监听候选目录并把业务请求转发到全局 Leader。

中心内 HA 必须通过原生 `REPLICAOF`/`SLAVEOF` 完成主从切换：旧 primary 降级时 ZKHA 立即关闭写闸门并撤销候选节点；新 primary 完成 `REPLICAOF NO ONE` 后自动创建新的顺序节点。候选集合为空时所有节点拒绝写入；新候选经 ZooKeeper 选为 Leader 后才打开写闸门。后加入节点得到更大的 ZooKeeper 序号，不会自动抢回现任 Leader。

此模式不检查跨中心同步的新鲜度，也不执行主从切换。外部 HA 在提升 primary 前必须保证数据同步和晋升资格；否则 ZooKeeper 只能保证单写权威，不能保证新 Leader 数据最新。

准备 Linux、C 编译器、Autoconf/Automake/Libtool、JDK、Maven，以及压缩包旁的 `zookeeper-release-3.8.4` 源码目录：

```bash
chmod +x scripts/zk/*.sh scripts/zkha/*.sh tests/zkha/*.sh
scripts/zk/build_zookeeper_3.8.4.sh
make BUILD_ZK_HA=yes MALLOC=libc \
  ZKHA_CFLAGS="-I$PWD/.zk/install/include" \
  ZKHA_LIBS="-L$PWD/.zk/install/lib -Wl,-rpath,$PWD/.zk/install/lib -lzookeeper_mt" \
  -j"$(nproc)"
```

`BUILD_ZK_HA=no`（默认）不编译任何 ZooKeeper 文件，也不链接 `libzookeeper_mt`。启用时 Makefile 会分别检查 ZooKeeper 头文件和多线程库，并在缺失时给出明确错误。

## 启动三节点

```bash
scripts/zk/start_zookeeper.sh
export LD_LIBRARY_PATH="$PWD/.zk/install/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
scripts/zkha/start_nodes.sh
scripts/zkha/show_roles.sh
```

直接查询：

```bash
src/valkey-cli -p 6380 INFO zookeeperha
```

Follower 写入：

```bash
FOLLOWER_PORT=6381   # 以 show_roles.sh 的输出为准
src/valkey-cli -p "$FOLLOWER_PORT" SET k1 v1
src/valkey-cli -p "$FOLLOWER_PORT" INCR counter
src/valkey-cli -p "$FOLLOWER_PORT" DEL k1
```

Leader 切换：

```bash
LEADER_PORT=6380     # 以 show_roles.sh 的输出为准
kill -9 "$(cat .zkha-runtime/pids/node-$LEADER_PORT.pid)"
scripts/zkha/show_roles.sh
```

旧 Leader 重启后会创建新的顺序节点；只要不是当前最小序号，它就是 Follower，write gate 不会因历史角色自动打开。

## 配置

默认值和示例位于 `conf/valkey-zk-node{1,2,3}.conf`。核心项如下：

```text
zk-ha-enabled no
zk-connect 127.0.0.1:2181
zk-session-timeout-ms 10000
zk-election-path /valkey/leader
zk-node-id node1
zk-announce-host 127.0.0.1
zk-announce-port 6380
zk-forward-writes yes
zk-forward-reads no
zk-forward-pool-size 4
zk-forward-batch-max-requests 64
zk-forward-batch-max-bytes 262144
zk-forward-batch-delay-us 200
zk-forward-request-timeout-ms 3000
zk-forward-connect-timeout-ms 1000
zk-forward-reconnect-delay-ms 500
zk-replication-mode external-primary
```

`zk-connect` supports a ZooKeeper ensemble. Production should list every member, for example:

```text
zk-connect 10.1.1.10:2181,10.2.1.10:2181,10.3.1.10:2181
```

The adapter fails closed during a recoverable disconnect but keeps the same ZooKeeper Session while the C client
moves to another ensemble member. After reconnect it verifies the existing ephemeral sequential node and election
result before reopening the data-command gate. Only an expired Session or authentication failure creates a new
Session and a new election sequence.

ZooKeeper HA manages ordinary top-level, non-blocking data reads and writes by command flags rather than a
`SET`/`INCR` name allowlist. A Follower never executes these commands against its local dataset: it either proxies
them to the valid Leader or returns `NOT_LEADER`. Commands inside transactions or scripts are not split out for
forwarding. When a client pipelines a local command behind a forwarded command, the local command waits until
earlier forwarded replies complete, preserving RESP reply order. `zk-forward-reads` remains a compatible
configuration item but no longer changes routing.

启用 HA 时 node ID、announce endpoint 和绝对 election path 必须有效。ZooKeeper 暂时不可达不会阻止进程启动，但节点保持 fenced，绝不退化为本地可写。

## 暂不支持或受限的命令

为避免共享代理连接污染会话状态，启用 ZKHA 后，Leader 和 Follower 都明确拒绝当前无法安全代理的复杂类别：

- MULTI/EXEC/DISCARD、WATCH/UNWATCH；
- EVAL/EVALSHA、FCALL 及只读变体；
- Pub/Sub、阻塞命令、MONITOR；
- CLIENT 状态操作、HELLO/RESET、SELECT/READONLY/READWRITE/ASKING；
- 跨 DB 或远端数据命令，以及非 0 DB 数据命令；
- 模块自定义命令；
- FLUSHDB/FLUSHALL 等明确禁止的破坏性管理写操作。

INFO、CONFIG 查询等节点管理命令永远不进入代理池，按节点本地语义执行；Follower 上带标准
`CMD_WRITE` 标志的本地管理写仍会被 write gate 拒绝。AUTH、PING、ECHO、QUIT 等无状态协议命令保留本地执行。

当前 Leader 连接池未实现上游 ACL/TLS 握手，因此带认证或仅 TLS 的部署需要增加独立 forward-auth/TLS 配置后再启用。RESP2 与常规 RESP3 标量、Bulk、数组、Map、Set、Attribute 帧均可解析；RESP3 streamed aggregate/string 被视为无效上游响应并断开连接，避免错配。

## 自动化测试

```bash
tests/zkha/run_all.sh
```

本仓库的实际构建与集成测试记录见 [`docs/zkha-test-results.md`](docs/zkha-test-results.md)。

单项脚本覆盖选举、各数据结构的普通读写代理、复杂命令分类拒绝、Pipeline FIFO、Leader 退出、Pending 清理和原生复制协调。真实 Session 过期必须只隔离 Leader 到 ZooKeeper 的链路；脚本要求提供环境相关的隔离/恢复命令，未提供时返回 77（SKIP），不会把删除 znode 冒充 Session 过期：

```bash
ZKHA_SESSION_EXPIRE_CMD='your isolate command using $ZKHA_LEADER_PID' \
ZKHA_SESSION_RESTORE_CMD='your restore command using $ZKHA_LEADER_PID' \
tests/zkha/test_session_expire.sh
```

## 可观测性

`INFO zookeeperha` 输出角色、两个 generation、write gate、Leader endpoint、连接数、Pending、超时、Leader 变化和复制就绪状态。日志记录连接、选举、角色、fencing、转发连接、Pending 清理、复制角色和 shutdown。

## 停止与清理

```bash
scripts/zkha/stop_nodes.sh
scripts/zk/stop_zookeeper.sh
scripts/zkha/cleanup.sh
```

`cleanup.sh` 只删除仓库内 `.zkha-runtime` 的数据、日志和 PID 目录；如设置 `ZK_CLI`，还会幂等删除测试 election path。
