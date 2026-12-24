# benchmarks

`shm_bench` 针对 `ipc::SharedMemoryChannel` 的三类场景做跨进程（`fork`）压测。它只依赖 POSIX 接口，产物写入 `benchmarks/results/`（已加入 `.gitignore`，不提交原始结果）。

## 构建

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
```

## 三个子命令

| 子命令 | 拓扑 | 测什么 | 默认参数 |
|--------|------|--------|----------|
| `throughput` | 1 生产者进程 → 1 消费者进程（`Mode::Spsc`，无锁） | 单向吞吐（msg/s、MiB/s）与逐条单向延迟 | `--size 256 --count 500000` |
| `mpmc` | P 个生产者进程 + C 个消费者进程共享一条 `Mode::Mpmc` 通道（进程共享 robust mutex） | 多对多竞争下的总吞吐、延迟 | `--size 256 --count 50000 --producers 2 --consumers 2` |
| `pingpong` | 父子进程通过 A、B 两条 `Mode::Spsc` 通道往返 | 一次往返时延（RTT）与 p50/p99/p99.9 | `--size 64 --count 100000` |

说明：

- `--capacity 0`（默认）表示自动选容量：取不小于下限的最小 2 的幂，下限分别为 `throughput: max(1 MiB, size*1024)`、`mpmc: max(1 MiB, size*512)`、`pingpong: max(1 MiB, size*64)`。消息必须满足 `size <= capacity/2 - 16`，否则直接报错退出。
- `throughput` / `pingpong` 在负载里写入 `CLOCK_MONOTONIC` 时间戳，由对端读出后计算延迟；因此报表里的延迟包含调度与跨核缓存迁移，是**端到端**口径。
- `mpmc` 在生产者全部完成后发送零长消息作为哨兵，消费者排空环形缓冲后退出；`--count` 是**每个生产者**的消息数。
- 所有子命令都用退出码表示结果：`0` 成功，非 `0` 失败并把原因打到 stderr（脚本据此判定 `FAILED`）。

示例：

```bash
./build/shm_bench throughput --size 256 --count 1000000
./build/shm_bench mpmc --size 256 --count 100000 --producers 4 --consumers 4
./build/shm_bench pingpong --size 64 --count 200000
```

## 批量跑并落盘

```bash
./benchmarks/run_benchmarks.sh
```

脚本按 `SIZE_LIST` 扫一遍 `throughput`，按 `MPMC_SHAPES`（如 `2x2 4x4 2x4`）扫 `mpmc`，再跑一次 `pingpong`，把每次的完整输出写进 `benchmarks/results/<timestamp>.md` 的汇总表与附录。

可覆盖的环境变量：

```bash
SIZE_LIST="64 256 1024 4096" \
THROUGHPUT_COUNT=500000 \
MPMC_SIZE=256 MPMC_COUNT=50000 MPMC_SHAPES="1x1 2x2 4x4 2x4" \
PINGPONG_SIZE=64 PINGPONG_COUNT=100000 \
./benchmarks/run_benchmarks.sh
```

## 结果怎么读

- `throughput: N msg/s, X MiB/s`：稳态吞吐。SPSC 且消息较小时通常能跑到每秒数百万条；瓶颈在于每条消息的 `futex` 唤醒（信号量）而非拷贝本身。
- `one-way latency(us): avg=... p50=... p99=...`：单向延迟分位。`p99` 远大于 `p50` 通常是消费者被调度出去或跨 NUMA/跨核缓存行失效造成的。
- `round-trips/s` 与 `latency(us)`（`pingpong`）：一次往返，延迟口径约为单向的 2 倍再加两次唤醒。
- `mpmc` 的吞吐不会随进程数线性增长：所有进程都在争用共享内存里的同一把 `pthread_mutex_t`，进程越多、跨核 cacheline 乒乓越贵。这正是 `Mode::Spsc` 无锁路径存在的意义。

> 当前仓库未附带任何实机数据：作者本地没有可用的 Linux 运行环境，只完成了 Linux 目标的交叉编译与链接校验。上面的命令在你的 Linux 机器上直接跑即可得到真实数字，欢迎把 `results/*.md` 贴进 Issue。
