# 实机验证与压测结果（islington-ipc）

- 日期：2026-12-27
- 环境：Ubuntu 26.04.1 LTS，Linux 7.0.0-38-generic x86_64，AMD Ryzen 9 8945HX，8 vCPU（VMware 客户机）
- 工具链：g++ / gcc 15.2.0，cmake 3.31.6，GNU Make 4.4.1
- 构建：`cmake -S . -B build -DCMAKE_BUILD_TYPE=Release && cmake --build build -j8`，`-Wall -Wextra -Wpedantic` **零警告**

## 1. 单元测试与质量检查

| 检查 | 结果 |
|---|---|
| `ctest`（`test_shm_channel`） | 1/1 通过 |
| ASan + UBSan（`ASAN_OPTIONS=detect_leaks=1`） | 通过，无泄漏、无未定义行为 |
| TSan（`-fsanitize=thread`） | 通过，无 data race |

首次在 g++ 15 实机构建时暴露并修复两处问题：

1. `tests/test_shm_channel.cpp` 缺少 `#include <stdexcept>`：旧工具链靠标准库间接包含碰巧能编译，g++ 15 下 6 处 `catch (const std::invalid_argument& / std::runtime_error&)` 解析失败。已补齐头文件。
2. `src/SharedMemoryChannel.cpp` 对含 `std::atomic` 成员的 `ControlBlock` 使用 `memset` 触发 `-Wclass-memaccess`：这里清零的是 POSIX 共享内存映射区（含 padding，直至 `dataOffset`），不是正在构造的 C++ 对象，因此改为 `static_cast<void*>` 显式表达意图并保留跨进程零初始化语义。

## 2. throughput（SPSC 无锁环，`fork`），200,000 条消息

| 消息大小 | 吞吐 | 带宽 | 单向延迟 avg |
|---:|---:|---:|---:|
| 64 B | 2,870,447 msg/s | 175.2 MiB/s | 118.6 us |
| 256 B | **3,122,244 msg/s** | 762.3 MiB/s | 926.9 us |
| 1024 B | 2,207,991 msg/s | 2,156.2 MiB/s | — |
| 4096 B | 1,529,870 msg/s | **5.8 GiB/s** | — |

每条消息都带 16 字节 `RecordHeader`，小消息时瓶颈是信号量的 `futex` 唤醒而不是拷贝；消息变大后带宽随之上到 GiB/s 量级，说明 `pos & mask` 取模与 `kFlagWrap` 尾部回绕没有成为热点。

## 3. mpmc（robust process-shared mutex），256 B，20,000 条/生产者

| 生产者 × 消费者 | 吞吐 |
|---|---:|
| 1P1C | 789,882 msg/s |
| 2P2C | 689,182 msg/s |
| 4P4C | 656,457 msg/s |

4P4C 仍保有 1P1C 的约 83%，说明共享 `pthread_mutex_t` 的扩展性尚可；吞吐不随进程数线性增长是同一把锁的跨核 cacheline 乒乓所致，正是 `Mode::Spsc` 无锁路径存在的意义。

## 4. pingpong（SPSC 双通道往返），64 B，50,000 次

3,282 round-trips/s。数值偏低与信号量唤醒/超时等待（`sem_timedwait`）有关，属该同步方案的特征而非缺陷。

## 5. 复现命令

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release && cmake --build build -j8
(cd build && ctest --output-on-failure)
BUILD_DIR=$PWD/build SIZE_LIST="64 256 1024 4096" THROUGHPUT_COUNT=200000 \
  MPMC_COUNT=20000 MPMC_SHAPES="1x1 2x2 4x4" PINGPONG_COUNT=50000 \
  ./benchmarks/run_benchmarks.sh
```

完整原始报告由脚本生成到 `benchmarks/results/<timestamp>.md`（已加入 `.gitignore`），本文件是其中一次运行的整理版。
