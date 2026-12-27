# islington-ipc

[![C++17](https://img.shields.io/badge/C++-17-00599C?logo=cplusplus&logoColor=white)](#)
[![Platform](https://img.shields.io/badge/platform-Linux%20%2F%20POSIX-FCC624?logo=linux&logoColor=black)](#)
[![Build](https://img.shields.io/badge/build-CMake-064F8C?logo=cmake&logoColor=white)](#)
[![License](https://img.shields.io/badge/license-MIT-green)](LICENSE)

一个从零实现的 **C++17 共享内存 IPC 组件**：`shm_open` + `mmap` 的环形缓冲区、变长消息、`PTHREAD_PROCESS_SHARED` 进程间同步，屏蔽 `futex` 的 POSIX **命名信号量**负责阻塞与超时，单生产者单消费者走**无锁**路径，多生产者多消费者走 **robust 互斥锁**路径。

> 学习笔记整理自 [islingtonrain.online](https://islingtonrain.online) 中「Linux 系统编程 / 进程间通信 / 数据结构」部分（共享内存、信号量、互斥锁与条件变量、环形队列取模、生产者消费者模型），并在这里落成可编译、可运行、可压测的完整项目。

---

## 特性

- **零拷贝共享内存**：`shm_open` + `ftruncate` + `mmap(MAP_SHARED)`，一条命名通道由控制块 + 环形缓冲区组成，进程间直接读写同一块物理页。
- **变长消息、整条原子**：每条消息带 16 字节 `RecordHeader{length, flags, sequence}`；发送要么整条入队要么完全不入队，接收时缓冲区不够会返回 `BufferTooSmall` 且**不消费**消息。
- **环形缓冲回绕处理**：64 位单调位置 `writePos/readPos` + `pos & (capacity-1)` 取模；尾部放不下整条记录时写 `kFlagWrap` 标记或直接跳过，两端凭同一份 `capacity` 算出同样结论，不需要额外共享状态。
- **两种并发模式**：
  - `Mode::Spsc`：一生产一消费，无锁，仅用 `acquire/release` 原子操作发布 `writePos/readPos`；
  - `Mode::Mpmc`：多生产多消费，控制块内嵌 `PTHREAD_PROCESS_SHARED` + `PTHREAD_MUTEX_ROBUST` 的 `pthread_mutex_t`，持锁者崩溃时下一位拿到 `EOWNERDEAD` 后 `pthread_mutex_consistent` 恢复。
- **命名信号量做阻塞与超时**：`sem_open(name + ".ne")` / `sem_open(name + ".nf")`；`sem_wait`（无限等待）与 `sem_timedwait`（毫秒超时、`EINTR` 重试）二选一，`timeoutMs == 0` 时完全不进内核睡眠。
- **背压天然存在**：环形缓冲满时发送方阻塞在 `notFull` 上，消费方取走一条后 `sem_post` 唤醒，不需要额外的流控协议。
- **健壮的创建 / 打开 / 清理**：`O_CREAT | O_EXCL` 独占创建，`magic` 用 `release` 最后发布，`open()` 逐项校验布局；创建失败自动回滚 unlink；creator 析构时 `shm_unlink` + `sem_unlink`（已 attach 的进程仍可继续排空）；`cleanup(name)` 清理崩溃残留。
- **可观测性**：`readableBytes()` / `writableBytes()` / `stats()`（消息数、字节数，多进程共享原子计数）。
- **示例与压测**：`shm_producer` / `shm_consumer` 两个独立进程 demo；`shm_bench` 提供 `throughput`（SPSC）、`mpmc`（多对多进程）、`pingpong`（双通道往返）三种 fork 压测。

---

## 架构

```mermaid
flowchart LR
    subgraph PA["Producer process"]
        PA1[SharedMemoryChannel::create/open] --> PA2[send]
    end
    subgraph PB["Consumer process"]
        PB1[SharedMemoryChannel::open] --> PB2[receive]
    end

    subgraph SHM["POSIX shared memory object '/name' (mmap MAP_SHARED)"]
        direction TB
        CB["ControlBlock (alignas 64)<br/>magic · version · mode · capacity · mask · maxMessageSize<br/>writePos · readPos (each on own cache line)<br/>stats atomics · pthread_mutex_t (MPMC)"]
        RB["Ring buffer (capacity bytes, power of two)<br/>[RecordHeader|payload][RecordHeader|payload]..."]
    end

    subgraph SEM["POSIX named semaphores (kernel futex-backed)"]
        S1["/name.ne — not empty"]
        S2["/name.nf — not full"]
    end

    PA2 -->|"writePos.store(release)"| RB
    PA2 -->|"sem_post"| S1
    PA2 -->|"full: sem_wait(sem_timedwait)"| S2
    PB2 -->|"write: readPos.store(release)"| RB
    PB2 -->|"sem_post"| S2
    PB2 -->|"empty: sem_wait(sem_timedwait)"| S1
    CB --- RB
```

一次 `send` 在阻塞路径上的时序：

```mermaid
sequenceDiagram
    participant P as Producer send()
    participant R as ring + writePos
    participant NE as sem /name.ne
    participant C as Consumer receive()

    P->>R: enqueue(): 检查 freeBytes，写 header+payload
    P->>R: writePos.store(writePos+needed, release)
    P->>NE: sem_post(notEmpty)
    C->>NE: 空时 sem_timedwait(notEmpty)
    NE-->>C: 有数据（或超时）
    C->>R: dequeue(): 读 writePos(acquire)，校验 header
    C->>C: memcpy payload 到用户缓冲
    C->>R: readPos.store(recordEnd, release)
    C->>C: sem_post(notFull) 唤醒被背压的生产者
```

---

## 目录结构

```text
islington-ipc/
├── CMakeLists.txt              # C++17，静态库 ipc + 示例 / 压测 / 测试 + install/export
├── README.md
├── LICENSE                     # MIT
├── .gitignore
├── include/
│   └── ipc/
│       └── SharedMemoryChannel.h   # 唯一对外头文件（PImpl，公开 API 全在这里）
├── src/
│   ├── ChannelLayout.h         # 内部布局：ControlBlock / RecordHeader / 常量（不安装）
│   └── SharedMemoryChannel.cpp # 实现：create/open/send/receive/环形队列/信号量/健壮锁
├── examples/
│   ├── shm_producer.cpp        # 生产者进程 demo：创建通道、按间隔发带序号与时间戳的消息
│   └── shm_consumer.cpp        # 消费者进程 demo：等待通道出现、接收并统计单向延迟与序号空洞
├── benchmarks/
│   ├── shm_bench.cpp           # throughput / mpmc / pingpong 三种 fork 压测
│   ├── run_benchmarks.sh       # 批量跑并把结果写成 Markdown 报告
│   ├── README.md               # 压测口径与结果解读
│   └── results/                # 生成的报告（.gitignore）
└── tests/
    └── test_shm_channel.cpp    # 8 组单元测试：基本收发/校验/多 handle/超时/回绕/背压/MPMC
```

头文件放 `include/ipc/`（子目录 `ipc/` 避免与其它库重名，也便于 `cmake --install` 整体拷贝）；实现放 `src/`；布局细节 `ChannelLayout.h` 只在 `src/` 内可见，不进公共头文件。

---

## 快速开始

要求：Linux（或其它带 POSIX shm/sem/mmap 的系统），CMake ≥ 3.14，C++17 编译器。

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
ctest --test-dir build --output-on-failure
```

### 两个终端跑生产者 / 消费者

终端 A（先起，创建通道并等消费者 attach）：

```bash
./build/shm_producer --name /demo_ipc --count 10000 --size 256
```

终端 B（后起，attach 到同一个 `/demo_ipc`）：

```bash
./build/shm_consumer --name /demo_ipc --timeout-ms 1000
```

生产者输出示例：

```text
producer: created channel '/demo_ipc' (mode=spsc, capacity=1048576 B, maxMessageSize=262144 B)
producer: waiting 500 ms for a consumer to attach (start ./shm_consumer now)...
producer: sent #1 (256 bytes)
producer: sent #2 (256 bytes)
producer: sent #3 (256 bytes)
producer: sent #10000 (256 bytes)
producer: done: sent=10000 messages, 2560000 bytes in 0.186 s (53763 msg/s, 13.28 MiB/s)
producer: channel stats: enqueued=10000 (2560000 B), dequeued=10000 (2560000 B)
producer: exiting; creator unlinks '/demo_ipc' on exit (attached consumers can still drain)
```

消费者输出示例：

```text
consumer: attached to '/demo_ipc' (mode=spsc, capacity=1048576 B, maxMessageSize=262144 B)
consumer: got #1 (256 bytes, seq=1, one-way latency=1234.56 us): RSTUVWXYZABCDEF...
consumer: got #2 (256 bytes, seq=2, one-way latency=87.12 us): STUVWXYZABCDEFG...
consumer: got #3 (256 bytes, seq=3, one-way latency=75.40 us): TUVWXYZABCDEFGH...
consumer: done: received=10000 messages, 2560000 bytes in 0.187 s (53476 msg/s, 13.20 MiB/s)
consumer: one-way latency: avg=... us, max=... us; sequence gaps=0
consumer: channel stats: enqueued=10000 (2560000 B), dequeued=10000 (2560000 B)
```

多对多模式只需改一个参数：

```bash
# 终端 A（创建者，mpmc）
./build/shm_producer --name /demo_mpmc --mode mpmc --count 5000 --size 128
# 终端 B、C（消费者，行为不变，模式从共享内存里读出来）
./build/shm_consumer --name /demo_mpmc --timeout-ms 1000
# 终端 D（第二个生产者，open 已有通道）
./build/shm_producer --name /demo_mpmc --mode mpmc --count 5000 --size 128
```

> `--force` 会先 `cleanup()` 再创建，用来清理上一次进程被 `kill -9` 留下的残留对象。也可以手动删除：`ls /dev/shm` 能看到 `name` 以及 `name.ne`、`name.nf` 三个对象，`rm /dev/shm/demo_ipc*` 即可。

### 在代码里用

```cpp
#include "ipc/SharedMemoryChannel.h"

// ---- 生产者进程 ----
ipc::SharedMemoryChannel::Options opt;
opt.name = "/orders";
opt.capacityBytes = 1 << 20;   // 1 MiB，向上取整到 2 的幂，最小 4096
opt.mode = ipc::Mode::Spsc;    // 或 Mode::Mpmc
auto producer = ipc::SharedMemoryChannel::create(opt);   // 已存在则抛 std::runtime_error
if (producer->send(orderBytes, orderLen, /*timeoutMs=*/100) != ipc::Result::Ok) {
  // 超时：环形缓冲满（消费者太慢），一条消息都没进去
}

// ---- 消费者进程 ----
auto consumer = ipc::SharedMemoryChannel::open("/orders");  // 不存在/未初始化则抛
std::string msg;
if (consumer->receive(&msg, /*timeoutMs=*/-1) == ipc::Result::Ok) {
  // msg 是一条完整消息；timeoutMs < 0 永久阻塞，0 非阻塞，>0 毫秒
}
```

`create()` 返回的 `shared_ptr` 默认 `unlinkOnDestroy = true`：创建者退出时把 `/orders`、`/orders.ne`、`/orders.nf` 三个名字从系统里摘掉。已经 `open()` 的进程手里是独立的 `mmap` 与信号量句柄，不受影响，可以继续把缓冲里剩余的消息排空（示例程序的退出流程就是这样：生产者先退出并 unlink，消费者继续收完再退出）。

---

## 核心设计

### 1. 共享内存布局

```text
offset 0                                  dataOffset                     dataOffset + capacity
+-----------------------------------------+-------------------------------------------+
| ControlBlock (alignas(64), ~320 bytes)   | ring buffer (capacity bytes, 2 的幂)       |
+-----------------------------------------+-------------------------------------------+
```

`ControlBlock` 字段分四段，每段都 `alignas(64)` 独占 cache line：

| 段 | 字段 | 说明 |
|----|------|------|
| 创建后只读 | `magic` `version` `mode` `capacity` `mask` `maxMessageSize` `dataOffset` | `magic` 用 `release` **最后**写入，`open()` 用 `acquire` 读到它就是"初始化完成" |
| 环形队列游标 | `writePos`（独占一行）`readPos`（独占一行） | 64 位**单调递增字节位置**，不取模，回绕由 `pos & mask` 得到下标；两个游标分处不同 cache line，避免生产者与消费者互相让缓存行失效（false sharing） |
| 统计 | `enqueuedMessages` `dequeuedMessages` `enqueuedBytes` `dequeuedBytes` | `relaxed` 原子计数，只增不减 |
| MPMC 锁 | `pthread_mutex_t mutex` | `PTHREAD_PROCESS_SHARED` + `PTHREAD_MUTEX_ROBUST` |

**为什么是 64 位单调位置而不是 32 位下标？** 下标会回绕：`readPos == writePos` 无法区分"空"和"满"，必须浪费一个槽位或者额外维护 `full` 标志。单调位置只需要比较大小（`used = writePos - readPos`，`used <= capacity`），空就是相等，满就是差值等于 `capacity`，数学上不歧义；64 位即使用 `memcpy` 全程 10 GB/s 不停灌，也要约 58 年才溢出（2^64 / 10^10 ≈ 1.8×10^9 秒）。

**为什么 `maxMessageSize <= capacity/2 - 16`？** 一条记录在最坏情况下要拆成两段存：尾部剩余空间只够放 header 却放不下整条 payload 时，尾部要写一个 16 字节的 `kFlagWrap` 标记，记录本体从 offset 0 重新开始。于是最坏需要 `pad + 16 + payload`，其中 `pad <= 16 + payload - 1`，所以 `2*(16+payload) - 1 <= capacity`，即 `payload <= (capacity+1)/2 - 16`。留出这个上界后，**一条消息只要环是空的就一定能放进去**，`send` 的阻塞只可能由别的消息造成，不会出现"环空了但这条永远放不下"的死锁。

### 2. 环形缓冲区与变长消息

每条记录是 `[RecordHeader(16B) | payload(len B)]`：

```cpp
struct RecordHeader {
  uint32_t length;    // payload 字节数
  uint32_t flags;     // kFlagWrap = 0x1：这是一条回绕标记，不是消息
  uint64_t sequence;  // 创建者写入的序号（从 1 开始，每条消息 +1）
};
static_assert(sizeof(RecordHeader) == 16, "RecordHeader must be 16 bytes");
```

尾部空间不足时分两种情况，**生产者和消费者用同一套规则推演**，不需要任何额外的共享标志：

| 尾部剩余 `tail = capacity - (pos & mask)` | 生产者 | 消费者 |
|---|---|---|
| `tail >= 16 + len` | 直接写在尾部 | 正常读 |
| `16 <= tail < 16 + len` | 在尾部写 `RecordHeader{0, kFlagWrap, seq}`，记录本体写到 offset 0，`writePos` 一次前进 `tail + 16 + len` | 读到 `kFlagWrap`，`readPos += tail` 跳到 offset 0 再读真正的记录 |
| `tail < 16` | 放不下 header，直接跳过这 `tail` 字节（不写标记），记录写到 offset 0，`writePos` 前进 `tail + 16 + len` | 看到 `tail < 16`，同样 `readPos += tail` 跳到 offset 0 |

关键点：**填充字节和紧随其后的记录在同一次 `writePos.store(release)` 里一起发布**，所以消费者看到 `writePos` 前进时，跳过去的尾部填充必然已经写完，紧随的记录也一定完整存在。反过来，如果按"先推进到填充再写下一条"两次发布，消费者就会看到 `readPos > writePos` 的中间态。这也是 `dequeue()` 在看到跳转后没有新记录时直接判定 `kCorrupt` 的依据。

`dequeue()` 的防御式校验（任何一条不满足都抛 `metadata is corrupted`，而不是越界读）：

- `readPos > writePos`；
- `hdr.length > maxMessageSize`；
- `16 + hdr.length > tail`（记录自身跨界）；
- `readPos + 16 + hdr.length > writePos`（跨越了已发布区间）；
- 跳转后仍是 `kFlagWrap`。

**序号（sequence）的作用**：`enqueuedMessages` 在入队成功后 `fetch_add(1)`，写入 header 的 `sequence` 是自增前的值 +1，因此消费者可以按 `sequence` 检查有没有丢消息。两种模式下入队都由同一个生产者（SPSC）或同一把锁（MPMC）串行化，所以环里的 `sequence` 严格连续递增；但 MPMC 下多个消费者并发取走时，单个消费者看到的序号出现跳号是正常的（被别的消费者拿走了），只有 SPSC 下跳号才意味着异常。示例 `shm_consumer` 的 `sequence gaps` 统计的就是相邻两次收到的序号差，适合在 SPSC 下单消费者对照观察。

### 3. 两种并发模式：SPSC 无锁 vs MPMC 健壮锁

**`Mode::Spsc`（默认，无锁）**

前提：同一时刻只有一个线程调用 `send`（一个生产者端点），只有一个线程调用 `receive`（一个消费者端点）——这可以是两个进程各一个线程，也可以是同一进程的两个线程。满足这个前提时环形队列天然不需要锁：

- 生产者只改 `writePos`，消费者只改 `readPos`，没有写-写竞争；
- 生产者 `writePos.store(..., memory_order_release)` ↔ 消费者 `writePos.load(memory_order_acquire)`：release 之前的 payload/header 写入对读到新 `writePos` 的消费者可见；
- 消费者 `readPos.store(..., memory_order_release)` ↔ 生产者 `readPos.load(memory_order_acquire)`：读到的 `readPos` 不会超前于消费者真正取走的数据，生产者据此算出的 `freeBytes` 是安全的；
- 对端游标用 `relaxed` 读即可（只需要数值本身，不需要同步它保护的数据）。

如果违反前提（多个线程同时 `send` 同一个 SPSC 通道），两个生产者会基于同一个旧 `writePos` 写同一段区域，属于数据竞争，行为未定义——所以 `Mode::Spsc` 下"每个端点单线程"是 API 契约。

**`Mode::Mpmc`（进程共享健壮互斥锁）**

多个生产者/消费者（可以跨进程）通过控制块里的 `pthread_mutex_t` 串行化，`enqueue`/`dequeue` 的整个"读游标 → 校验 → 拷贝 → 发布游标"都在临界区内完成，因此 `writePos/readPos` 的更新对下一个持锁者一定可见。锁用 `pthread_mutexattr_setpshared(PTHREAD_PROCESS_SHARED)` 让内核把锁状态放在共享内存里，`pthread_mutexattr_setrobust(PTHREAD_MUTEX_ROBUST)` 解决"持锁进程被 `kill -9`"的问题：

```cpp
int rc = ::pthread_mutex_lock(mutex_);
if (rc == EOWNERDEAD) {
  // 上一个持锁者死在临界区里。环形队列的元数据只在临界区最后一步
  // （writePos/readPos 的 store）才变，其余都是写向尚未发布的区域，
  // 所以状态仍然一致，直接标记 consistent 继续用即可。
  rc = ::pthread_mutex_consistent(mutex_);
  if (rc != 0) fail("pthread_mutex_consistent", rc);
} else if (rc != 0) {
  fail("pthread_mutex_lock", rc);
}
```

如果没有 robust 属性，持锁者在临界区内崩溃后这把锁就永远处于 locked 状态，其他进程只能死等；robust 锁把"所有权随进程死亡而消失"这件事变成 `EOWNERDEAD` 显式通知下一位持锁者。

### 4. 信号量：唤醒信号，不是令牌计数

两个命名信号量初值都是 0：`name.ne`（not empty，提示消费者可能有数据）与 `name.nf`（not full，提示生产者可能有空间）。用法不是"每入队一条 `sem_post` 一次、每出队一条 `sem_wait` 一次"的严格令牌，而是**先尝试、失败才等、成功后唤醒对方**：

```text
send:    for (;;) {
           enqueue() 成功 ? { sem_post(notEmpty); return Ok; }
           timeoutMs == 0 ? return Timeout;
           wait(notFull) 超时 ? return Timeout;
         }
receive: for (;;) {
           dequeue() 成功 ? { sem_post(notFull); return Ok; }
           timeoutMs == 0 ? return Timeout;
           wait(notEmpty) 超时 ? return Timeout;
         }
```

为什么这样设计是对的，而不是"信号量计数 = 可读消息数"：

1. **环形缓冲是变长的**：信号量只能计"条数"，计不了"字节数"。消费者被唤醒后可能发现消息太大放不进自己的 buffer，此时它什么也没消费，如果之前把信号量当令牌 `sem_wait` 掉了，这条消息就再也没人唤醒。现在 `BufferTooSmall` 时消费者把刚等到的 `notEmpty` 信号 `sem_post` 回去（"这个唤醒我没用上，还给别人"），消息本身留在环里。
2. **计数会溢出/失真**：`sem_post` 在多次入队后会累积，值可能大于真实可读条数，但循环里每次被唤醒都会**重新检查**环形队列的真实状态（`writePos/readPos` 才是唯一事实来源），多余的唤醒只会让循环多转一圈、再睡回去，不会导致错误出队。
3. **丢失唤醒不可能发生**：等待前一定先试了一次并失败；对方在"失败"与"wait"之间的 `sem_post` 会让信号量值 ≥ 1，`sem_wait` 立即返回，不会睡过去。这是"检查-等待"必须配"更新-唤醒"的经典配合，只不过条件变量换成了跨进程可用的命名信号量。

`sem_wait` 与 `sem_timedwait` 的区别：前者无限等，后者按 `CLOCK_REALTIME` 算绝对截止时间（POSIX 规定 `sem_timedwait` 用实时钟，不是 `CLOCK_MONOTONIC`，所以系统时间被改动会影响超时精度）；两者都可能被信号中断返回 `EINTR`，`Deadline::wait` 里循环重试，只有 `ETIMEDOUT` 才判定超时。`timeoutMs == 0` 走完全非阻塞路径，连一次系统调用都不进。

### 5. 创建 / 打开 / 清理与错误模型

**`create(options)`** 的顺序刻意是"先占有名字、再初始化、最后发布 magic"：

1. `validateName`：必须以 `/` 开头、后面不能再有 `/`（POSIX shm 名不允许嵌套路径），长度 ≤ 200（信号量名会在后面拼 `.ne`/`.nf`，`NAME_MAX` 是 255）；
2. `capacityBytes` 向上取整到 2 的幂，最小 4096；`maxMessageSize` 默认 `capacity/4`，必须落在 `[1, capacity/2 - 16]`；
3. `shm_open(O_RDWR | O_CREAT | O_EXCL, 0666)`：`O_EXCL` 保证不会覆盖一个还活着的通道，失败时若 `errno == EEXIST` 提示调用 `cleanup(name)`；
4. `ftruncate` 到 `controlBlockSize() + capacity`，`mmap(MAP_SHARED)`；
5. `memset` 清零控制块，逐字段初始化，`pthread_mutex_init`（MPMC 用），`sem_open(name+".ne", O_CREAT|O_EXCL, 0)`、`sem_open(name+".nf", ...)`；
6. 最后 `magic.store(kMagic, memory_order_release)`——在它之前，其它进程若 `open()` 会看到 `magic == 0` 并得到"尚未初始化"的错误，不会读到半成品；
7. 中间任何一步抛异常，`catch (...)` 里关闭已打开的句柄并把本次创建占有的 shm/信号量全部 `unlink` 掉再重抛，不留垃圾。

**`open(name)`**：`shm_open(O_RDWR)` → `fstat` 拿大小 → `mmap` → 用 `acquire` 读 `magic` 校验 → 校验 `version`、`capacity` 是 2 的幂、`mask == capacity-1`、`dataOffset + capacity <= 文件大小`、`maxMessageSize` 上限、`mode` 取值，任何一项不符都抛异常；最后 `sem_open(name+".ne", 0)` 与 `.nf` 打开信号量（`open` 不带 `O_CREAT`，通道对象在而信号量不在就报错）。`open()` 从共享内存里**读出** `mode`，调用方不需要也不能指定。

**错误模型**（头文件顶部注释里写明了）：

| 情形 | 表现 |
|------|------|
| 参数非法（名字非法、消息超过 `maxMessageSize`、空指针） | `std::invalid_argument` |
| 环境/系统错误（`shm_open`/`mmap`/`sem_open` 失败、名字已存在、布局版本不符） | `std::runtime_error`（消息里带 `strerror`） |
| 会阻塞/超时 | 返回 `Result::Timeout`，没有任何数据被搬运 |
| 接收缓冲太小 | 返回 `Result::BufferTooSmall`，`*outLen` 写入需要的字节数，消息**不消费** |
| 接收时发现元数据被破坏 | `std::runtime_error("... metadata is corrupted")` |

`send`/`receive` 的 `timeoutMs` 语义三态：`< 0` 永久阻塞，`== 0` 非阻塞（`trySend`/`tryReceive` 就是它的糖），`> 0` 毫秒级超时。**整个 `send` 调用共享同一个截止时间**：被唤醒后如果还是放不下、再睡一次时用的是同一个 `Deadline`，不会因为反复唤醒把超时无限延长。

---

## API 速览

| 成员 | 说明 |
|------|------|
| `static create(const Options&)` → `std::unique_ptr<SharedMemoryChannel>` | 创建并独占命名通道，返回创建者句柄 |
| `static open(const std::string& name)` → `std::unique_ptr<SharedMemoryChannel>` | attach 到已有通道（模式、容量从共享内存读取） |
| `static exists(name)` / `static cleanup(name)` | 判断 / 清除（含信号量）指定名字的通道对象 |
| `Result send(const void* data, size_t len, int timeoutMs = -1)` | 发送一条变长消息；`len` 可以为 0（空消息，只有 header） |
| `Result send(const std::string& msg, int timeoutMs = -1)` | 上面的 `std::string` 重载 |
| `Result receive(void* buf, size_t bufCap, size_t* outLen, int timeoutMs = -1)` | 接收一条消息；太小返回 `BufferTooSmall` 并回填 `*outLen` |
| `Result receive(std::string* out, int timeoutMs = -1)` | 按消息实际大小 `resize` 到 `*out` |
| `trySend(...)` / `tryReceive(...)` | `timeoutMs = 0` 的非阻塞版本 |
| `name()` `mode()` `capacity()` `maxMessageSize()` `isCreator()` | 通道元信息 |
| `readableBytes()` `writableBytes()` `stats()` | 占用字节数（含 header/回绕填充）与消息/字节计数快照 |

`Options`：`name`（必填，`"/xxx"`）、`capacityBytes`（默认 1 MiB）、`maxMessageSize`（默认 `capacity/4`，上限 `capacity/2 - 16`）、`mode`（默认 `Spsc`，仅 `create` 使用）、`unlinkOnDestroy`（默认 `true`，创建者析构时是否 unlink）。

---

## 压测

```bash
# 单项
./build/shm_bench throughput --size 256 --count 500000     # SPSC 单向：吞吐 + 单向延迟
./build/shm_bench mpmc --size 256 --count 50000 --producers 2 --consumers 2
./build/shm_bench pingpong --size 64 --count 100000        # SPSC 双通道往返：RTT 分位
# 批量（输出写入 benchmarks/results/<timestamp>.md）
./benchmarks/run_benchmarks.sh
```

口径与结果解读见 [`benchmarks/README.md`](benchmarks/README.md)。三项压测都用 `fork()` 起真实子进程，父子进程之间只有共享内存和信号量，延迟在负载里埋 `CLOCK_MONOTONIC` 时间戳由对端读出计算，不依赖管道之类额外的通知路径。

本仓库已在 Ubuntu 26.04 / g++ 15 实机完成构建、单元测试与压测，结果整理在 [`benchmarks/RESULTS.md`](benchmarks/RESULTS.md)：SPSC 无锁环 256 B 达到 **3,122,244 msg/s**、4096 B 达到 **5.8 GiB/s**，MPMC 4 生产者 4 消费者 656,457 msg/s，`ctest` 通过且 ASan/UBSan/TSan 全通过。上面的命令在你的 Linux 机器上直接执行即可复现；不同机器的绝对值差异较大。

---

## 与学习笔记的对应关系

| 学习库里的知识点 | 本仓库里的落点 |
|---|---|
| 共享内存（`shm_open`/`ftruncate`/`mmap`/`shm_unlink`） | `SharedMemoryChannel::create / open`：控制块 + 数据区一次映射，进程退出/崩溃后的对象残留与 `unlink` 语义 |
| 信号量（`sem_open`/`sem_wait`/`sem_post`） | `name.ne` / `name.nf` 两个命名信号量；`Deadline::wait` 的 `sem_timedwait` + `EINTR` + `ETIMEDOUT` |
| 互斥锁（`PTHREAD_PROCESS_SHARED`） | `Mode::Mpmc` 下控制块内的进程共享锁 |
| 互斥锁的健壮性（`PTHREAD_MUTEX_ROBUST`、`EOWNERDEAD`） | `MutexGuard` 的 `EOWNERDEAD → pthread_mutex_consistent` 恢复路径 |
| 使用互斥锁 + 条件变量 / 信号量实现生产者消费者 | `send`/`receive` 的"先试-失败等待-成功唤醒"循环，环形队列占满时的背压 |
| 环形队列（`head/tail` 与取模） | 64 位单调 `writePos/readPos` + `& mask` 取模，满/空判定，回绕与 `kFlagWrap` |
| 进程间通信方式对比（pipe / FIFO / 信号量 / 共享内存 / 消息队列 / socket） | 选用共享内存的理由：数据不经内核拷贝、吞吐最高；代价是同步得自己做，于是有了信号量 + 互斥锁这一层 |
| 进程的创建与退出（`fork`）、僵尸进程 | `shm_bench` 的子进程 `fork`/`waitpid` 回收；creator 退出时 `unlink` 而已 attach 者仍可排空 |
| 缓冲区与 `readv/writev`、零拷贝思想 | 变长记录直接 `memcpy` 进共享页、对端直接读出；`RecordHeader` 一次 16 字节定长读入 |

---

## 限制与后续方向

- **只支持 Linux / POSIX**：`shm_open`、`sem_open`、`PTHREAD_PROCESS_SHARED` + robust 属性、`clock_gettime` 都是 POSIX 接口，Windows 需要另写一套（`CreateFileMapping` / `CreateSemaphore` / `WaitForSingleObject`）。
- **`sem_timedwait` 基于 `CLOCK_REALTIME`**：系统时间跳变会影响超时精度；要对单调时钟友好得用 `sem_clockwait`（glibc 2.30+）或改回 `futex` 自管。
- **MPMC 只有一把粗粒度锁**：`enqueue`/`dequeue` 整个临界区串行，多进程争用时锁的 cache line 在核间来回弹，吞吐不会随进程数线性增长；更细的方案是 per-slot 序列号（如 Vyukov 的有界 MPMC 队列）或分片成多条 SPSC 通道。
- **`create` 以"`/dev/shm` 里能创建对象"为前提**：容器里 `/dev/shm` 太小（默认 64 MiB）时容量要相应调小；通道的可见范围限于同一 IPC 命名空间 / 同一主机。
- **`Spsc` 的"每端点单线程"是契约不是检查**：误用不会有运行时诊断（无锁路径无法廉价地检测并发写），需要强约束时直接用 `Mpmc`。
- **可扩展点**：`sem_clockwait` 单调超时、多通道 `poll/select` 多路复用（把 `notEmpty` 的底层 fd 暴露出来）、共享内存大页（`MAP_HUGETLB`）降低 TLB 缺失、广播/多读端点（每个消费者一个独立 `readPos` 的 fan-out 环形缓冲）。
