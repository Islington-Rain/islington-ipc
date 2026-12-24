// shm_bench: benchmarks for ipc::SharedMemoryChannel.
//
//   shm_bench throughput [--size 256] [--count 500000] [--capacity 0]
//       SPSC fork test: parent produces, child consumes. Reports throughput and
//       per-message one-way latency (send timestamp in payload, read on the
//       consumer side with the same CLOCK_MONOTONIC).
//
//   shm_bench mpmc [--size 256] [--count 50000] [--producers 2] [--consumers 2]
//                  [--capacity 0]
//       MPMC fork test: P producer processes and C consumer processes share one
//       channel (robust process-shared mutex). `--count` is per producer.
//       Zero-length messages are used as shutdown sentinels after all producers
//       finish, so consumers drain the ring completely and then exit.
//
//   shm_bench pingpong [--size 64] [--count 100000] [--capacity 0]
//       SPSC fork round-trip test: parent sends on channel A, child echoes on
//       channel B. Reports RTT percentiles.

#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <vector>

#include "ipc/SharedMemoryChannel.h"

namespace {

using ipc::Mode;
using ipc::Result;
using ipc::SharedMemoryChannel;

uint64_t monoNowNs() {
  struct timespec ts;
  clock_gettime(CLOCK_MONOTONIC, &ts);
  return static_cast<uint64_t>(ts.tv_sec) * 1000000000ULL +
         static_cast<uint64_t>(ts.tv_nsec);
}

bool writeAll(int fd, const void* buf, size_t len) {
  const char* p = static_cast<const char*>(buf);
  size_t done = 0;
  while (done < len) {
    const ssize_t n = ::write(fd, p + done, len - done);
    if (n > 0) {
      done += static_cast<size_t>(n);
    } else if (n < 0 && errno == EINTR) {
      continue;
    } else {
      return false;
    }
  }
  return true;
}

bool readAll(int fd, void* buf, size_t len) {
  char* p = static_cast<char*>(buf);
  size_t done = 0;
  while (done < len) {
    const ssize_t n = ::read(fd, p + done, len - done);
    if (n > 0) {
      done += static_cast<size_t>(n);
    } else if (n == 0) {
      return false;
    } else if (errno == EINTR) {
      continue;
    } else {
      return false;
    }
  }
  return true;
}

size_t nextPowerOfTwo(size_t value, size_t minimum) {
  size_t r = minimum;
  while (r < value) r <<= 1;
  return r;
}

// Tries to open the channel for up to `retryMs` (the creator is our parent and
// has already created it, so this only covers scheduling races).
std::unique_ptr<SharedMemoryChannel> openWithRetry(const std::string& name, int retryMs = 3000) {
  const uint64_t deadline = monoNowNs() + static_cast<uint64_t>(retryMs) * 1000000ULL;
  for (;;) {
    try {
      return SharedMemoryChannel::open(name);
    } catch (const std::exception&) {
      if (monoNowNs() >= deadline) return nullptr;
      ::usleep(1000);
    }
  }
}

struct PayloadPrefix {
  uint64_t tag;      // producer/sequence info
  uint64_t sequence;
  uint64_t timestampNs;
};
static_assert(sizeof(PayloadPrefix) == 24, "PayloadPrefix is 24 bytes");

struct ConsumerReport {
  uint64_t messages = 0;
  uint64_t bytes = 0;
  uint64_t latencySumNs = 0;
  uint64_t latencyMaxNs = 0;
  uint64_t latencyMinNs = 0;
};

struct LatencySummary {
  double minUs = 0;
  double avgUs = 0;
  double p50Us = 0;
  double p90Us = 0;
  double p99Us = 0;
  double p999Us = 0;
  double maxUs = 0;
};

LatencySummary summarize(std::vector<uint64_t>& latenciesNs) {
  LatencySummary s;
  if (latenciesNs.empty()) return s;
  const double kNsPerUs = 1.0 / 1000.0;
  s.minUs = static_cast<double>(latenciesNs.front()) * kNsPerUs;
  s.maxUs = static_cast<double>(latenciesNs.back()) * kNsPerUs;
  uint64_t sum = 0;
  for (uint64_t v : latenciesNs) sum += v;
  s.avgUs = static_cast<double>(sum) / static_cast<double>(latenciesNs.size()) * kNsPerUs;
  auto pct = [&](double p) {
    const double idx = p * static_cast<double>(latenciesNs.size() - 1);
    const size_t lo = static_cast<size_t>(idx);
    const size_t hi = std::min(lo + 1, latenciesNs.size() - 1);
    const double frac = idx - static_cast<double>(lo);
    const double v = static_cast<double>(latenciesNs[lo]) * (1.0 - frac) +
                     static_cast<double>(latenciesNs[hi]) * frac;
    return v * kNsPerUs;
  };
  s.p50Us = pct(0.50);
  s.p90Us = pct(0.90);
  s.p99Us = pct(0.99);
  s.p999Us = pct(0.999);
  return s;
}

const char* exitStatusText(int status) {
  if (WIFEXITED(status)) return "exited";
  if (WIFSIGNALED(status)) return "killed-by-signal";
  return "unknown";
}

void printLatencyLine(const LatencySummary& s) {
  std::printf("latency(us): avg=%.3f p50=%.3f p90=%.3f p99=%.3f p99.9=%.3f min=%.3f max=%.3f\n",
              s.avgUs, s.p50Us, s.p90Us, s.p99Us, s.p999Us, s.minUs, s.maxUs);
}

// Parses "--key value" pairs. Returns false on malformed input.
struct ArgCursor {
  int argc;
  char** argv;
  int index;
  bool error = false;

  bool next(std::string* arg) {
    if (index >= argc) return false;
    *arg = argv[index++];
    return true;
  }
  const char* value(const std::string& key) {
    if (index >= argc) {
      std::fprintf(stderr, "error: %s requires a value\n", key.c_str());
      error = true;
      return nullptr;
    }
    return argv[index++];
  }
};

// ---------------------------------------------------------------------------
// throughput (SPSC)
// ---------------------------------------------------------------------------

int runThroughput(int argc, char** argv) {
  size_t messageSize = 256;
  uint64_t count = 500000;
  size_t capacity = 0;

  ArgCursor cur{argc, argv, 2};
  std::string arg;
  while (cur.next(&arg)) {
    if (arg == "--size") {
      messageSize = static_cast<size_t>(std::strtoull(cur.value(arg), nullptr, 10));
    } else if (arg == "--count") {
      count = std::strtoull(cur.value(arg), nullptr, 10);
    } else if (arg == "--capacity") {
      capacity = static_cast<size_t>(std::strtoull(cur.value(arg), nullptr, 10));
    } else {
      std::fprintf(stderr, "throughput: unknown option %s\n", arg.c_str());
      return 2;
    }
    if (cur.error) return 2;
  }
  if (messageSize < sizeof(PayloadPrefix) || count == 0) {
    std::fprintf(stderr, "throughput: invalid arguments (need --size >= %zu, --count > 0)\n",
                 sizeof(PayloadPrefix));
    return 2;
  }
  if (capacity == 0) {
    capacity = nextPowerOfTwo(messageSize * 1024, 1u << 20);
  }

  const std::string name = "/ipc_bench_tp_" + std::to_string(::getpid());
  SharedMemoryChannel::cleanup(name);  // defensive: pid reuse after a crash

  SharedMemoryChannel::Options options;
  options.name = name;
  options.capacityBytes = capacity;
  options.mode = Mode::Spsc;
  options.unlinkOnDestroy = true;

  std::unique_ptr<SharedMemoryChannel> channel;
  try {
    channel = SharedMemoryChannel::create(options);
  } catch (const std::exception& e) {
    std::fprintf(stderr, "throughput: create failed: %s\n", e.what());
    return 1;
  }

  int reportPipe[2];
  if (::pipe(reportPipe) != 0) {
    std::fprintf(stderr, "throughput: pipe failed: %s\n", std::strerror(errno));
    return 1;
  }

  const pid_t pid = ::fork();
  if (pid < 0) {
    std::fprintf(stderr, "throughput: fork failed: %s\n", std::strerror(errno));
    ::close(reportPipe[0]);
    ::close(reportPipe[1]);
    return 1;
  }

  if (pid == 0) {
    // ---- child: consumer --------------------------------------------------
    ::close(reportPipe[0]);
    std::unique_ptr<SharedMemoryChannel> consumer = openWithRetry(name);
    if (!consumer) {
      std::fprintf(stderr, "throughput: child failed to open channel\n");
      _exit(2);
    }
    std::vector<char> buf(consumer->maxMessageSize());
    ConsumerReport rep;
    rep.latencyMinNs = UINT64_MAX;

    for (uint64_t i = 0; i < count; ++i) {
      size_t len = 0;
      const Result r = consumer->receive(buf.data(), buf.size(), &len, 3000);
      if (r != Result::Ok) break;
      PayloadPrefix prefix{};
      if (len >= sizeof prefix) std::memcpy(&prefix, buf.data(), sizeof prefix);
      const uint64_t now = monoNowNs();
      const uint64_t lat = now > prefix.timestampNs ? now - prefix.timestampNs : 0;
      rep.messages++;
      rep.bytes += len;
      rep.latencySumNs += lat;
      if (lat > rep.latencyMaxNs) rep.latencyMaxNs = lat;
      if (lat < rep.latencyMinNs) rep.latencyMinNs = lat;
    }
    if (rep.latencyMinNs == UINT64_MAX) rep.latencyMinNs = 0;
    writeAll(reportPipe[1], &rep, sizeof rep);
    ::close(reportPipe[1]);
    _exit(0);
  }

  // ---- parent: producer -----------------------------------------------------
  ::close(reportPipe[1]);
  std::string message(messageSize, 'x');
  const uint64_t startNs = monoNowNs();
  uint64_t sent = 0;
  for (uint64_t i = 1; i <= count; ++i) {
    PayloadPrefix prefix{i, i, monoNowNs()};
    std::memcpy(&message[0], &prefix, sizeof prefix);
    const Result r = channel->send(message, 5000);
    if (r != Result::Ok) {
      std::fprintf(stderr, "throughput: producer timed out at message %llu\n",
                   static_cast<unsigned long long>(i));
      break;
    }
    ++sent;
  }

  ConsumerReport rep;
  const bool gotReport = readAll(reportPipe[0], &rep, sizeof rep);
  ::close(reportPipe[0]);
  int status = 0;
  ::waitpid(pid, &status, 0);
  const double elapsedSec = static_cast<double>(monoNowNs() - startNs) / 1e9;

  const double mibPerSec =
      elapsedSec > 0 ? static_cast<double>(rep.bytes) / elapsedSec / (1024.0 * 1024.0) : 0.0;
  const double msgPerSec = elapsedSec > 0 ? static_cast<double>(rep.messages) / elapsedSec : 0.0;

  std::printf("=== shm_bench throughput (SPSC, fork) ===\n");
  std::printf("capacity=%zu B maxMessageSize=%zu B messageSize=%zu B target=%llu\n",
              channel->capacity(), channel->maxMessageSize(), messageSize,
              static_cast<unsigned long long>(count));
  std::printf("sent=%llu received=%llu bytes=%llu elapsed=%.4f s\n",
              static_cast<unsigned long long>(sent),
              static_cast<unsigned long long>(rep.messages),
              static_cast<unsigned long long>(rep.bytes), elapsedSec);
  std::printf("throughput: %.0f msg/s, %.1f MiB/s\n", msgPerSec, mibPerSec);
  if (rep.messages > 0) {
    std::printf("one-way latency(us): avg=%.3f min=%.3f max=%.3f\n",
                static_cast<double>(rep.latencySumNs) / static_cast<double>(rep.messages) / 1000.0,
                static_cast<double>(rep.latencyMinNs) / 1000.0,
                static_cast<double>(rep.latencyMaxNs) / 1000.0);
  }
  if (!gotReport || rep.messages != count) {
    std::fprintf(stderr, "throughput: incomplete run (child %s)\n", exitStatusText(status));
    return 1;
  }
  return 0;
}

// ---------------------------------------------------------------------------
// mpmc
// ---------------------------------------------------------------------------

int runMpmc(int argc, char** argv) {
  size_t messageSize = 256;
  uint64_t countPerProducer = 50000;
  int producers = 2;
  int consumers = 2;
  size_t capacity = 0;

  ArgCursor cur{argc, argv, 2};
  std::string arg;
  while (cur.next(&arg)) {
    if (arg == "--size") {
      messageSize = static_cast<size_t>(std::strtoull(cur.value(arg), nullptr, 10));
    } else if (arg == "--count") {
      countPerProducer = std::strtoull(cur.value(arg), nullptr, 10);
    } else if (arg == "--producers") {
      producers = std::atoi(cur.value(arg));
    } else if (arg == "--consumers") {
      consumers = std::atoi(cur.value(arg));
    } else if (arg == "--capacity") {
      capacity = static_cast<size_t>(std::strtoull(cur.value(arg), nullptr, 10));
    } else {
      std::fprintf(stderr, "mpmc: unknown option %s\n", arg.c_str());
      return 2;
    }
    if (cur.error) return 2;
  }
  if (messageSize < sizeof(PayloadPrefix) || countPerProducer == 0 || producers <= 0 ||
      consumers <= 0 || producers + consumers > 64) {
    std::fprintf(stderr,
                 "mpmc: invalid arguments (need --size >= %zu, --count > 0, "
                 "--producers > 0, --consumers > 0, producers+consumers <= 64)\n",
                 sizeof(PayloadPrefix));
    return 2;
  }
  if (capacity == 0) {
    capacity = nextPowerOfTwo(messageSize * 512, 1u << 20);
  }
  if (messageSize > capacity / 2 - 16) {
    std::fprintf(stderr, "mpmc: --size too large for capacity (max %zu)\n", capacity / 2 - 16);
    return 2;
  }

  const uint64_t totalMessages = countPerProducer * static_cast<uint64_t>(producers);
  const std::string name = "/ipc_bench_mpmc_" + std::to_string(::getpid());
  SharedMemoryChannel::cleanup(name);

  SharedMemoryChannel::Options options;
  options.name = name;
  options.capacityBytes = capacity;
  options.maxMessageSize = messageSize;
  options.mode = Mode::Mpmc;
  options.unlinkOnDestroy = true;

  std::unique_ptr<SharedMemoryChannel> channel;
  try {
    channel = SharedMemoryChannel::create(options);
  } catch (const std::exception& e) {
    std::fprintf(stderr, "mpmc: create failed: %s\n", e.what());
    return 1;
  }

  int goPipe[2];
  int reportPipe[2];
  if (::pipe(goPipe) != 0 || ::pipe(reportPipe) != 0) {
    std::fprintf(stderr, "mpmc: pipe failed: %s\n", std::strerror(errno));
    return 1;
  }

  std::vector<pid_t> consumerPids;
  std::vector<pid_t> producerPids;
  const int childCount = producers + consumers;

  // Fork consumers first.
  for (int c = 0; c < consumers; ++c) {
    const pid_t pid = ::fork();
    if (pid < 0) {
      std::fprintf(stderr, "mpmc: fork failed: %s\n", std::strerror(errno));
      return 1;
    }
    if (pid == 0) {
      ::close(goPipe[1]);
      ::close(reportPipe[0]);
      std::unique_ptr<SharedMemoryChannel> consumer = openWithRetry(name);
      if (!consumer) _exit(2);

      // Wait for the start signal from the parent.
      char token = 0;
      if (!readAll(goPipe[0], &token, 1)) _exit(2);

      std::vector<char> buf(consumer->maxMessageSize());
      ConsumerReport rep;
      rep.latencyMinNs = UINT64_MAX;
      for (;;) {
        size_t len = 0;
        const Result r = consumer->receive(buf.data(), buf.size(), &len, 5000);
        if (r == Result::BufferTooSmall) continue;
        if (r != Result::Ok) break;
        if (len == 0) break;  // shutdown sentinel sent by the parent
        PayloadPrefix prefix{};
        if (len >= sizeof prefix) std::memcpy(&prefix, buf.data(), sizeof prefix);
        const uint64_t now = monoNowNs();
        const uint64_t lat = now > prefix.timestampNs ? now - prefix.timestampNs : 0;
        rep.messages++;
        rep.bytes += len;
        rep.latencySumNs += lat;
        if (lat > rep.latencyMaxNs) rep.latencyMaxNs = lat;
        if (lat < rep.latencyMinNs) rep.latencyMinNs = lat;
      }
      if (rep.latencyMinNs == UINT64_MAX) rep.latencyMinNs = 0;
      writeAll(reportPipe[1], &rep, sizeof rep);
      ::close(reportPipe[1]);
      _exit(0);
    }
    consumerPids.push_back(pid);
  }

  // Fork producers.
  for (int p = 0; p < producers; ++p) {
    const pid_t pid = ::fork();
    if (pid < 0) {
      std::fprintf(stderr, "mpmc: fork failed: %s\n", std::strerror(errno));
      return 1;
    }
    if (pid == 0) {
      ::close(goPipe[1]);
      ::close(reportPipe[0]);
      ::close(reportPipe[1]);
      std::unique_ptr<SharedMemoryChannel> producerCh = openWithRetry(name);
      if (!producerCh) _exit(2);

      char token = 0;
      if (!readAll(goPipe[0], &token, 1)) _exit(2);

      std::string message(messageSize, 'p');
      for (uint64_t i = 1; i <= countPerProducer; ++i) {
        PayloadPrefix prefix{static_cast<uint64_t>(p), i, monoNowNs()};
        std::memcpy(&message[0], &prefix, sizeof prefix);
        const Result r = producerCh->send(message, 5000);
        if (r != Result::Ok) _exit(3);
      }
      _exit(0);
    }
    producerPids.push_back(pid);
  }

  // ---- parent: coordinator ---------------------------------------------------
  ::close(goPipe[0]);
  ::close(reportPipe[1]);

  const uint64_t startNs = monoNowNs();
  {
    std::vector<char> tokens(static_cast<size_t>(childCount), 'g');
    if (!writeAll(goPipe[1], tokens.data(), tokens.size())) {
      std::fprintf(stderr, "mpmc: failed to signal children\n");
    }
  }
  ::close(goPipe[1]);

  int producerFailures = 0;
  for (pid_t pid : producerPids) {
    int status = 0;
    ::waitpid(pid, &status, 0);
    if (!WIFEXITED(status) || WEXITSTATUS(status) != 0) {
      ++producerFailures;
    }
  }

  // All real messages were enqueued before the producers exited. Sending one
  // zero-length sentinel per consumer lets each consumer drain the ring and
  // then exit cleanly.
  const std::string sentinel;
  int sentinelsSent = 0;
  for (int c = 0; c < consumers; ++c) {
    if (channel->send(sentinel, 5000) == Result::Ok) {
      ++sentinelsSent;
    } else {
      break;
    }
  }

  uint64_t totalReceived = 0;
  uint64_t totalBytes = 0;
  uint64_t latencySumNs = 0;
  uint64_t latencyMaxNs = 0;
  uint64_t latencyMinNs = UINT64_MAX;
  int reports = 0;
  for (int c = 0; c < consumers; ++c) {
    ConsumerReport rep;
    if (!readAll(reportPipe[0], &rep, sizeof rep)) break;
    ++reports;
    totalReceived += rep.messages;
    totalBytes += rep.bytes;
    latencySumNs += rep.latencySumNs;
    if (rep.latencyMaxNs > latencyMaxNs) latencyMaxNs = rep.latencyMaxNs;
    if (rep.messages > 0 && rep.latencyMinNs < latencyMinNs) latencyMinNs = rep.latencyMinNs;
  }
  ::close(reportPipe[0]);

  int consumerFailures = 0;
  for (pid_t pid : consumerPids) {
    int status = 0;
    ::waitpid(pid, &status, 0);
    if (!WIFEXITED(status) || WEXITSTATUS(status) != 0) {
      ++consumerFailures;
    }
  }
  const double elapsedSec = static_cast<double>(monoNowNs() - startNs) / 1e9;

  const double msgPerSec =
      elapsedSec > 0 ? static_cast<double>(totalReceived) / elapsedSec : 0.0;
  const double mibPerSec =
      elapsedSec > 0 ? static_cast<double>(totalBytes) / elapsedSec / (1024.0 * 1024.0) : 0.0;

  std::printf("=== shm_bench mpmc (MPMC, fork) ===\n");
  std::printf("capacity=%zu B messageSize=%zu B producers=%d consumers=%d perProducer=%llu total=%llu\n",
              channel->capacity(), messageSize, producers, consumers,
              static_cast<unsigned long long>(countPerProducer),
              static_cast<unsigned long long>(totalMessages));
  std::printf("received=%llu bytes=%llu elapsed=%.4f s reports=%d sentinels=%d\n",
              static_cast<unsigned long long>(totalReceived),
              static_cast<unsigned long long>(totalBytes), elapsedSec, reports, sentinelsSent);
  std::printf("throughput: %.0f msg/s, %.1f MiB/s\n", msgPerSec, mibPerSec);
  if (totalReceived > 0) {
    std::printf("one-way latency(us): avg=%.3f min=%.3f max=%.3f\n",
                static_cast<double>(latencySumNs) / static_cast<double>(totalReceived) / 1000.0,
                latencyMinNs == UINT64_MAX ? 0.0 : static_cast<double>(latencyMinNs) / 1000.0,
                static_cast<double>(latencyMaxNs) / 1000.0);
  }
  if (producerFailures > 0 || consumerFailures > 0 || totalReceived != totalMessages) {
    std::fprintf(stderr,
                 "mpmc: incomplete run (producerFailures=%d consumerFailures=%d, "
                 "expected %llu messages)\n",
                 producerFailures, consumerFailures,
                 static_cast<unsigned long long>(totalMessages));
    return 1;
  }
  return 0;
}

// ---------------------------------------------------------------------------
// pingpong (SPSC, round-trip latency)
// ---------------------------------------------------------------------------

int runPingpong(int argc, char** argv) {
  size_t messageSize = 64;
  uint64_t count = 100000;
  size_t capacity = 0;

  ArgCursor cur{argc, argv, 2};
  std::string arg;
  while (cur.next(&arg)) {
    if (arg == "--size") {
      messageSize = static_cast<size_t>(std::strtoull(cur.value(arg), nullptr, 10));
    } else if (arg == "--count") {
      count = std::strtoull(cur.value(arg), nullptr, 10);
    } else if (arg == "--capacity") {
      capacity = static_cast<size_t>(std::strtoull(cur.value(arg), nullptr, 10));
    } else {
      std::fprintf(stderr, "pingpong: unknown option %s\n", arg.c_str());
      return 2;
    }
    if (cur.error) return 2;
  }
  if (messageSize == 0 || count == 0) {
    std::fprintf(stderr, "pingpong: invalid arguments (need --size > 0, --count > 0)\n");
    return 2;
  }
  if (capacity == 0) {
    capacity = nextPowerOfTwo(messageSize * 64, 1u << 20);
  }
  if (messageSize > capacity / 2 - 16) {
    std::fprintf(stderr, "pingpong: --size too large for capacity (max %zu)\n",
                 capacity / 2 - 16);
    return 2;
  }

  const std::string base = "/ipc_bench_pp_" + std::to_string(::getpid());
  const std::string nameAB = base + "_a";  // parent -> child
  const std::string nameBA = base + "_b";  // child -> parent
  SharedMemoryChannel::cleanup(nameAB);
  SharedMemoryChannel::cleanup(nameBA);

  SharedMemoryChannel::Options options;
  options.capacityBytes = capacity;
  options.maxMessageSize = messageSize;
  options.mode = Mode::Spsc;
  options.unlinkOnDestroy = true;

  std::unique_ptr<SharedMemoryChannel> chAB;
  std::unique_ptr<SharedMemoryChannel> chBA;
  try {
    options.name = nameAB;
    chAB = SharedMemoryChannel::create(options);
    options.name = nameBA;
    chBA = SharedMemoryChannel::create(options);
  } catch (const std::exception& e) {
    std::fprintf(stderr, "pingpong: create failed: %s\n", e.what());
    return 1;
  }

  const pid_t pid = ::fork();
  if (pid < 0) {
    std::fprintf(stderr, "pingpong: fork failed: %s\n", std::strerror(errno));
    return 1;
  }

  if (pid == 0) {
    // ---- child: echo everything from AB back on BA ---------------------------
    std::unique_ptr<SharedMemoryChannel> ab = openWithRetry(nameAB);
    std::unique_ptr<SharedMemoryChannel> ba = openWithRetry(nameBA);
    if (!ab || !ba) _exit(2);

    std::string message;
    for (;;) {
      const Result r = ab->receive(&message, 5000);
      if (r != Result::Ok) break;
      if (message.empty()) break;  // sentinel
      if (ba->send(message, 5000) != Result::Ok) break;
    }
    _exit(0);
  }

  // ---- parent -----------------------------------------------------------------
  std::string request(messageSize, 'r');
  std::string reply;
  std::vector<uint64_t> rttsNs;
  rttsNs.reserve(static_cast<size_t>(std::min<uint64_t>(count, 500000)));

  const uint64_t startNs = monoNowNs();
  uint64_t completed = 0;
  for (uint64_t i = 0; i < count; ++i) {
    const uint64_t t0 = monoNowNs();
    if (chAB->send(request, 5000) != Result::Ok) break;
    if (chBA->receive(&reply, 5000) != Result::Ok) break;
    const uint64_t rtt = monoNowNs() - t0;
    ++completed;
    if (rttsNs.size() < 500000) rttsNs.push_back(rtt);
  }
  // Stop the child.
  chAB->send(std::string(), 1000);
  int status = 0;
  ::waitpid(pid, &status, 0);
  const double elapsedSec = static_cast<double>(monoNowNs() - startNs) / 1e9;

  std::sort(rttsNs.begin(), rttsNs.end());
  const LatencySummary s = summarize(rttsNs);

  std::printf("=== shm_bench pingpong (SPSC, fork round-trip) ===\n");
  std::printf("capacity=%zu B maxMessageSize=%zu B messageSize=%zu B count=%llu\n",
              chAB->capacity(), chAB->maxMessageSize(), messageSize,
              static_cast<unsigned long long>(count));
  std::printf("completed=%llu elapsed=%.4f s round-trips/s=%.0f\n",
              static_cast<unsigned long long>(completed), elapsedSec,
              elapsedSec > 0 ? static_cast<double>(completed) / elapsedSec : 0.0);
  printLatencyLine(s);
  if (completed != count) {
    std::fprintf(stderr, "pingpong: incomplete run (child %s)\n", exitStatusText(status));
    return 1;
  }
  return 0;
}

void printUsage(const char* prog) {
  std::printf(
      "Usage:\n"
      "  %s throughput [--size 256] [--count 500000] [--capacity 0]\n"
      "  %s mpmc       [--size 256] [--count 50000] [--producers 2] [--consumers 2] [--capacity 0]\n"
      "  %s pingpong   [--size 64]  [--count 100000] [--capacity 0]\n",
      prog, prog, prog);
}

}  // namespace

int main(int argc, char** argv) {
  if (argc < 2) {
    printUsage(argv[0]);
    return 2;
  }
  const std::string cmd = argv[1];
  if (cmd == "throughput") return runThroughput(argc, argv);
  if (cmd == "mpmc") return runMpmc(argc, argv);
  if (cmd == "pingpong") return runPingpong(argc, argv);
  if (cmd == "help" || cmd == "--help" || cmd == "-h") {
    printUsage(argv[0]);
    return 0;
  }
  std::fprintf(stderr, "unknown command: %s\n", cmd.c_str());
  printUsage(argv[0]);
  return 2;
}
