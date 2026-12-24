// Producer process for ipc::SharedMemoryChannel.
//
// Message format used by the demo (size >= 16 bytes):
//   [0..7]   uint64 sequence number (1-based)
//   [8..15]  uint64 send timestamp (CLOCK_MONOTONIC, nanoseconds)
//   [16..]   deterministic filler bytes
//
// Usage:
//   ./shm_producer [--name /demo_ipc] [--count 10000] [--size 256]
//                  [--capacity 1048576] [--mode spsc|mpmc]
//                  [--interval-us 0] [--wait-ms 500] [--timeout-ms 5000]
//                  [--force]
//
// Run ./shm_consumer in another terminal while this is running (the producer
// creates the channel, waits --wait-ms for a consumer to attach, then sends).

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>
#include <utility>

#include "ipc/SharedMemoryChannel.h"

namespace {

constexpr size_t kMinPayload = 16;

struct Config {
  std::string name = "/demo_ipc";
  uint64_t count = 10000;
  size_t size = 256;
  size_t capacity = 1u << 20;
  ipc::Mode mode = ipc::Mode::Spsc;
  int intervalUs = 0;
  int waitMs = 500;
  int timeoutMs = 5000;
  bool force = false;
};

void printUsage(const char* prog) {
  std::printf(
      "Usage: %s [--name /demo_ipc] [--count N] [--size BYTES] [--capacity BYTES]\n"
      "          [--mode spsc|mpmc] [--interval-us US] [--wait-ms MS]\n"
      "          [--timeout-ms MS] [--force]\n",
      prog);
}

uint64_t monoNowNs() {
  struct timespec ts;
  clock_gettime(CLOCK_MONOTONIC, &ts);
  return static_cast<uint64_t>(ts.tv_sec) * 1000000000ULL + static_cast<uint64_t>(ts.tv_nsec);
}

}  // namespace

int main(int argc, char** argv) {
  Config cfg;
  for (int i = 1; i < argc; ++i) {
    const std::string arg = argv[i];
    auto needValue = [&]() -> const char* {
      if (i + 1 >= argc) {
        std::fprintf(stderr, "missing value for %s\n", arg.c_str());
        std::exit(2);
      }
      return argv[++i];
    };
    if (arg == "--name") {
      cfg.name = needValue();
    } else if (arg == "--count") {
      cfg.count = std::strtoull(needValue(), nullptr, 10);
    } else if (arg == "--size") {
      cfg.size = static_cast<size_t>(std::strtoull(needValue(), nullptr, 10));
    } else if (arg == "--capacity") {
      cfg.capacity = static_cast<size_t>(std::strtoull(needValue(), nullptr, 10));
    } else if (arg == "--mode") {
      const std::string mode = needValue();
      if (mode == "spsc") {
        cfg.mode = ipc::Mode::Spsc;
      } else if (mode == "mpmc") {
        cfg.mode = ipc::Mode::Mpmc;
      } else {
        std::fprintf(stderr, "unknown mode: %s (expected spsc or mpmc)\n", mode.c_str());
        return 2;
      }
    } else if (arg == "--interval-us") {
      cfg.intervalUs = std::atoi(needValue());
    } else if (arg == "--wait-ms") {
      cfg.waitMs = std::atoi(needValue());
    } else if (arg == "--timeout-ms") {
      cfg.timeoutMs = std::atoi(needValue());
    } else if (arg == "--force") {
      cfg.force = true;
    } else if (arg == "--help" || arg == "-h") {
      printUsage(argv[0]);
      return 0;
    } else {
      std::fprintf(stderr, "unknown option: %s\n", arg.c_str());
      printUsage(argv[0]);
      return 2;
    }
  }

  if (cfg.count == 0 || cfg.size < kMinPayload) {
    std::fprintf(stderr, "invalid arguments: --count must be > 0 and --size must be >= %zu\n",
                 kMinPayload);
    return 2;
  }

  if (cfg.force) {
    ipc::SharedMemoryChannel::cleanup(cfg.name);
  }

  ipc::SharedMemoryChannel::Options options;
  options.name = cfg.name;
  options.capacityBytes = cfg.capacity;
  options.mode = cfg.mode;
  options.unlinkOnDestroy = true;

  std::unique_ptr<ipc::SharedMemoryChannel> channel;
  try {
    channel = ipc::SharedMemoryChannel::create(options);
  } catch (const std::exception& e) {
    std::fprintf(stderr, "create channel failed: %s\n", e.what());
    return 1;
  }

  std::printf("producer: created channel '%s' (mode=%s, capacity=%zu B, maxMessageSize=%zu B)\n",
              channel->name().c_str(), channel->mode() == ipc::Mode::Spsc ? "spsc" : "mpmc",
              channel->capacity(), channel->maxMessageSize());
  if (cfg.size > channel->maxMessageSize()) {
    std::fprintf(stderr, "--size %zu exceeds channel maxMessageSize %zu\n", cfg.size,
                 channel->maxMessageSize());
    return 2;
  }

  if (cfg.waitMs > 0) {
    std::printf("producer: waiting %d ms for a consumer to attach (start ./shm_consumer now)...\n",
                cfg.waitMs);
    std::fflush(stdout);
    std::this_thread::sleep_for(std::chrono::milliseconds(cfg.waitMs));
  }

  std::string message(cfg.size, 'x');
  uint64_t sent = 0;
  uint64_t sentBytes = 0;
  const uint64_t startNs = monoNowNs();

  for (uint64_t i = 1; i <= cfg.count; ++i) {
    const uint64_t seq = i;
    const uint64_t sendTs = monoNowNs();
    std::memcpy(&message[0], &seq, sizeof seq);
    std::memcpy(&message[8], &sendTs, sizeof sendTs);
    for (size_t p = kMinPayload; p < message.size(); ++p) {
      message[p] = static_cast<char>('A' + (i + p) % 26);
    }

    const ipc::Result r = channel->send(message, cfg.timeoutMs);
    if (r != ipc::Result::Ok) {
      std::fprintf(stderr,
                   "producer: send timed out after %llu messages (is a consumer running?)\n",
                   static_cast<unsigned long long>(sent));
      break;
    }
    ++sent;
    sentBytes += message.size();

    if (sent <= 3 || sent == cfg.count) {
      std::printf("producer: sent #%llu (%zu bytes)\n", static_cast<unsigned long long>(sent),
                  message.size());
      std::fflush(stdout);
    }
    if (cfg.intervalUs > 0) {
      std::this_thread::sleep_for(std::chrono::microseconds(cfg.intervalUs));
    }
  }

  const double elapsedSec = static_cast<double>(monoNowNs() - startNs) / 1e9;
  const ipc::SharedMemoryChannel::Stats stats = channel->stats();
  std::printf("producer: done: sent=%llu messages, %llu bytes in %.3f s (%.0f msg/s, %.2f MiB/s)\n",
              static_cast<unsigned long long>(sent),
              static_cast<unsigned long long>(sentBytes), elapsedSec,
              elapsedSec > 0 ? static_cast<double>(sent) / elapsedSec : 0.0,
              elapsedSec > 0 ? static_cast<double>(sentBytes) / elapsedSec / (1024.0 * 1024.0) : 0.0);
  std::printf("producer: channel stats: enqueued=%llu (%llu B), dequeued=%llu (%llu B)\n",
              static_cast<unsigned long long>(stats.messagesSent),
              static_cast<unsigned long long>(stats.bytesSent),
              static_cast<unsigned long long>(stats.messagesReceived),
              static_cast<unsigned long long>(stats.bytesReceived));
  std::printf("producer: exiting; creator unlinks '%s' on exit (attached consumers can still drain)\n",
              cfg.name.c_str());
  return sent == cfg.count ? 0 : 1;
}
