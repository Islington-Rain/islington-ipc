// Consumer process for ipc::SharedMemoryChannel.
//
// Attaches to the channel created by ./shm_producer, receives messages until
// either --max messages arrived or no message arrived within --timeout-ms.
//
// Usage:
//   ./shm_consumer [--name /demo_ipc] [--timeout-ms 1000]
//                  [--open-retry-ms 5000] [--max 0]

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <chrono>
#include <string>
#include <thread>

#include "ipc/SharedMemoryChannel.h"

namespace {

uint64_t monoNowNs() {
  struct timespec ts;
  clock_gettime(CLOCK_MONOTONIC, &ts);
  return static_cast<uint64_t>(ts.tv_sec) * 1000000000ULL + static_cast<uint64_t>(ts.tv_nsec);
}

void printUsage(const char* prog) {
  std::printf("Usage: %s [--name /demo_ipc] [--timeout-ms MS] [--open-retry-ms MS] [--max N]\n",
              prog);
}

}  // namespace

int main(int argc, char** argv) {
  std::string name = "/demo_ipc";
  int timeoutMs = 1000;
  int openRetryMs = 5000;
  uint64_t maxMessages = 0;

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
      name = needValue();
    } else if (arg == "--timeout-ms") {
      timeoutMs = std::atoi(needValue());
    } else if (arg == "--open-retry-ms") {
      openRetryMs = std::atoi(needValue());
    } else if (arg == "--max") {
      maxMessages = std::strtoull(needValue(), nullptr, 10);
    } else if (arg == "--help" || arg == "-h") {
      printUsage(argv[0]);
      return 0;
    } else {
      std::fprintf(stderr, "unknown option: %s\n", arg.c_str());
      printUsage(argv[0]);
      return 2;
    }
  }

  // Retry open(): the producer may not have created the channel yet.
  std::unique_ptr<ipc::SharedMemoryChannel> channel;
  const auto retryDeadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(openRetryMs);
  bool printedWait = false;
  std::string lastError;
  for (;;) {
    try {
      channel = ipc::SharedMemoryChannel::open(name);
      break;
    } catch (const std::exception& e) {
      lastError = e.what();
      if (std::chrono::steady_clock::now() >= retryDeadline) {
        std::fprintf(stderr, "consumer: open '%s' failed: %s\n", name.c_str(), lastError.c_str());
        return 1;
      }
      if (!printedWait) {
        std::printf("consumer: waiting for channel '%s' to appear (start ./shm_producer)...\n",
                    name.c_str());
        std::fflush(stdout);
        printedWait = true;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
  }

  std::printf("consumer: attached to '%s' (mode=%s, capacity=%zu B, maxMessageSize=%zu B)\n",
              channel->name().c_str(), channel->mode() == ipc::Mode::Spsc ? "spsc" : "mpmc",
              channel->capacity(), channel->maxMessageSize());

  uint64_t received = 0;
  uint64_t receivedBytes = 0;
  uint64_t latencySumNs = 0;
  uint64_t latencyMaxNs = 0;
  uint64_t previousSeq = 0;
  uint64_t sequenceGaps = 0;
  const uint64_t startNs = monoNowNs();

  std::string message;
  for (;;) {
    const ipc::Result r = channel->receive(&message, timeoutMs);
    if (r == ipc::Result::Timeout) {
      if (received == 0) {
        std::printf("consumer: no message within %d ms, exiting\n", timeoutMs);
      }
      break;
    }
    if (r != ipc::Result::Ok) {
      std::fprintf(stderr, "consumer: receive failed with result %d\n", static_cast<int>(r));
      break;
    }
    if (message.size() < 16) {
      std::fprintf(stderr, "consumer: message too short (%zu bytes)\n", message.size());
      continue;
    }

    uint64_t seq = 0;
    uint64_t sendTs = 0;
    std::memcpy(&seq, message.data(), sizeof seq);
    std::memcpy(&sendTs, message.data() + 8, sizeof sendTs);
    const uint64_t nowNs = monoNowNs();
    const uint64_t latencyNs = nowNs > sendTs ? nowNs - sendTs : 0;

    ++received;
    receivedBytes += message.size();
    latencySumNs += latencyNs;
    if (latencyNs > latencyMaxNs) latencyMaxNs = latencyNs;
    if (previousSeq != 0 && seq != previousSeq + 1) {
      ++sequenceGaps;
    }
    previousSeq = seq;

    if (received <= 3) {
      std::printf("consumer: got #%llu (%zu bytes, seq=%llu, one-way latency=%.2f us): %.16s...\n",
                  static_cast<unsigned long long>(received), message.size(),
                  static_cast<unsigned long long>(seq), static_cast<double>(latencyNs) / 1000.0,
                  message.c_str() + 16);
      std::fflush(stdout);
    }
    if (maxMessages > 0 && received >= maxMessages) {
      break;
    }
  }

  const double elapsedSec = static_cast<double>(monoNowNs() - startNs) / 1e9;
  const ipc::SharedMemoryChannel::Stats stats = channel->stats();
  std::printf("consumer: done: received=%llu messages, %llu bytes in %.3f s (%.0f msg/s, %.2f MiB/s)\n",
              static_cast<unsigned long long>(received),
              static_cast<unsigned long long>(receivedBytes), elapsedSec,
              elapsedSec > 0 ? static_cast<double>(received) / elapsedSec : 0.0,
              elapsedSec > 0 ? static_cast<double>(receivedBytes) / elapsedSec / (1024.0 * 1024.0) : 0.0);
  if (received > 0) {
    std::printf("consumer: one-way latency: avg=%.2f us, max=%.2f us; sequence gaps=%llu\n",
                static_cast<double>(latencySumNs) / static_cast<double>(received) / 1000.0,
                static_cast<double>(latencyMaxNs) / 1000.0,
                static_cast<unsigned long long>(sequenceGaps));
  }
  std::printf("consumer: channel stats: enqueued=%llu (%llu B), dequeued=%llu (%llu B)\n",
              static_cast<unsigned long long>(stats.messagesSent),
              static_cast<unsigned long long>(stats.bytesSent),
              static_cast<unsigned long long>(stats.messagesReceived),
              static_cast<unsigned long long>(stats.bytesReceived));
  return received > 0 ? 0 : 1;
}
