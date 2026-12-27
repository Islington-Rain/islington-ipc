// Unit tests for ipc::SharedMemoryChannel (single process, multiple handles).

#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "ipc/SharedMemoryChannel.h"

using namespace ipc;

static int g_failures = 0;

#define CHECK(cond)                                                                  \
  do {                                                                               \
    if (!(cond)) {                                                                   \
      std::fprintf(stderr, "CHECK FAILED %s:%d: %s\n", __FILE__, __LINE__, #cond);   \
      ++g_failures;                                                                  \
    }                                                                                \
  } while (0)

namespace {

std::string uniqueName(const char* tag) {
  return std::string("/ipc_test_") + tag + "_" + std::to_string(static_cast<long>(::getpid()));
}

SharedMemoryChannel::Options makeOptions(const std::string& name, size_t capacity = 4096,
                                         size_t maxMessage = 0, Mode mode = Mode::Spsc) {
  SharedMemoryChannel::Options opt;
  opt.name = name;
  opt.capacityBytes = capacity;
  opt.maxMessageSize = maxMessage;
  opt.mode = mode;
  opt.unlinkOnDestroy = true;
  return opt;
}

void testBasicAndCleanup() {
  const std::string name = uniqueName("basic");
  SharedMemoryChannel::cleanup(name);

  auto ch = SharedMemoryChannel::create(makeOptions(name));
  CHECK(ch->capacity() == 4096);
  CHECK(ch->maxMessageSize() == 1024);  // default: capacity / 4
  CHECK(ch->mode() == Mode::Spsc);
  CHECK(ch->isCreator());
  CHECK(ch->name() == name);
  CHECK(SharedMemoryChannel::exists(name));
  CHECK(ch->readableBytes() == 0);
  CHECK(ch->writableBytes() == ch->capacity());

  CHECK(ch->send("hello", 5, 0) == Result::Ok);
  CHECK(ch->readableBytes() > 0);

  char buf[64];
  size_t len = 0;
  CHECK(ch->receive(buf, sizeof buf, &len, 0) == Result::Ok);
  CHECK(len == 5);
  CHECK(std::memcmp(buf, "hello", 5) == 0);
  CHECK(ch->receive(buf, sizeof buf, &len, 0) == Result::Timeout);

  // Zero-length messages are valid.
  CHECK(ch->send("", 0, 0) == Result::Ok);
  std::string s = "not empty";
  CHECK(ch->receive(&s, 0) == Result::Ok);
  CHECK(s.empty());

  // String convenience overload.
  CHECK(ch->send(std::string("abc")) == Result::Ok);
  CHECK(ch->receive(&s, 0) == Result::Ok);
  CHECK(s == "abc");

  const SharedMemoryChannel::Stats stats = ch->stats();
  CHECK(stats.messagesSent == 3);
  CHECK(stats.messagesReceived == 3);
  CHECK(stats.bytesSent == 8);
  CHECK(stats.bytesReceived == 8);

  ch.reset();
  CHECK(!SharedMemoryChannel::exists(name));

  // Stale objects can be removed with cleanup() and recreated.
  SharedMemoryChannel::cleanup(name);
  auto recreated = SharedMemoryChannel::create(makeOptions(name));
  CHECK(recreated != nullptr);
  CHECK(SharedMemoryChannel::exists(name));
  SharedMemoryChannel::cleanup(name);  // unlink names while the handle is alive
  CHECK(!SharedMemoryChannel::exists(name));
  recreated.reset();
}

void testCreateValidation() {
  bool threw = false;
  try {
    auto bad = SharedMemoryChannel::create(makeOptions("no_leading_slash"));
  } catch (const std::invalid_argument&) {
    threw = true;
  }
  CHECK(threw);

  threw = false;
  try {
    SharedMemoryChannel::create(makeOptions("/ipc_bad/name"));
  } catch (const std::exception&) {
    threw = true;  // a second '/' is rejected by validateName()
  }
  CHECK(threw);

  const std::string name = uniqueName("validate");
  SharedMemoryChannel::cleanup(name);

  // maxMessageSize must be <= capacity / 2 - 16 = 2032 for a 4096-byte ring.
  threw = false;
  try {
    SharedMemoryChannel::create(makeOptions(name, 4096, 2048));
  } catch (const std::invalid_argument&) {
    threw = true;
  }
  CHECK(threw);

  // capacity is rounded up to a power of two, minimum 4096.
  auto ch = SharedMemoryChannel::create(makeOptions(name, 1, 0));
  CHECK(ch->capacity() == 4096);
  CHECK(ch->maxMessageSize() == 1024);

  // Duplicate create must fail without clobbering the existing channel.
  threw = false;
  try {
    SharedMemoryChannel::create(makeOptions(name));
  } catch (const std::runtime_error&) {
    threw = true;
  }
  CHECK(threw);
  CHECK(ch->send("still alive", 11, 0) == Result::Ok);

  ch.reset();
  CHECK(!SharedMemoryChannel::exists(name));
}

void testSecondHandle() {
  const std::string name = uniqueName("second");
  SharedMemoryChannel::cleanup(name);

  auto producer = SharedMemoryChannel::create(makeOptions(name));
  auto consumer = SharedMemoryChannel::open(name);
  CHECK(!consumer->isCreator());
  CHECK(consumer->capacity() == producer->capacity());
  CHECK(consumer->maxMessageSize() == producer->maxMessageSize());
  CHECK(consumer->mode() == Mode::Spsc);

  CHECK(producer->send("ping", 4, 0) == Result::Ok);
  std::string out;
  CHECK(consumer->receive(&out, 0) == Result::Ok);
  CHECK(out == "ping");

  // Only the creator unlinks.
  consumer.reset();
  CHECK(SharedMemoryChannel::exists(name));
  producer.reset();
  CHECK(!SharedMemoryChannel::exists(name));

  bool threw = false;
  try {
    SharedMemoryChannel::open(name);
  } catch (const std::runtime_error&) {
    threw = true;
  }
  CHECK(threw);
}

void testBufferTooSmallAndOversize() {
  const std::string name = uniqueName("smallbuf");
  SharedMemoryChannel::cleanup(name);
  auto ch = SharedMemoryChannel::create(makeOptions(name, 4096, 512));

  CHECK(ch->send("0123456789", 10, 0) == Result::Ok);
  char small[4];
  size_t need = 0;
  CHECK(ch->receive(small, sizeof small, &need, 0) == Result::BufferTooSmall);
  CHECK(need == 10);
  CHECK(ch->readableBytes() > 0);  // message was NOT consumed

  char big[32];
  size_t len = 0;
  CHECK(ch->receive(big, sizeof big, &len, 0) == Result::Ok);
  CHECK(len == 10);
  CHECK(std::memcmp(big, "0123456789", 10) == 0);

  bool threw = false;
  try {
    ch->send(std::string(513, 'x'), 0);
  } catch (const std::invalid_argument&) {
    threw = true;
  }
  CHECK(threw);

  threw = false;
  try {
    ch->send(nullptr, 3, 0);
  } catch (const std::invalid_argument&) {
    threw = true;
  }
  CHECK(threw);

  ch.reset();
}

void testTimeoutsAndBackpressure() {
  const std::string name = uniqueName("timeout");
  SharedMemoryChannel::cleanup(name);
  auto producer = SharedMemoryChannel::create(makeOptions(name, 4096, 480));
  auto consumer = SharedMemoryChannel::open(name);

  // receive() times out after roughly the requested time.
  std::string out;
  auto t0 = std::chrono::steady_clock::now();
  CHECK(consumer->receive(&out, 60) == Result::Timeout);
  auto waitedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                      std::chrono::steady_clock::now() - t0)
                      .count();
  CHECK(waitedMs >= 40);

  // Fill the ring with 480-byte messages until send would block.
  std::string payload(480, 'p');
  int filled = 0;
  while (producer->trySend(payload.data(), payload.size()) == Result::Ok) {
    ++filled;
    if (filled > 1000) break;
  }
  CHECK(filled > 0);
  CHECK(filled < 1000);

  // Blocking send now times out.
  t0 = std::chrono::steady_clock::now();
  CHECK(producer->send(payload.data(), payload.size(), 60) == Result::Timeout);
  waitedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                 std::chrono::steady_clock::now() - t0)
                 .count();
  CHECK(waitedMs >= 40);

  // Drain everything and verify FIFO order and integrity.
  for (int i = 0; i < filled; ++i) {
    CHECK(consumer->receive(&out, 0) == Result::Ok);
    CHECK(out == payload);
  }
  CHECK(consumer->receive(&out, 0) == Result::Timeout);

  // Space is available again.
  CHECK(producer->send(payload.data(), payload.size(), 0) == Result::Ok);

  consumer.reset();
  producer.reset();
}

void testWrapAroundAndPadding() {
  const std::string name = uniqueName("wrap");
  SharedMemoryChannel::cleanup(name);
  auto producer = SharedMemoryChannel::create(makeOptions(name, 4096, 480));
  auto consumer = SharedMemoryChannel::open(name);

  // Variable sizes (including 0 and the maximum 480) so records repeatedly
  // cross the ring boundary, hit the "tail too small for header" padding path
  // and the "wrap marker" path.
  uint32_t seed = 0x12345678u;
  std::string out;
  for (int i = 0; i < 3000; ++i) {
    seed = seed * 1664525u + 1013904223u;
    const size_t len = seed % 481u;
    std::string msg(len, '\0');
    for (size_t j = 0; j < len; ++j) {
      msg[j] = static_cast<char>((i * 31 + j * 7 + 11) & 0xff);
    }
    CHECK(producer->send(msg.data(), msg.size(), 0) == Result::Ok);
    CHECK(consumer->receive(&out, 0) == Result::Ok);
    CHECK(out.size() == msg.size());
    CHECK(out == msg);
    if (g_failures != 0) break;
  }

  consumer.reset();
  producer.reset();
}

void testBackpressureVariedSizes() {
  const std::string name = uniqueName("backpressure");
  SharedMemoryChannel::cleanup(name);
  auto producer = SharedMemoryChannel::create(makeOptions(name, 4096, 480));
  auto consumer = SharedMemoryChannel::open(name);

  const size_t sizes[3] = {1, 100, 480};
  for (int round = 0; round < 30; ++round) {
    const size_t len = sizes[round % 3];
    const std::string payload(len, static_cast<char>('A' + (round % 26)));

    int sent = 0;
    while (producer->trySend(payload.data(), payload.size()) == Result::Ok) {
      ++sent;
      if (sent > 1000) break;
    }
    CHECK(sent > 0);
    CHECK(sent < 1000);

    int drained = 0;
    std::string out;
    while (consumer->receive(&out, 0) == Result::Ok) {
      CHECK(out == payload);
      ++drained;
    }
    CHECK(drained == sent);
    if (g_failures != 0) break;
  }

  consumer.reset();
  producer.reset();
}

void testMpmcThreads() {
  const std::string name = uniqueName("mpmc");
  SharedMemoryChannel::cleanup(name);

  auto channel = SharedMemoryChannel::create(makeOptions(name, 64 * 1024, 0, Mode::Mpmc));
  CHECK(channel->mode() == Mode::Mpmc);

  const int kProducers = 2;
  const int kConsumers = 2;
  const int kPerProducer = 2000;
  const int kTotal = kProducers * kPerProducer;

  std::vector<std::atomic<uint8_t>> seen(static_cast<size_t>(kTotal));
  for (auto& s : seen) s.store(0, std::memory_order_relaxed);

  std::atomic<int> consumed{0};
  std::atomic<int> duplicates{0};
  std::atomic<int> sendFailures{0};

  auto consumerFn = [&]() {
    std::unique_ptr<SharedMemoryChannel> h;
    try {
      h = SharedMemoryChannel::open(name);
    } catch (const std::exception&) {
      ++duplicates;
      return;
    }
    std::string msg;
    for (;;) {
      if (consumed.load(std::memory_order_relaxed) >= kTotal) break;
      const Result r = h->receive(&msg, 100);
      if (r == Result::Timeout) {
        if (consumed.load(std::memory_order_relaxed) >= kTotal) break;
        continue;
      }
      if (r != Result::Ok) break;
      if (msg.size() < 16) {
        ++duplicates;
        continue;
      }
      uint64_t id = 0;
      std::memcpy(&id, msg.data() + 8, sizeof id);
      if (id < static_cast<uint64_t>(kTotal)) {
        if (seen[static_cast<size_t>(id)].fetch_add(1, std::memory_order_relaxed) != 0) {
          ++duplicates;
        }
      } else {
        ++duplicates;
      }
      consumed.fetch_add(1, std::memory_order_relaxed);
    }
  };

  auto producerFn = [&](int p) {
    std::unique_ptr<SharedMemoryChannel> h;
    try {
      h = SharedMemoryChannel::open(name);
    } catch (const std::exception&) {
      ++sendFailures;
      return;
    }
    for (int i = 0; i < kPerProducer; ++i) {
      std::string msg(16, 'x');
      const uint32_t pi = static_cast<uint32_t>(p);
      const uint32_t seq = static_cast<uint32_t>(i + 1);
      const uint64_t id = static_cast<uint64_t>(p) * kPerProducer + static_cast<uint64_t>(i);
      std::memcpy(&msg[0], &pi, sizeof pi);
      std::memcpy(&msg[4], &seq, sizeof seq);
      std::memcpy(&msg[8], &id, sizeof id);
      if (h->send(msg, 2000) != Result::Ok) {
        ++sendFailures;
        break;
      }
    }
  };

  std::vector<std::thread> threads;
  for (int c = 0; c < kConsumers; ++c) threads.emplace_back(consumerFn);
  for (int p = 0; p < kProducers; ++p) threads.emplace_back(producerFn, p);
  for (auto& t : threads) t.join();

  CHECK(consumed.load() == kTotal);
  CHECK(duplicates.load() == 0);
  CHECK(sendFailures.load() == 0);
  int missing = 0;
  int over = 0;
  for (int id = 0; id < kTotal; ++id) {
    const uint8_t v = seen[static_cast<size_t>(id)].load();
    if (v == 0) ++missing;
    if (v > 1) ++over;
  }
  CHECK(missing == 0);
  CHECK(over == 0);

  channel.reset();
  CHECK(!SharedMemoryChannel::exists(name));
}

}  // namespace

int main() {
  testBasicAndCleanup();
  testCreateValidation();
  testSecondHandle();
  testBufferTooSmallAndOversize();
  testTimeoutsAndBackpressure();
  testWrapAroundAndPadding();
  testBackpressureVariedSizes();
  testMpmcThreads();

  if (g_failures == 0) {
    std::printf("test_shm_channel: ALL PASSED\n");
    return 0;
  }
  std::printf("test_shm_channel: %d FAILURE(S)\n", g_failures);
  return 1;
}
