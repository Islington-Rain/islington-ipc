#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>

// SharedMemoryChannel: a POSIX shared-memory ring-buffer channel with
// variable-length messages and named-semaphore blocking.
//
//   Producer process                        Consumer process
//   -----------------                       ----------------
//   shm_open + mmap  <--- same object --->  shm_open + mmap
//   send(msg)            ring buffer        receive(msg)
//                        ^              ^
//              sem "not empty"    sem "not full"
//
// Modes:
//   - Mode::Spsc : one producer endpoint + one consumer endpoint. Lock-free
//                  single-producer/single-consumer ring buffer (atomics with
//                  acquire/release). Each endpoint must be used by one thread
//                  at a time.
//   - Mode::Mpmc : multiple producer endpoints and consumer endpoints, in the
//                  same or different processes. A process-shared robust mutex
//                  inside the shared memory serializes access, the semaphores
//                  gate blocking.
//
// Blocking / timeouts:
//   timeoutMs < 0  block until the operation can proceed
//   timeoutMs == 0 non-blocking: return Result::Timeout if it would block
//   timeoutMs > 0  wait up to timeoutMs milliseconds
//
// Error handling:
//   - Setup errors (create/open) and fatal runtime errors throw
//     std::runtime_error.
//   - Invalid arguments (message too large, null pointer) throw
//     std::invalid_argument.
//   - Timeouts / would-block are reported via Result::Timeout.
//   - A detection of corrupted metadata throws std::runtime_error.

namespace ipc {

enum class Mode : uint32_t {
  Spsc = 0,  // single producer, single consumer (lock-free)
  Mpmc = 1,  // multi producer, multi consumer (robust process-shared mutex)
};

enum class Result : uint32_t {
  Ok = 0,
  Timeout = 1,        // timed out / would block, nothing was transferred
  BufferTooSmall = 2, // receive(): bufCap < next message size; message NOT consumed
};

class SharedMemoryChannel {
 public:
  struct Options {
    // POSIX shared memory name: must start with '/' and contain no other '/',
    // e.g. "/demo_ipc". Recommended length <= 200 (semaphore names append a suffix).
    std::string name;

    // Ring capacity in bytes. Rounded up to a power of two; minimum 4096.
    size_t capacityBytes = 1 << 20;  // 1 MiB

    // Maximum payload bytes per message. 0 => capacityBytes / 4.
    // Must be <= capacity / 2 - 16 (see README "ring layout" for why).
    size_t maxMessageSize = 0;

    // Only used by create(); open() reads the mode from shared memory.
    Mode mode = Mode::Spsc;

    // If true, the creator unlinks the shm object and both semaphores when the
    // creator's handle is destroyed. Processes that already opened the channel
    // keep working on their existing mappings/handles.
    bool unlinkOnDestroy = true;
  };

  struct Stats {
    uint64_t messagesSent = 0;      // total enqueued (all producers)
    uint64_t messagesReceived = 0;  // total dequeued (all consumers)
    uint64_t bytesSent = 0;         // payload bytes enqueued
    uint64_t bytesReceived = 0;     // payload bytes dequeued
  };

  // Creates a new channel. Throws std::runtime_error if the shm/semaphore name
  // already exists (use cleanup() for stale objects) or on OS errors.
  static std::unique_ptr<SharedMemoryChannel> create(const Options& options);

  // Attaches to an existing channel created by another process (or handle).
  // Throws std::runtime_error if it does not exist / is not initialized yet.
  static std::unique_ptr<SharedMemoryChannel> open(const std::string& name);

  // True if the shared memory object exists.
  static bool exists(const std::string& name);

  // Best-effort unlink of the shm object and both semaphores. Useful to remove
  // stale objects left behind by a crashed creator.
  static void cleanup(const std::string& name);

  ~SharedMemoryChannel();

  SharedMemoryChannel(const SharedMemoryChannel&) = delete;
  SharedMemoryChannel& operator=(const SharedMemoryChannel&) = delete;

  // Enqueues one whole message (atomic: either fully enqueued or not at all).
  // len may be 0 (empty message, header-only record).
  Result send(const void* data, size_t len, int timeoutMs = -1);
  Result send(const std::string& message, int timeoutMs = -1);

  // Dequeues one whole message into buf.
  // If bufCap is smaller than the next message, the message is NOT consumed,
  // Result::BufferTooSmall is returned and *outLen is set to the required size.
  Result receive(void* buf, size_t bufCap, size_t* outLen, int timeoutMs = -1);

  // Convenience overload: resizes *out to fit the next message.
  Result receive(std::string* out, int timeoutMs = -1);

  Result trySend(const void* data, size_t len) { return send(data, len, 0); }
  Result tryReceive(void* buf, size_t bufCap, size_t* outLen) {
    return receive(buf, bufCap, outLen, 0);
  }

  const std::string& name() const;
  Mode mode() const;
  size_t capacity() const;
  size_t maxMessageSize() const;
  bool isCreator() const;

  // Approximate snapshot of the ring occupancy in bytes (includes record
  // headers and wrap padding, so it can be slightly larger than payload bytes).
  size_t readableBytes() const;
  size_t writableBytes() const;

  Stats stats() const;

 private:
  struct Impl;
  SharedMemoryChannel();
  std::unique_ptr<Impl> impl_;
};

}  // namespace ipc
