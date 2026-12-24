#pragma once

#include <pthread.h>

#include <atomic>
#include <cstdint>

// Internal shared-memory layout. This header is NOT installed; it is shared
// between SharedMemoryChannel.cpp and the unit tests.
//
// Region layout:
//
//   offset 0                      dataOffset              dataOffset + capacity
//   +-----------------------------+---------------------------------+
//   | ControlBlock (aligned 64)   | ring buffer (capacity bytes)    |
//   +-----------------------------+---------------------------------+
//
// Ring buffer layout (monotonic 64-bit positions, index = pos & mask):
//
//   [RecordHeader][payload ...][RecordHeader][payload ...] ...
//
// Wrap handling (both sides know capacity, so no shared state is needed):
//   1. If fewer than sizeof(RecordHeader) bytes remain at the tail, the
//      producer skips them (no marker); the consumer also skips them.
//   2. If a header fits at the tail but the whole record does not, the
//      producer writes a RecordHeader{length=0, flags=kFlagWrap} at the tail
//      and starts the record at offset 0; the consumer sees kFlagWrap and
//      skips to offset 0.

namespace ipc {
namespace internal {

constexpr uint64_t kMagic = 0x4950494353484D31ULL;  // "IPC SHM1"
constexpr uint32_t kLayoutVersion = 1;
constexpr uint32_t kFlagWrap = 0x1u;

constexpr uint64_t alignUp(uint64_t value, uint64_t alignment) {
  return (value + alignment - 1) & ~(alignment - 1);
}

struct RecordHeader {
  uint32_t length;
  uint32_t flags;
  uint64_t sequence;
};
static_assert(sizeof(RecordHeader) == 16, "RecordHeader must be 16 bytes");

struct alignas(64) ControlBlock {
  // -- immutable after create (published by the release store of magic) ------
  std::atomic<uint64_t> magic;
  std::atomic<uint32_t> version;
  std::atomic<uint32_t> mode;  // ipc::Mode as uint32_t
  uint64_t capacity;           // power of two
  uint64_t mask;               // capacity - 1
  uint64_t maxMessageSize;
  uint64_t dataOffset;         // byte offset of the ring from region start

  // -- ring positions (monotonic bytes) --------------------------------------
  // One cache line each to avoid false sharing between producer and consumer.
  alignas(64) std::atomic<uint64_t> writePos;  // published end of enqueued data
  alignas(64) std::atomic<uint64_t> readPos;   // published end of consumed data

  // -- statistics (relaxed counters) ------------------------------------------
  alignas(64) std::atomic<uint64_t> enqueuedMessages;
  alignas(64) std::atomic<uint64_t> dequeuedMessages;
  alignas(64) std::atomic<uint64_t> enqueuedBytes;
  alignas(64) std::atomic<uint64_t> dequeuedBytes;

  // -- MPMC lock ---------------------------------------------------------------
  // Process-shared, robust: if an owner dies inside the critical section the
  // next locker gets EOWNERDEAD and marks the mutex consistent. The ring
  // metadata stays consistent because writePos/readPos are advanced only at
  // the very end of the critical section.
  alignas(64) pthread_mutex_t mutex;
};

inline uint64_t controlBlockSize() {
  return alignUp(sizeof(ControlBlock), 64);
}

}  // namespace internal
}  // namespace ipc
