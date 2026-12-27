#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include "ipc/SharedMemoryChannel.h"

#include <fcntl.h>
#include <pthread.h>
#include <semaphore.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>
#include <ctime>
#include <limits>
#include <stdexcept>
#include <string>
#include <utility>

#include "ChannelLayout.h"

namespace ipc {

namespace {

using internal::ControlBlock;
using internal::RecordHeader;

constexpr char kSemNotEmptySuffix[] = ".ne";  // signaled when data is available
constexpr char kSemNotFullSuffix[] = ".nf";   // signaled when space is available
constexpr size_t kMinCapacity = 4096;

[[noreturn]] void fail(const std::string& what, int err) {
  throw std::runtime_error(what + ": " + std::strerror(err));
}

void validateName(const std::string& name) {
  if (name.size() < 2 || name[0] != '/') {
    throw std::invalid_argument(
        "channel name must start with '/' and be non-empty, e.g. \"/demo_ipc\"");
  }
  if (name.find('/', 1) != std::string::npos) {
    throw std::invalid_argument("channel name must not contain '/' after the leading one");
  }
  if (name.size() > 200) {
    throw std::invalid_argument("channel name too long (max 200 characters)");
  }
}

size_t roundUpPowerOfTwo(size_t value) {
  size_t result = kMinCapacity;
  while (result < value) {
    if (result > (std::numeric_limits<size_t>::max() >> 1)) {
      throw std::invalid_argument("capacityBytes is too large");
    }
    result <<= 1;
  }
  return result;
}

bool isPowerOfTwo(size_t value) { return value != 0 && (value & (value - 1)) == 0; }

// Largest payload that is guaranteed to fit into an empty ring even in the
// worst case: the record does not fit at the tail (header fits) so a wrap
// marker header is written at the tail, plus the record itself at offset 0.
//   worst needed = pad + header + payload, pad <= header + payload - 1
//   => 2 * (header + payload) - 1 <= capacity
size_t maxAllowedMessageSize(size_t capacity) {
  if (capacity <= 2 * sizeof(RecordHeader)) return 0;
  return (capacity + 1) / 2 - sizeof(RecordHeader);
}

// Waits on a semaphore until `deadline`. Uses CLOCK_REALTIME because POSIX
// sem_timedwait is defined against CLOCK_REALTIME.
class Deadline {
 public:
  explicit Deadline(int timeoutMs) : infinite_(timeoutMs < 0) {
    ts_.tv_sec = 0;
    ts_.tv_nsec = 0;
    if (!infinite_) {
      clock_gettime(CLOCK_REALTIME, &ts_);
      if (timeoutMs > 0) {
        ts_.tv_sec += timeoutMs / 1000;
        ts_.tv_nsec += static_cast<long>(timeoutMs % 1000) * 1000000L;
        if (ts_.tv_nsec >= 1000000000L) {
          ts_.tv_sec += 1;
          ts_.tv_nsec -= 1000000000L;
        }
      }
    }
  }

  // Returns true when acquired, false on timeout. Throws on other errors.
  bool wait(sem_t* sem) const {
    for (;;) {
      const int rc = infinite_ ? ::sem_wait(sem) : ::sem_timedwait(sem, &ts_);
      if (rc == 0) return true;
      if (errno == EINTR) continue;
      if (errno == ETIMEDOUT) return false;
      fail("semaphore wait", errno);
    }
  }

 private:
  bool infinite_;
  struct timespec ts_;
};

// Locks a process-shared robust mutex. If the previous owner died inside the
// critical section, the kernel reports EOWNERDEAD; we mark the mutex consistent
// and continue because the ring metadata is only mutated at the very end.
class MutexGuard {
 public:
  explicit MutexGuard(pthread_mutex_t* mutex) : mutex_(mutex) {
    const int rc = ::pthread_mutex_lock(mutex_);
    if (rc == EOWNERDEAD) {
      const int rc2 = ::pthread_mutex_consistent(mutex_);
      if (rc2 != 0) {
        ::pthread_mutex_unlock(mutex_);
        fail("pthread_mutex_consistent", rc2);
      }
    } else if (rc != 0) {
      fail("pthread_mutex_lock", rc);
    }
  }
  ~MutexGuard() { ::pthread_mutex_unlock(mutex_); }

  MutexGuard(const MutexGuard&) = delete;
  MutexGuard& operator=(const MutexGuard&) = delete;

 private:
  pthread_mutex_t* mutex_;
};

}  // namespace

// ---------------------------------------------------------------------------
// Impl
// ---------------------------------------------------------------------------

struct SharedMemoryChannel::Impl {
  enum class DequeueKind { kOk, kEmpty, kBufferTooSmall, kCorrupt };

  struct DequeueResult {
    DequeueKind kind = DequeueKind::kEmpty;
    size_t size = 0;  // payload length (kOk) or required size (kBufferTooSmall)
  };

  std::string name;
  std::string semNotEmptyName;
  std::string semNotFullName;

  int fd = -1;
  void* region = nullptr;
  size_t regionSize = 0;
  uint64_t dataOffset = 0;
  ControlBlock* ctrl = nullptr;
  uint8_t* ring = nullptr;

  sem_t* notEmpty = nullptr;
  sem_t* notFull = nullptr;

  size_t capacity = 0;
  size_t maxMessageSize = 0;
  Mode mode = Mode::Spsc;
  bool creator = false;
  bool unlinkOnDestroy = true;

  // ---- ring operations (no locks inside) -----------------------------------

  // Tries to enqueue one record. Returns false if there is not enough room
  // (would-block). Caller guarantees a single producer at a time (SPSC natural
  // constraint, or MPMC under MutexGuard).
  bool enqueue(const void* data, size_t len) {
    const uint64_t cap = ctrl->capacity;
    const uint64_t mask = ctrl->mask;

    const uint64_t writePos = ctrl->writePos.load(std::memory_order_relaxed);
    const uint64_t readPos = ctrl->readPos.load(std::memory_order_acquire);
    if (writePos < readPos) return false;  // corrupted positions
    const uint64_t used = writePos - readPos;
    if (used > cap) return false;  // corrupted positions
    const uint64_t freeBytes = cap - used;

    const uint64_t offset = writePos & mask;
    const uint64_t tail = cap - offset;

    uint64_t pad = 0;
    bool wrapMarker = false;
    if (tail < sizeof(RecordHeader)) {
      // Not even a header fits at the tail: skip it without a marker.
      pad = tail;
    } else if (tail < sizeof(RecordHeader) + len) {
      // Header fits but the whole record does not: write a wrap marker.
      pad = tail;
      wrapMarker = true;
    }
    const uint64_t needed = pad + sizeof(RecordHeader) + len;
    if (freeBytes < needed) return false;

    const uint64_t seq = ctrl->enqueuedMessages.load(std::memory_order_relaxed) + 1;
    if (pad > 0 && wrapMarker) {
      const RecordHeader marker{0, internal::kFlagWrap, seq};
      std::memcpy(ring + offset, &marker, sizeof marker);
    }

    const uint64_t writeOffset = (pad > 0) ? 0 : offset;
    const RecordHeader hdr{static_cast<uint32_t>(len), 0, seq};
    std::memcpy(ring + writeOffset, &hdr, sizeof hdr);
    if (len > 0) {
      std::memcpy(ring + writeOffset + sizeof hdr, data, len);
    }

    // Publish the fully written record to the consumer.
    ctrl->writePos.store(writePos + needed, std::memory_order_release);
    ctrl->enqueuedMessages.fetch_add(1, std::memory_order_relaxed);
    ctrl->enqueuedBytes.fetch_add(len, std::memory_order_relaxed);
    return true;
  }

  // Tries to dequeue one record into `buf` (cap bytes) or into `*strOut`.
  // On kBufferTooSmall nothing is consumed. Caller guarantees a single consumer
  // at a time (SPSC natural constraint, or MPMC under MutexGuard).
  DequeueResult dequeue(char* buf, size_t bufCap, std::string* strOut) {
    const uint64_t cap = ctrl->capacity;
    const uint64_t mask = ctrl->mask;

    const uint64_t writePos = ctrl->writePos.load(std::memory_order_acquire);
    uint64_t readPos = ctrl->readPos.load(std::memory_order_relaxed);
    if (readPos == writePos) return {DequeueKind::kEmpty, 0};
    if (readPos > writePos) return {DequeueKind::kCorrupt, 0};

    uint64_t offset = readPos & mask;
    uint64_t tail = cap - offset;

    if (tail < sizeof(RecordHeader)) {
      // Producer skipped this tail (cannot hold a header). Because the
      // producer publishes padding and the following record together, there
      // must be a full record after the padding.
      readPos += tail;
      if (readPos >= writePos) return {DequeueKind::kCorrupt, 0};
      offset = 0;
      tail = cap;
    }

    RecordHeader hdr;
    std::memcpy(&hdr, ring + offset, sizeof hdr);
    if ((hdr.flags & internal::kFlagWrap) != 0) {
      readPos += tail;
      if (readPos >= writePos) return {DequeueKind::kCorrupt, 0};
      offset = 0;
      tail = cap;
      std::memcpy(&hdr, ring + offset, sizeof hdr);
      if ((hdr.flags & internal::kFlagWrap) != 0) return {DequeueKind::kCorrupt, 0};
    }

    if (hdr.length > ctrl->maxMessageSize) return {DequeueKind::kCorrupt, 0};
    const uint64_t recordTotal = sizeof(RecordHeader) + static_cast<uint64_t>(hdr.length);
    if (recordTotal > tail) return {DequeueKind::kCorrupt, 0};
    const uint64_t recordEnd = readPos + recordTotal;
    // A published writePos always covers complete records; if it does not,
    // the metadata is corrupted.
    if (recordEnd > writePos) return {DequeueKind::kCorrupt, 0};

    if (strOut != nullptr) {
      strOut->assign(reinterpret_cast<const char*>(ring + offset + sizeof(RecordHeader)),
                     hdr.length);
    } else {
      if (bufCap < hdr.length) {
        return {DequeueKind::kBufferTooSmall, hdr.length};
      }
      if (hdr.length > 0) {
        std::memcpy(buf, ring + offset + sizeof(RecordHeader), hdr.length);
      }
    }

    ctrl->readPos.store(recordEnd, std::memory_order_release);
    ctrl->dequeuedMessages.fetch_add(1, std::memory_order_relaxed);
    ctrl->dequeuedBytes.fetch_add(hdr.length, std::memory_order_relaxed);
    return {DequeueKind::kOk, hdr.length};
  }

  void post(sem_t* sem) const {
    if (::sem_post(sem) != 0) {
      fail("sem_post", errno);
    }
  }
};

// ---------------------------------------------------------------------------
// Factory / lifecycle
// ---------------------------------------------------------------------------

SharedMemoryChannel::SharedMemoryChannel() : impl_(new Impl()) {}

SharedMemoryChannel::~SharedMemoryChannel() {
  if (!impl_) return;
  Impl& m = *impl_;

  if (m.notEmpty != nullptr) {
    ::sem_close(m.notEmpty);
    m.notEmpty = nullptr;
  }
  if (m.notFull != nullptr) {
    ::sem_close(m.notFull);
    m.notFull = nullptr;
  }
  // Unlink before unmapping so no new process can attach; existing mappings in
  // other processes stay valid until they munmap.
  if (m.creator && m.unlinkOnDestroy) {
    ::sem_unlink(m.semNotEmptyName.c_str());
    ::sem_unlink(m.semNotFullName.c_str());
    ::shm_unlink(m.name.c_str());
  }
  if (m.region != nullptr && m.region != MAP_FAILED) {
    ::munmap(m.region, m.regionSize);
    m.region = nullptr;
  }
  if (m.fd >= 0) {
    ::close(m.fd);
    m.fd = -1;
  }
}

void SharedMemoryChannel::cleanup(const std::string& name) {
  if (name.empty()) return;
  ::sem_unlink((name + kSemNotEmptySuffix).c_str());
  ::sem_unlink((name + kSemNotFullSuffix).c_str());
  ::shm_unlink(name.c_str());
}

bool SharedMemoryChannel::exists(const std::string& name) {
  const int fd = ::shm_open(name.c_str(), O_RDWR, 0);
  if (fd < 0) return false;
  ::close(fd);
  return true;
}

std::unique_ptr<SharedMemoryChannel> SharedMemoryChannel::create(const Options& options) {
  validateName(options.name);

  const size_t capacity = roundUpPowerOfTwo(options.capacityBytes);
  const size_t maxByLayout = maxAllowedMessageSize(capacity);
  const size_t maxMessage =
      (options.maxMessageSize == 0) ? capacity / 4 : options.maxMessageSize;
  if (maxMessage == 0 || maxMessage > maxByLayout) {
    throw std::invalid_argument(
        "maxMessageSize must be in [1, capacity/2 - 16] (capacity=" +
        std::to_string(capacity) + ", max allowed=" + std::to_string(maxByLayout) + ")");
  }
  if (maxMessage > std::numeric_limits<uint32_t>::max()) {
    throw std::invalid_argument("maxMessageSize must fit in uint32_t");
  }

  const uint64_t dataOffset = internal::controlBlockSize();
  const size_t totalSize = static_cast<size_t>(dataOffset) + capacity;

  std::unique_ptr<SharedMemoryChannel> self(new SharedMemoryChannel());
  Impl& m = *self->impl_;
  m.name = options.name;
  m.semNotEmptyName = options.name + kSemNotEmptySuffix;
  m.semNotFullName = options.name + kSemNotFullSuffix;
  m.capacity = capacity;
  m.maxMessageSize = maxMessage;
  m.mode = options.mode;
  m.creator = true;
  m.unlinkOnDestroy = options.unlinkOnDestroy;
  m.dataOffset = dataOffset;
  m.regionSize = totalSize;

  // Exclusive creation: refuse to clobber a live channel (or stale objects).
  int fd = ::shm_open(options.name.c_str(), O_RDWR | O_CREAT | O_EXCL, 0666);
  if (fd < 0) {
    const int err = errno;
    if (err == EEXIST) {
      throw std::runtime_error("shared memory '" + options.name +
                               "' already exists; call SharedMemoryChannel::cleanup(name) "
                               "or pick another name");
    }
    fail("shm_open(" + options.name + ")", err);
  }
  m.fd = fd;

  bool semNotEmptyCreated = false;
  bool semNotFullCreated = false;
  try {
    if (::ftruncate(fd, static_cast<off_t>(totalSize)) < 0) {
      fail("ftruncate", errno);
    }
    void* region =
        ::mmap(nullptr, totalSize, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (region == MAP_FAILED) {
      fail("mmap", errno);
    }
    m.region = region;
    m.ctrl = static_cast<ControlBlock*>(region);
    m.ring = static_cast<uint8_t*>(region) + dataOffset;

    // Fresh shm is zero-filled; be explicit and clear every field (including
    // the padding up to dataOffset). The void* cast is intentional: this is
    // POSIX shared memory, not a C++ object under construction, so value
    // initialization would not give the cross-process zeroed layout we need.
    std::memset(static_cast<void*>(m.ctrl), 0, static_cast<size_t>(dataOffset));
    m.ctrl->version.store(internal::kLayoutVersion, std::memory_order_relaxed);
    m.ctrl->mode.store(static_cast<uint32_t>(options.mode), std::memory_order_relaxed);
    m.ctrl->capacity = capacity;
    m.ctrl->mask = capacity - 1;
    m.ctrl->maxMessageSize = maxMessage;
    m.ctrl->dataOffset = dataOffset;
    m.ctrl->writePos.store(0, std::memory_order_relaxed);
    m.ctrl->readPos.store(0, std::memory_order_relaxed);
    m.ctrl->enqueuedMessages.store(0, std::memory_order_relaxed);
    m.ctrl->dequeuedMessages.store(0, std::memory_order_relaxed);
    m.ctrl->enqueuedBytes.store(0, std::memory_order_relaxed);
    m.ctrl->dequeuedBytes.store(0, std::memory_order_relaxed);

    pthread_mutexattr_t attr;
    int rc = ::pthread_mutexattr_init(&attr);
    if (rc != 0) fail("pthread_mutexattr_init", rc);
    rc = ::pthread_mutexattr_setpshared(&attr, PTHREAD_PROCESS_SHARED);
    if (rc == 0) rc = ::pthread_mutexattr_setrobust(&attr, PTHREAD_MUTEX_ROBUST);
    if (rc == 0) rc = ::pthread_mutex_init(&m.ctrl->mutex, &attr);
    ::pthread_mutexattr_destroy(&attr);
    if (rc != 0) fail("pthread_mutex_init", rc);

    m.notEmpty = ::sem_open(m.semNotEmptyName.c_str(), O_CREAT | O_EXCL, 0666, 0);
    if (m.notEmpty == SEM_FAILED) {
      m.notEmpty = nullptr;
      const int err = errno;
      throw std::runtime_error("sem_open(" + m.semNotEmptyName + ") failed: " +
                               std::strerror(err) +
                               " (stale semaphore? call SharedMemoryChannel::cleanup(name))");
    }
    semNotEmptyCreated = true;

    m.notFull = ::sem_open(m.semNotFullName.c_str(), O_CREAT | O_EXCL, 0666, 0);
    if (m.notFull == SEM_FAILED) {
      m.notFull = nullptr;
      const int err = errno;
      throw std::runtime_error("sem_open(" + m.semNotFullName + ") failed: " +
                               std::strerror(err) +
                               " (stale semaphore? call SharedMemoryChannel::cleanup(name))");
    }
    semNotFullCreated = true;

    // Publish the fully initialized control block last.
    m.ctrl->magic.store(internal::kMagic, std::memory_order_release);
  } catch (...) {
    if (m.notEmpty != nullptr) {
      ::sem_close(m.notEmpty);
      m.notEmpty = nullptr;
    }
    if (m.notFull != nullptr) {
      ::sem_close(m.notFull);
      m.notFull = nullptr;
    }
    if (m.region != nullptr && m.region != MAP_FAILED) {
      ::munmap(m.region, totalSize);
      m.region = nullptr;
    }
    if (m.fd >= 0) {
      ::close(m.fd);
      m.fd = -1;
    }
    // This create() call owns the names (shm creation was exclusive).
    ::sem_unlink(m.semNotEmptyName.c_str());
    ::sem_unlink(m.semNotFullName.c_str());
    ::shm_unlink(options.name.c_str());
    (void)semNotEmptyCreated;
    (void)semNotFullCreated;
    throw;
  }

  return self;
}

std::unique_ptr<SharedMemoryChannel> SharedMemoryChannel::open(const std::string& name) {
  validateName(name);

  const int fd = ::shm_open(name.c_str(), O_RDWR, 0);
  if (fd < 0) {
    fail("shm_open(" + name + ")", errno);
  }

  struct stat st;
  if (::fstat(fd, &st) < 0) {
    const int err = errno;
    ::close(fd);
    fail("fstat", err);
  }
  const size_t regionSize = static_cast<size_t>(st.st_size);
  if (regionSize < sizeof(ControlBlock)) {
    ::close(fd);
    throw std::runtime_error("shared memory '" + name + "' is too small (not a channel?)");
  }

  void* region = ::mmap(nullptr, regionSize, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
  if (region == MAP_FAILED) {
    const int err = errno;
    ::close(fd);
    fail("mmap", err);
  }

  auto* ctrl = static_cast<ControlBlock*>(region);
  if (ctrl->magic.load(std::memory_order_acquire) != internal::kMagic) {
    ::munmap(region, regionSize);
    ::close(fd);
    throw std::runtime_error("'" + name +
                             "' is not an initialized SharedMemoryChannel (or is still being created)");
  }
  if (ctrl->version.load(std::memory_order_acquire) != internal::kLayoutVersion) {
    ::munmap(region, regionSize);
    ::close(fd);
    throw std::runtime_error("SharedMemoryChannel '" + name + "' has an incompatible layout version");
  }

  const uint64_t capacity = ctrl->capacity;
  const uint64_t dataOffset = ctrl->dataOffset;
  const uint64_t maxMessage = ctrl->maxMessageSize;
  const uint32_t modeValue = ctrl->mode.load(std::memory_order_acquire);
  const bool headerOk = isPowerOfTwo(static_cast<size_t>(capacity)) &&
                        capacity >= kMinCapacity && ctrl->mask == capacity - 1 &&
                        dataOffset >= sizeof(ControlBlock) &&
                        dataOffset + capacity <= regionSize &&
                        maxMessage >= 1 && maxMessage <= maxAllowedMessageSize(capacity) &&
                        (modeValue == static_cast<uint32_t>(Mode::Spsc) ||
                         modeValue == static_cast<uint32_t>(Mode::Mpmc));
  if (!headerOk) {
    ::munmap(region, regionSize);
    ::close(fd);
    throw std::runtime_error("SharedMemoryChannel '" + name + "' has corrupted metadata");
  }

  std::unique_ptr<SharedMemoryChannel> self(new SharedMemoryChannel());
  Impl& m = *self->impl_;
  m.name = name;
  m.semNotEmptyName = name + kSemNotEmptySuffix;
  m.semNotFullName = name + kSemNotFullSuffix;
  m.fd = fd;
  m.region = region;
  m.regionSize = regionSize;
  m.dataOffset = dataOffset;
  m.ctrl = ctrl;
  m.ring = static_cast<uint8_t*>(region) + dataOffset;
  m.capacity = static_cast<size_t>(capacity);
  m.maxMessageSize = static_cast<size_t>(maxMessage);
  m.mode = static_cast<Mode>(modeValue);
  m.creator = false;

  m.notEmpty = ::sem_open(m.semNotEmptyName.c_str(), 0);
  if (m.notEmpty == SEM_FAILED) {
    m.notEmpty = nullptr;
    const int err = errno;
    ::munmap(region, regionSize);
    ::close(fd);
    m.region = nullptr;
    m.fd = -1;
    fail("sem_open(" + m.semNotEmptyName + ")", err);
  }
  m.notFull = ::sem_open(m.semNotFullName.c_str(), 0);
  if (m.notFull == SEM_FAILED) {
    m.notFull = nullptr;
    const int err = errno;
    ::sem_close(m.notEmpty);
    m.notEmpty = nullptr;
    ::munmap(region, regionSize);
    ::close(fd);
    m.region = nullptr;
    m.fd = -1;
    fail("sem_open(" + m.semNotFullName + ")", err);
  }

  return self;
}

// ---------------------------------------------------------------------------
// send / receive
// ---------------------------------------------------------------------------

Result SharedMemoryChannel::send(const void* data, size_t len, int timeoutMs) {
  Impl& m = *impl_;
  if (len > m.maxMessageSize) {
    throw std::invalid_argument("message length " + std::to_string(len) +
                                " exceeds maxMessageSize " +
                                std::to_string(m.maxMessageSize));
  }
  if (len > 0 && data == nullptr) {
    throw std::invalid_argument("data is null");
  }

  Deadline deadline(timeoutMs);
  for (;;) {
    bool enqueued = false;
    if (m.mode == Mode::Mpmc) {
      MutexGuard guard(&m.ctrl->mutex);
      enqueued = m.enqueue(data, len);
    } else {
      enqueued = m.enqueue(data, len);
    }
    if (enqueued) {
      m.post(m.notEmpty);  // publish wakeup only after writePos is visible
      return Result::Ok;
    }
    if (timeoutMs == 0) {
      return Result::Timeout;
    }
    if (!deadline.wait(m.notFull)) {
      return Result::Timeout;
    }
  }
}

Result SharedMemoryChannel::send(const std::string& message, int timeoutMs) {
  return send(message.data(), message.size(), timeoutMs);
}

Result SharedMemoryChannel::receive(void* buf, size_t bufCap, size_t* outLen, int timeoutMs) {
  Impl& m = *impl_;
  if (outLen != nullptr) *outLen = 0;
  if (buf == nullptr && bufCap > 0) {
    throw std::invalid_argument("buf is null");
  }

  Deadline deadline(timeoutMs);
  for (;;) {
    Impl::DequeueResult res;
    if (m.mode == Mode::Mpmc) {
      MutexGuard guard(&m.ctrl->mutex);
      res = m.dequeue(static_cast<char*>(buf), bufCap, nullptr);
    } else {
      res = m.dequeue(static_cast<char*>(buf), bufCap, nullptr);
    }

    switch (res.kind) {
      case Impl::DequeueKind::kOk:
        if (outLen != nullptr) *outLen = res.size;
        m.post(m.notFull);
        return Result::Ok;
      case Impl::DequeueKind::kBufferTooSmall:
        if (outLen != nullptr) *outLen = res.size;
        // The message stays queued: return the wakeup token so another
        // consumer (or our next call) can pick it up.
        m.post(m.notEmpty);
        return Result::BufferTooSmall;
      case Impl::DequeueKind::kCorrupt:
        throw std::runtime_error("SharedMemoryChannel '" + m.name + "' metadata is corrupted");
      case Impl::DequeueKind::kEmpty:
        break;
    }

    if (timeoutMs == 0) {
      return Result::Timeout;
    }
    if (!deadline.wait(m.notEmpty)) {
      return Result::Timeout;
    }
  }
}

Result SharedMemoryChannel::receive(std::string* out, int timeoutMs) {
  if (out == nullptr) {
    throw std::invalid_argument("out is null");
  }
  Impl& m = *impl_;
  out->clear();

  Deadline deadline(timeoutMs);
  for (;;) {
    Impl::DequeueResult res;
    if (m.mode == Mode::Mpmc) {
      MutexGuard guard(&m.ctrl->mutex);
      res = m.dequeue(nullptr, 0, out);
    } else {
      res = m.dequeue(nullptr, 0, out);
    }

    switch (res.kind) {
      case Impl::DequeueKind::kOk:
        m.post(m.notFull);
        return Result::Ok;
      case Impl::DequeueKind::kCorrupt:
        out->clear();
        throw std::runtime_error("SharedMemoryChannel '" + m.name + "' metadata is corrupted");
      case Impl::DequeueKind::kBufferTooSmall:
      case Impl::DequeueKind::kEmpty:
        break;
    }

    if (timeoutMs == 0) {
      return Result::Timeout;
    }
    if (!deadline.wait(m.notEmpty)) {
      return Result::Timeout;
    }
  }
}

// ---------------------------------------------------------------------------
// Introspection
// ---------------------------------------------------------------------------

const std::string& SharedMemoryChannel::name() const { return impl_->name; }
Mode SharedMemoryChannel::mode() const { return impl_->mode; }
size_t SharedMemoryChannel::capacity() const { return impl_->capacity; }
size_t SharedMemoryChannel::maxMessageSize() const { return impl_->maxMessageSize; }
bool SharedMemoryChannel::isCreator() const { return impl_->creator; }

size_t SharedMemoryChannel::readableBytes() const {
  const ControlBlock* ctrl = impl_->ctrl;
  const uint64_t writePos = ctrl->writePos.load(std::memory_order_acquire);
  const uint64_t readPos = ctrl->readPos.load(std::memory_order_acquire);
  if (writePos < readPos || writePos - readPos > ctrl->capacity) return 0;
  return static_cast<size_t>(writePos - readPos);
}

size_t SharedMemoryChannel::writableBytes() const {
  const size_t used = readableBytes();
  return used > impl_->capacity ? 0 : impl_->capacity - used;
}

SharedMemoryChannel::Stats SharedMemoryChannel::stats() const {
  Stats s;
  const ControlBlock* ctrl = impl_->ctrl;
  s.messagesSent = ctrl->enqueuedMessages.load(std::memory_order_relaxed);
  s.messagesReceived = ctrl->dequeuedMessages.load(std::memory_order_relaxed);
  s.bytesSent = ctrl->enqueuedBytes.load(std::memory_order_relaxed);
  s.bytesReceived = ctrl->dequeuedBytes.load(std::memory_order_relaxed);
  return s;
}

}  // namespace ipc
