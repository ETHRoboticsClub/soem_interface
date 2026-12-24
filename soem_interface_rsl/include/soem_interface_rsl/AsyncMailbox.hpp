#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <vector>

namespace soem_interface_rsl {

enum class MailboxStatus { Pending, Success, Abort, Timeout, TransportError, Invalid, Unavailable, Cancelled };
inline const char* mailboxStatusName(MailboxStatus status) {
  switch (status) {
    case MailboxStatus::Pending: return "pending";
    case MailboxStatus::Success: return "confirmed";
    case MailboxStatus::Abort: return "SDO abort";
    case MailboxStatus::Timeout: return "mailbox timeout";
    case MailboxStatus::TransportError: return "datagram failed";
    case MailboxStatus::Invalid: return "invalid request or response";
    case MailboxStatus::Unavailable: return "mailbox unavailable (inactive, full, or quarantined)";
    case MailboxStatus::Cancelled: return "bus left OP before completion";
  }
  return "unknown mailbox status";
}
struct MailboxRequest {
  using Ptr = std::shared_ptr<MailboxRequest>;
  // Register: an ESC register read into `registers`; RegisterWrite: `size` (at most 4)
  // bytes of `writeValue`, little endian, written to the register at `index`.
  // Count: a broadcast read whose working counter, in `value`, is the number of
  // slaves that answered; `slave` is 0.
  enum class Kind { Read, Write, Register, RegisterWrite, Count };
  const Kind kind;
  const uint16_t slave, index;
  const uint8_t subindex, size;
  const uint32_t writeValue;
  std::atomic<MailboxStatus> status{MailboxStatus::Pending};
  // Set by a submitter that waits no longer: a request still queued is then never sent.
  std::atomic<bool> abandoned{false};
  // Published by the release store to status; read only after an acquire load.
  uint32_t value{0}, abortCode{0};
  std::array<uint8_t, 32> registers{};
  MailboxRequest(Kind k, uint16_t s, uint16_t i, uint8_t sub, uint8_t n, uint32_t v = 0)
      : kind(k), slave(s), index(i), subindex(sub), size(n), writeValue(v) {}
};

struct MailboxEndpoint { uint16_t writeOffset, writeSize, readOffset, readSize; };
// One datagram in flight. start/poll must never wait for a network response.
class MailboxTransport {
 public:
  virtual ~MailboxTransport() = default;
  virtual MailboxEndpoint endpoint(uint16_t slave) const = 0;
  virtual uint8_t nextCounter(uint16_t slave) = 0;
  virtual bool start(uint16_t slave, uint16_t reg, bool write, const uint8_t* data, uint16_t size) = 0;
  // Broadcast read (BRD) of one ESC register; nothing is copied back.
  virtual bool startCount(uint16_t reg) = 0;
  // -1 pending, otherwise the datagram's WKC. Copies exactly the requested size
  // when the WKC is 1.
  virtual int poll(uint8_t* data) = 0;
  virtual void cancel() = 0;
};

// Expedited CoE only (1..4-byte objects); segmented/complete-access startup
// configuration remains synchronous outside OP. Per tick at most one network
// poll and one datagram start.
// A datagram whose frame is lost, or that the slave does not answer, is sent again where that
// cannot do harm (resume()). An ESC register read whose frame comes back unanswered is not:
// that is its result, a slave off the bus.
class AsyncMailbox {
 public:
  using Clock = std::chrono::steady_clock;
  // SOEM EC_TIMEOUTRXM: transaction lifetime, never a per-cycle blocking wait. It starts
  // when the transaction leaves the queue: a drive that waited for others keeps all of it.
  static constexpr auto kTimeout = std::chrono::microseconds(700000);
  static constexpr size_t kQueueCapacity = 64;
  static constexpr size_t kMaxMailbox = 1486; // SOEM EC_MAXMBX
  explicit AsyncMailbox(MailboxTransport& transport) : transport_(transport) {}

  void enable(size_t slaves) {
    std::lock_guard<std::mutex> lock(mutex_);
    cancelLocked();
    // SAFE_OP/OP transitions do not reset a slave mailbox or resolve late replies.
    poisoned_.resize(slaves + 1, false);
    enabled_ = true;
  }
  void disable() {
    std::lock_guard<std::mutex> lock(mutex_);
    enabled_ = false;
    cancelLocked();
  }
  MailboxRequest::Ptr submit(MailboxRequest::Kind kind, uint16_t slave, uint16_t index,
                             uint8_t sub, uint8_t size, uint32_t value = 0) {
    auto request = std::make_shared<MailboxRequest>(kind, slave, index, sub, size, value);
    std::lock_guard<std::mutex> lock(mutex_);
    const bool count = kind == MailboxRequest::Kind::Count;
    if (!enabled_ || (slave == 0) != count || slave >= poisoned_.size() || (kind == MailboxRequest::Kind::Write && poisoned_[slave]) || queue_.size() >= kQueueCapacity) {
      request->status = MailboxStatus::Unavailable;
    } else if (size == 0 || size > (isCoe(kind) || kind == MailboxRequest::Kind::RegisterWrite ? 4 : 32)) {
      request->status = MailboxStatus::Invalid;
    } else {
      queue_.push_back(request);
    }
    return request;
  }

  void tick(Clock::time_point now = Clock::now()) {
    // Producers cannot make the cyclic owner wait for the queue lock.
    std::unique_lock<std::mutex> lock(mutex_, std::try_to_lock);
    if (!lock || !enabled_) return;
    if (inFlight_) {
      if (now - started_ >= kTimeout) { finish(MailboxStatus::Timeout, sentMailbox_); return; }
      const int result = transport_.poll(buffer_.data());
      const bool lost = result < 0;
      // The bus core repeats an AL control write itself.
      if (lost && (now - datagramStarted_ < kFrameTimeout || active_->kind == MailboxRequest::Kind::RegisterWrite)) return;
      inFlight_ = false;
      if (lost) {
        transport_.cancel();
        resume(false);
      } else if (phase_ == Phase::Count) {
        active_->value = static_cast<uint32_t>(result);
        finish(MailboxStatus::Success);
      } else if (result != 1) {
        resume(result == 0);
        if (!isCoe(active_->kind) || ++unanswered_ >= kUnansweredLimit) finish(MailboxStatus::TransportError, sentMailbox_);
      } else {
        unanswered_ = 0;
        switch (phase_) {
          case Phase::DrainStatus: phase_ = (buffer_[0] & 8) ? Phase::Drain : Phase::SendStatus; break;
          case Phase::Drain: phase_ = Phase::DrainStatus; break;
          case Phase::SendStatus: if (!(buffer_[0] & 8)) phase_ = Phase::Send; break;
          case Phase::Send: phase_ = Phase::ReceiveStatus; break;
          case Phase::ReceiveStatus: if (buffer_[0] & 8) phase_ = Phase::Receive; break;
          case Phase::Receive: consume(); break;
          case Phase::RepeatRead: sm1_ = get16(0) ^ 0x0200; phase_ = Phase::Repeat; break;
          case Phase::Repeat: phase_ = Phase::RepeatAck; break;
          case Phase::RepeatAck: if (!((buffer_[0] ^ (sm1_ >> 8)) & 2)) phase_ = Phase::ReceiveStatus; break;
          case Phase::Register:
            if (active_->kind == MailboxRequest::Kind::Register)
              std::copy_n(buffer_.begin(), active_->size, active_->registers.begin());
            finish(MailboxStatus::Success); break;
          case Phase::Count: break;
        }
      }
      // The reply freed the wire, so the next datagram goes out this tick: one
      // round trip per cyclic update, still never two datagrams in flight.
    }
    if (!active_) {
      if (queue_.empty()) return;
      active_ = queue_.front();
      started_ = now;
      queue_.pop_front();
      if (active_->abandoned) { finish(MailboxStatus::Cancelled); return; }
      if (active_->kind == MailboxRequest::Kind::Write && poisoned_[active_->slave]) { finish(MailboxStatus::Unavailable); return; }
      if (active_->kind == MailboxRequest::Kind::Count) {
        phase_ = Phase::Count;
      } else {
        endpoint_ = transport_.endpoint(active_->slave);
        const bool register_ = active_->kind == MailboxRequest::Kind::Register ||
                               active_->kind == MailboxRequest::Kind::RegisterWrite;
        phase_ = register_ ? Phase::Register : Phase::DrainStatus;
      }
      if (isCoe(active_->kind) && (endpoint_.writeSize < 16 || endpoint_.readSize < 16 ||
          endpoint_.writeSize > buffer_.size() || endpoint_.readSize > buffer_.size())) {
        finish(MailboxStatus::Invalid); return;
      }
    }
    if (now - started_ >= kTimeout) { finish(MailboxStatus::Timeout, sentMailbox_); return; }
    datagramStarted_ = now;
    if (phase_ == Phase::Count) {
      inFlight_ = transport_.startCount(active_->index);
      if (!inFlight_) finish(MailboxStatus::TransportError);
      return;
    }
    buffer_.fill(0);
    uint16_t reg = 0, size = 1;
    bool write = false;
    switch (phase_) {
      case Phase::DrainStatus: case Phase::ReceiveStatus: reg = 0x080d; break; // SM1 status
      case Phase::Drain: case Phase::Receive: reg = endpoint_.readOffset; size = endpoint_.readSize; break;
      case Phase::SendStatus: reg = 0x0805; break; // SM0 status
      case Phase::Send:
        reg = endpoint_.writeOffset; size = endpoint_.writeSize; write = true;
        if (counter_ == 0) counter_ = transport_.nextCounter(active_->slave);
        put16(0, 10); buffer_[5] = 3 | (counter_ << 4); put16(6, 0x2000);
        buffer_[8] = active_->kind == MailboxRequest::Kind::Read ? 0x40 : 0x23 | ((4 - active_->size) << 2);
        put16(9, active_->index); buffer_[11] = active_->subindex;
        for (unsigned i = 0; i < active_->size; ++i) buffer_[12 + i] = active_->writeValue >> (8 * i);
        break;
      case Phase::Register:
        reg = active_->index; size = active_->size;
        write = active_->kind == MailboxRequest::Kind::RegisterWrite;
        if (write)
          for (unsigned i = 0; i < size; ++i) buffer_[i] = active_->writeValue >> (8 * i);
        break;
      case Phase::RepeatRead: reg = 0x080d; size = 2; break; // SM1 status and activation
      case Phase::Repeat: reg = 0x080d; size = 2; write = true; put16(0, sm1_); break;
      case Phase::RepeatAck: reg = 0x080f; break; // SM1 PDI control
      case Phase::Count: break;
    }
    inFlight_ = transport_.start(active_->slave, reg, write, buffer_.data(), size);
    if (inFlight_ && phase_ == Phase::Send) sentMailbox_ = true;
    // Not sent: the same datagram again on the next tick.
    if (!inFlight_ && (!isCoe(active_->kind) || ++unanswered_ >= kUnansweredLimit)) finish(MailboxStatus::TransportError, sentMailbox_);
  }

 private:
  enum class Phase { DrainStatus, Drain, SendStatus, Send, ReceiveStatus, Receive, RepeatRead, Repeat, RepeatAck, Register, Count };
  // A frame is back within a cycle; one still out by then is lost. Long enough that a segment
  // that only stalled, as a simulated one does, answers first.
  static constexpr auto kFrameTimeout = std::chrono::milliseconds(100);
  // Datagrams in a row a slave leaves unanswered before a CoE transfer gives it up as off the
  // bus. Not kTimeout: the AL sweep that tells the core which slave left waits in this queue.
  static constexpr int kUnansweredLimit = 10;
  static bool isCoe(MailboxRequest::Kind kind) {
    return kind == MailboxRequest::Kind::Read || kind == MailboxRequest::Kind::Write;
  }
  void put16(size_t at, uint16_t value) { buffer_[at] = value; buffer_[at+1] = value >> 8; }
  uint16_t get16(size_t at) const { return buffer_[at] | (uint16_t(buffer_[at+1]) << 8); }
  uint32_t get32(size_t at) const { return get16(at) | (uint32_t(get16(at+2)) << 16); }
  // Where the transfer goes on after a datagram without an answer. `refused`: the frame came
  // back with a working counter of 0, so the slave did not act on it. Otherwise it may have.
  void resume(bool refused) {
    switch (phase_) {
      case Phase::Drain: phase_ = Phase::DrainStatus; break;
      case Phase::Send:
        // Refused, the request goes out again with the same counter. Otherwise it does not: a
        // slave that has it might run it twice, or leave the repeat in SM0. The reply tells.
        if (refused) sentMailbox_ = false;
        phase_ = refused ? Phase::SendStatus : Phase::ReceiveStatus;
        break;
      case Phase::Receive:
        // Refused, the reply is still in SM1. Otherwise the slave may have given it away: toggle
        // SM1's repeat request and wait for the slave's acknowledge, as SOEM's ecx_mbxreceive.
        phase_ = refused ? Phase::ReceiveStatus : Phase::RepeatRead;
        break;
      default: break; // a register read, or the same repeat request: harmless twice
    }
  }
  void consume() {
    // Ignore unrelated mailbox traffic, including emergencies, without extending
    // the transaction deadline or mistaking a previous reply for this operation.
    if ((buffer_[5] & 15) != 3 || (buffer_[5] >> 4) != counter_ ||
        (get16(6) >> 12) != 3 || get16(9) != active_->index || buffer_[11] != active_->subindex) {
      phase_ = Phase::ReceiveStatus; return;
    }
    if (get16(0) < 10 || get16(0) + 6 > endpoint_.readSize) {
      finish(MailboxStatus::Invalid, sentMailbox_); return;
    }
    if (buffer_[8] == 0x80) {
      active_->abortCode = get32(12); finish(MailboxStatus::Abort); return;
    }
    if (active_->kind == MailboxRequest::Kind::Write) {
      if (buffer_[8] != 0x60) { finish(MailboxStatus::Invalid, true); return; }
    } else {
      const uint8_t command = buffer_[8];
      if ((command & 0xf3) != 0x43 || 4 - ((command >> 2) & 3) != active_->size) {
        finish(MailboxStatus::Invalid); return;
      }
      active_->value = get32(12);
      if (active_->size < 4) active_->value &= (uint32_t(1) << (8 * active_->size)) - 1;
    }
    finish(MailboxStatus::Success);
  }
  void finish(MailboxStatus status, bool poison = false) {
    transport_.cancel();
    // An answered request went into an empty SM0, and a slave serves its mailbox in order: every
    // earlier request is finished or never arrived.
    const bool answered = isCoe(active_->kind) && (status == MailboxStatus::Success || status == MailboxStatus::Abort);
    if (active_->slave != 0 && (poison || answered)) poisoned_[active_->slave] = poison;
    active_->status.store(status, std::memory_order_release);
    active_.reset(); inFlight_ = false; sentMailbox_ = false;
    counter_ = 0; unanswered_ = 0;
  }
  void cancelLocked() {
    if (active_) finish(MailboxStatus::Cancelled, sentMailbox_);
    for (auto& queued : queue_) queued->status.store(MailboxStatus::Cancelled, std::memory_order_release);
    queue_.clear();
  }
  MailboxTransport& transport_;
  std::mutex mutex_;
  std::deque<MailboxRequest::Ptr> queue_;
  std::vector<bool> poisoned_; // a request's outcome is unknown: no write until a read is answered
  bool enabled_{false}, inFlight_{false}, sentMailbox_{false};
  MailboxRequest::Ptr active_;
  Clock::time_point started_, datagramStarted_;
  Phase phase_{Phase::DrainStatus};
  MailboxEndpoint endpoint_{};
  uint8_t counter_{0}; // of the active request; 0 until it is first sent
  uint16_t sm1_{0};    // SM1 status and activation with the repeat request toggled
  int unanswered_{0};
  std::array<uint8_t, kMaxMailbox> buffer_{};
};
} // namespace soem_interface_rsl
