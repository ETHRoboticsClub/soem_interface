#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <optional>
#include <vector>

namespace soem_interface_rsl {

enum class MailboxStatus { Pending, Success, Abort, Timeout, TransportError, NotSent, Invalid, Unavailable, Cancelled, Busy };
inline const char* mailboxStatusName(MailboxStatus status) {
  switch (status) {
    case MailboxStatus::Pending: return "pending";
    case MailboxStatus::Success: return "confirmed";
    case MailboxStatus::Abort: return "SDO abort";
    case MailboxStatus::Timeout: return "mailbox timeout";
    case MailboxStatus::TransportError: return "datagram failed";
    case MailboxStatus::NotSent: return "datagram not sent";
    case MailboxStatus::Invalid: return "invalid request or response";
    case MailboxStatus::Unavailable: return "mailbox unavailable (inactive, full, or its slave stopped answering)";
    case MailboxStatus::Cancelled: return "bus left OP before completion";
    case MailboxStatus::Busy: return "no answer while the slave may still be storing its parameters";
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
  // Gives the datagram in flight up while its reply may still come. That reply must never be
  // taken for a later datagram's. False: it cannot be given up now, keep polling.
  virtual bool abandon() { cancel(); return true; }
};

// Expedited CoE only (1..4-byte objects); segmented/complete-access startup
// configuration remains synchronous outside OP. Per tick at most one network
// poll and one datagram start.
class AsyncMailbox {
 public:
  using Clock = std::chrono::steady_clock;
  // SOEM EC_TIMEOUTRXM: transaction lifetime from its first datagram, never a per-cycle
  // blocking wait. A request that waited as long for its turn is not sent any more.
  static constexpr auto kTimeout = std::chrono::microseconds(700000);
  static constexpr auto kLongestPending = 2 * kTimeout;
  // A slave may answer a store (0x1010) only once its memory is written, and nothing before. For
  // so long its silence is Busy, not Timeout. No document bounds the time; others' are 2 to 3 s.
  static constexpr auto kLongestSave = std::chrono::seconds(3);
  // Cycles a register read or a slave count waits for its reply; lost, it is sent again.
  // A reply is there one cycle after its datagram, so four more leave room for a late one,
  // and two lost in a row still fit into the 100 ms a drive's feedback stays valid: a round
  // over 25 slaves is 28 of its 50 cycles at 2 ms. A register write changes the slave, and
  // keeps kTimeout.
  static constexpr int kReplyCycles = 5;
  // Cycles without any reply until an SDO's datagram counts as lost: 100 ms at 2 ms, as long as a
  // drive's feedback stays valid. Its status reads are sent again every kReplyCycles in between; a
  // mailbox write or read is not, its repetition is up to the caller.
  static constexpr int kLostCycles = 50;
  // Replies in a row that the slave had no part in (working counter 0) until it counts as gone.
  static constexpr int kGoneReplies = 3;
  // Requests in a row that a slave took and left unanswered for kTimeout, while it answered
  // the status reads, until its mailbox is not used any more. A lost datagram is not one.
  static constexpr int kUnansweredUntilDead = 2;
  static constexpr size_t kQueueCapacity = 64;
  static constexpr size_t kMaxMailbox = 1486; // SOEM EC_MAXMBX
  explicit AsyncMailbox(MailboxTransport& transport) : transport_(transport) {}

  void enable(size_t slaves) {
    std::lock_guard<std::mutex> lock(mutex_);
    cancelLocked();
    // SAFE_OP/OP transitions do not reset a slave mailbox.
    unanswered_.resize(slaves + 1, 0);
    // Before OP the synchronous calls may have left a reply behind.
    unsettled_.assign(slaves + 1, true);
    settling_.resize(slaves + 1, 0);
    savedAt_.resize(slaves + 1);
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
    if (!enabled_ || (slave == 0) != count || slave >= unanswered_.size() || (isCoe(kind) && dead(slave)) || queue_.size() >= kQueueCapacity) {
      request->status = MailboxStatus::Unavailable;
    } else if (size == 0 || size > (isCoe(kind) || kind == MailboxRequest::Kind::RegisterWrite ? 4 : 32)) {
      request->status = MailboxStatus::Invalid;
    } else {
      queue_.push_back({request, Clock::now()});
    }
    return request;
  }

  void tick(Clock::time_point now = Clock::now()) {
    // Producers cannot make the cyclic owner wait for the queue lock.
    std::unique_lock<std::mutex> lock(mutex_, std::try_to_lock);
    if (!lock || !enabled_) return;
    if (inFlight_) {
      if (now - started_ >= kTimeout) { expire(now); return; }
      const int result = transport_.poll(buffer_.data());
      if (result < 0) {
        ++polls_;
        ++silentCycles_;
        if (active_->kind == MailboxRequest::Kind::RegisterWrite ||
            (polls_ < replyCycles() && silentCycles_ < kLostCycles) || !transport_.abandon()) return;
        inFlight_ = false;
        if (isCoe(active_->kind)) lost(silentCycles_ >= kLostCycles); else finish(MailboxStatus::Timeout);
        startNext(now);
        return;
      }
      inFlight_ = false;
      if (phase_ == Phase::Count) {
        active_->value = static_cast<uint32_t>(result);
        finish(MailboxStatus::Success);
      } else if (result != 1) {
        silentCycles_ = 0;
        lost(++lostInARow_ >= kGoneReplies);
      } else {
        lostInARow_ = silentCycles_ = 0;
        switch (phase_) {
          case Phase::DrainStatus: phase_ = (buffer_[0] & 8) ? Phase::Drain : Phase::SendStatus; break;
          case Phase::Drain: phase_ = Phase::DrainStatus; break;
          case Phase::SendStatus: if (!(buffer_[0] & 8)) phase_ = Phase::Send; break;
          case Phase::Send: phase_ = Phase::ReceiveStatus; break;
          case Phase::ReceiveStatus: if (buffer_[0] & 8) phase_ = Phase::Receive; else sawNoReply_ = true; break;
          case Phase::Receive: consume(now); break;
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
    startNext(now);
  }

  // Sends a request submitted after this cycle's tick, unless the tick already sent one.
  void startIfIdle(Clock::time_point now = Clock::now()) {
    std::unique_lock<std::mutex> lock(mutex_, std::try_to_lock);
    if (lock && enabled_ && !inFlight_ && !active_) startNext(now);
  }

 private:
  void startNext(Clock::time_point now) {
    if (!active_) {
      if (queue_.empty()) return;
      active_ = queue_.front().request;
      const bool stale = now - queue_.front().queued >= kTimeout;
      started_ = now;
      queue_.pop_front();
      if (stale) { finish(MailboxStatus::NotSent); return; }
      if (isCoe(active_->kind) && dead(active_->slave)) { finish(MailboxStatus::Unavailable); return; }
      if (active_->kind == MailboxRequest::Kind::Count) {
        phase_ = Phase::Count;
      } else {
        endpoint_ = transport_.endpoint(active_->slave);
        const bool register_ = active_->kind == MailboxRequest::Kind::Register ||
                               active_->kind == MailboxRequest::Kind::RegisterWrite;
        phase_ = register_ ? Phase::Register : Phase::DrainStatus;
        probing_ = !register_ && unsettled_[active_->slave];
      }
      if (isCoe(active_->kind) && (endpoint_.writeSize < 16 || endpoint_.readSize < 16 ||
          endpoint_.writeSize > buffer_.size() || endpoint_.readSize > buffer_.size())) {
        finish(MailboxStatus::Invalid); return;
      }
    }
    if (now - started_ >= kTimeout) { expire(now); return; }
    if (phase_ == Phase::Count) {
      inFlight_ = transport_.startCount(active_->index);
      polls_ = 0;
      if (!inFlight_) finish(MailboxStatus::NotSent);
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
        if (probing_) settling_[active_->slave] = (settling_[active_->slave] + 1) % kSettling.size();
        put16(0, 10); buffer_[5] = 3 | (transport_.nextCounter(active_->slave) << 4); put16(6, 0x2000);
        buffer_[8] = reading() ? 0x40 : 0x23 | ((4 - active_->size) << 2);
        put16(9, object().index); buffer_[11] = object().subindex;
        if (reading()) break;
        for (unsigned i = 0; i < active_->size; ++i) buffer_[12 + i] = active_->writeValue >> (8 * i);
        if (active_->index == kStoreParameters) savedAt_[active_->slave] = now;
        break;
      case Phase::Register:
        reg = active_->index; size = active_->size;
        write = active_->kind == MailboxRequest::Kind::RegisterWrite;
        if (write)
          for (unsigned i = 0; i < size; ++i) buffer_[i] = active_->writeValue >> (8 * i);
        break;
      case Phase::Count: break;
    }
    inFlight_ = transport_.start(active_->slave, reg, write, buffer_.data(), size);
    polls_ = 0;
    if (inFlight_ && phase_ == Phase::Send) sentMailbox_ = unsettled_[active_->slave] = true;
    // An SDO whose request went out is not unsent: its outcome is unknown.
    if (!inFlight_) finish(sentMailbox_ ? MailboxStatus::TransportError : MailboxStatus::NotSent);
  }

  struct Object { uint16_t index; uint8_t subindex; };
  // A late reply to an earlier request for the same object looks like the one to this request:
  // the counter does not tell, a slave may number its replies itself. A slave answers in order, so
  // after a request without an answer one of these constants is read first, and its answer proves
  // that no older one is to come. In turn, so that a late answer to the last such read is not
  // taken for this one's. Nothing else may read them in OP. An abort is an answer too.
  static constexpr std::array<Object, 4> kSettling{{{0x1000, 0}, {0x1018, 1}, {0x1018, 2}, {0x1018, 3}}};
  static constexpr uint16_t kStoreParameters = 0x1010;
  Object object() const {
    return probing_ ? kSettling[settling_[active_->slave]] : Object{active_->index, active_->subindex};
  }
  bool reading() const { return probing_ || active_->kind == MailboxRequest::Kind::Read; }
  enum class Phase { DrainStatus, Drain, SendStatus, Send, ReceiveStatus, Receive, Register, Count };
  static bool isCoe(MailboxRequest::Kind kind) {
    return kind == MailboxRequest::Kind::Read || kind == MailboxRequest::Kind::Write;
  }
  bool dead(uint16_t slave) const { return unanswered_[slave] >= kUnansweredUntilDead; }
  int replyCycles() const {
    return phase_ == Phase::Send || phase_ == Phase::Drain || phase_ == Phase::Receive ? kLostCycles : kReplyCycles;
  }
  // The datagram or its reply did not arrive. A status read changes nothing and goes out again,
  // and a drained message is of no interest. After a lost Send the slave may or may not hold the
  // request, and a lost Receive has emptied its mailbox: the caller decides about another
  // request, and kSettling keeps a reply to this one apart.
  void lost(bool forGood) {
    const bool repeat = isCoe(active_->kind) && phase_ != Phase::Send && phase_ != Phase::Receive;
    if (!repeat || forGood) { finish(MailboxStatus::TransportError); return; }
    if (phase_ == Phase::Drain) phase_ = Phase::DrainStatus;
  }
  void expire(Clock::time_point now) {
    if (!isCoe(active_->kind)) { finish(MailboxStatus::Timeout); return; }
    // The slave kept us waiting only if its last status reads arrived.
    if (lostInARow_ > 0 || silentCycles_ >= kReplyCycles) { finish(MailboxStatus::TransportError); return; }
    const auto& saved = savedAt_[active_->slave];
    if (saved && now - *saved < kLongestSave) { finish(MailboxStatus::Busy); return; }
    if (sentMailbox_ && sawNoReply_) ++unanswered_[active_->slave];
    finish(MailboxStatus::Timeout);
  }
  struct Queued { MailboxRequest::Ptr request; Clock::time_point queued; };
  void put16(size_t at, uint16_t value) { buffer_[at] = value; buffer_[at+1] = value >> 8; }
  uint16_t get16(size_t at) const { return buffer_[at] | (uint16_t(buffer_[at+1]) << 8); }
  uint32_t get32(size_t at) const { return get16(at) | (uint32_t(get16(at+2)) << 16); }
  // Unrelated traffic, emergencies included, is ignored without extending the deadline.
  bool answers() const {
    const uint8_t command = buffer_[8] & 0xe0;
    return (buffer_[5] & 15) == 3 && (get16(6) >> 12) == 3 && get16(9) == object().index &&
           buffer_[11] == object().subindex && (command == 0x80 || command == (reading() ? 0x40 : 0x60));
  }
  void consume(Clock::time_point now) {
    if (!answers()) { phase_ = Phase::ReceiveStatus; return; }
    unanswered_[active_->slave] = 0;
    unsettled_[active_->slave] = false;
    savedAt_[active_->slave].reset();
    if (probing_) {
      probing_ = sentMailbox_ = sawNoReply_ = false;
      // A slave this slow would not answer the request in what is left: the next one is sent at once.
      if (now - started_ > kTimeout / 2) { finish(MailboxStatus::NotSent); return; }
      phase_ = Phase::SendStatus;
      return;
    }
    if (get16(0) < 10 || get16(0) + 6 > endpoint_.readSize) {
      finish(MailboxStatus::Invalid); return;
    }
    if (buffer_[8] == 0x80) {
      active_->abortCode = get32(12); finish(MailboxStatus::Abort); return;
    }
    if (active_->kind == MailboxRequest::Kind::Read) {
      const uint8_t command = buffer_[8];
      if ((command & 0xf3) != 0x43 || 4 - ((command >> 2) & 3) != active_->size) {
        finish(MailboxStatus::Invalid); return;
      }
      active_->value = get32(12);
      if (active_->size < 4) active_->value &= (uint32_t(1) << (8 * active_->size)) - 1;
    }
    finish(MailboxStatus::Success);
  }
  void finish(MailboxStatus status) {
    transport_.cancel();
    active_->status.store(status, std::memory_order_release);
    active_.reset(); inFlight_ = false; probing_ = sentMailbox_ = false; sawNoReply_ = false; lostInARow_ = silentCycles_ = 0;
  }
  void cancelLocked() {
    if (active_) finish(MailboxStatus::Cancelled);
    for (auto& queued : queue_) queued.request->status.store(MailboxStatus::Cancelled, std::memory_order_release);
    queue_.clear();
  }
  MailboxTransport& transport_;
  std::mutex mutex_;
  std::deque<Queued> queue_;
  std::vector<int> unanswered_; // requests in a row, by slave
  std::vector<bool> unsettled_; // a reply to an earlier request may still come, by slave
  std::vector<uint8_t> settling_; // the last of kSettling read, by slave
  std::vector<std::optional<Clock::time_point>> savedAt_; // a store without an answer since, by slave
  bool probing_{false}; // the datagrams are those of the kSettling read before active_
  bool enabled_{false}, inFlight_{false}, sentMailbox_{false};
  bool sawNoReply_{false}; // a status read after the request found the mailbox empty
  int lostInARow_{0}, silentCycles_{0}; // since a datagram last reached the slave
  MailboxRequest::Ptr active_;
  Clock::time_point started_;
  Phase phase_{Phase::DrainStatus};
  MailboxEndpoint endpoint_{};
  int polls_{0}; // without a reply, of the datagram in flight
  std::array<uint8_t, kMaxMailbox> buffer_{};
};
} // namespace soem_interface_rsl
