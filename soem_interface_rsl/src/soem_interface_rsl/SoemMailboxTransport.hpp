#pragma once

#include <soem_interface_rsl/AsyncMailbox.hpp>

#include <soem_rsl/ethercat.h>

#include <array>
#include <chrono>
#include <cstring>

namespace soem_interface_rsl {

// The mailbox pump's datagrams on SOEM's port. Accessed only by the bus owner while its context
// lock is held.
class SoemMailboxTransport final : public MailboxTransport {
public:
  explicit SoemMailboxTransport(ecx_contextt& context) : context_(context) {}
  MailboxEndpoint endpoint(uint16_t slave) const override {
    const auto& s = context_.slavelist[slave];
    return {s.mbx_wo, s.mbx_l, s.mbx_ro, s.mbx_rl};
  }
  uint8_t nextCounter(uint16_t slave) override {
    auto& count = context_.slavelist[slave].mbx_cnt;
    count = ec_nextmbxcnt(count);
    return count;
  }
  bool start(uint16_t slave, uint16_t reg, bool write, const uint8_t* data,
             uint16_t size) override {
    return send(write ? EC_CMD_FPWR : EC_CMD_FPRD, context_.slavelist[slave].configadr, reg, size,
                const_cast<uint8_t*>(data), size);
  }
  bool startCount(uint16_t reg) override {
    uint16_t scratch = 0;
    return send(EC_CMD_BRD, 0, reg, sizeof(scratch), &scratch, 0);
  }
  int poll(uint8_t* data) override {
    const int wkc = ecx_inframe(context_.port, index_, 0);
    if (wkc < 0)
      return -1;
    if (wkc == 1 && size_ > 0)
      std::memcpy(data, &context_.port->rxbuf[index_][EC_HEADERSIZE], size_);
    cancel();
    return wkc;
  }
  void cancel() override {
    if (index_ >= 0)
      ecx_setbufstat(context_.port, index_, EC_BUF_EMPTY);
    index_ = -1;
  }
  // SOEM tells replies apart by the frame index alone and hands a free one out again within a
  // few cycles, so the index stays taken until the reply is in or kTimeout after the send.
  bool abandon() override {
    releaseHeld();
    for (auto& held : held_) {
      if (held.index >= 0)
        continue;
      held = {index_, sent_};
      index_ = -1;
      return true;
    }
    return false;
  }
  // The port was opened anew: no index is held.
  void reset() {
    index_ = -1;
    held_.fill({});
  }

private:
  using Clock = std::chrono::steady_clock;
  struct Held {
    int index{-1};
    Clock::time_point sent{};
  };
  // Of SOEM's EC_MAXBUF (16) frame indices; the rest is for the process data.
  static constexpr size_t kMaxHeld = 4;

  bool send(uint8_t command, uint16_t station, uint16_t reg, uint16_t length, void* data,
            uint16_t replySize) {
    releaseHeld();
    index_ = ecx_getindex(context_.port);
    size_ = replySize;
    sent_ = Clock::now();
    ecx_setupdatagram(context_.port, &context_.port->txbuf[index_], command, index_, station, reg,
                      length, data);
    if (ecx_outframe(context_.port, index_, 0) <= 0) {
      cancel();
      return false;
    }
    return true;
  }
  void releaseHeld() {
    const auto now = Clock::now();
    for (auto& held : held_) {
      if (held.index < 0)
        continue;
      if (context_.port->rxbufstat[held.index] != EC_BUF_RCVD &&
          now - held.sent < AsyncMailbox::kTimeout)
        continue;
      ecx_setbufstat(context_.port, held.index, EC_BUF_EMPTY);
      held.index = -1;
    }
  }

  ecx_contextt& context_;
  int index_{-1};
  uint16_t size_{0};
  Clock::time_point sent_{};
  std::array<Held, kMaxHeld> held_{};
};

} // namespace soem_interface_rsl
