// The bus core above BusTransport: lifecycle order, sync/cyclic SDO
// ownership, the working-counter gate and the AL observation cache, proven
// against a scripted transport so no adapter can quietly reimplement them.
#include <gtest/gtest.h>

#include <soem_interface_rsl/EthercatBusBase.hpp>
#include <soem_interface_rsl/EthercatSlaveBase.hpp>

#include <algorithm>
#include <deque>
#include <functional>
#include <map>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>

using namespace soem_interface_rsl;

namespace {

constexpr uint16_t kInit = 0x01, kPreOp = 0x02, kSafeOp = 0x04, kOp = 0x08, kNone = 0x00;

struct Log {
  std::vector<std::string> events;
  void add(const std::string& event) { events.push_back(event); }
};

// A mailbox wire whose replies are scripted per submitted request.
struct ScriptedMailbox final : MailboxTransport {
  explicit ScriptedMailbox(Log& log) : log(log) {}
  Log& log;
  bool flight{false}, frozen{false}, counting{false};
  uint16_t reg{0}, size{0}, slave{0};
  uint8_t count{0};
  std::array<uint8_t, 32> registerReply{};
  // Per slave, what a register read answers in place of registerReply. An AL control
  // write moves it as a slave would: the acknowledge bit clears the error and its code,
  // and OP is taken from SAFE-OP without an error unless refuseOp.
  std::map<uint16_t, std::array<uint8_t, 32>> replies;
  // Per (slave, register), what a read of that register answers; ahead of the others.
  std::map<std::pair<uint16_t, uint16_t>, std::array<uint8_t, 32>> registerReplies;
  std::vector<std::pair<uint16_t, uint16_t>> alControls; // (slave, AL control written)
  bool refuseOp{false};
  std::set<uint16_t> silent; // stations that answer no addressed datagram
  bool answered{false};      // the datagram in flight passed its station before that fell silent
  int answering{0};          // slaves answering a broadcast
  bool coe{false};           // answers expedited SDO reads
  bool sdoReply{false};      // SM1 holds a reply
  std::function<bool(uint16_t slave, uint16_t reg)> refuse; // the send fails, nothing goes out
  bool loseNext{false}; // the next datagram's reply never comes
  bool lost{false};     // the one in flight's never does
  std::array<uint8_t, 3> sdoObject{};
  MailboxEndpoint endpoint(uint16_t) const override { return {0x1000, 128, 0x1100, 128}; }
  uint8_t nextCounter(uint16_t) override {
    count = count % 7 + 1;
    return count;
  }
  bool start(uint16_t s, uint16_t r, bool write, const uint8_t* data, uint16_t n) override {
    if (refuse && refuse(s, r))
      return false;
    flight = true;
    lost = std::exchange(loseNext, false);
    slave = s;
    reg = r;
    size = n;
    answered = !silent.count(s);
    if (coe && r == 0x1000)
      std::copy_n(data + 9, 3, sdoObject.begin());
    log.add("mbx:start:" + std::to_string(s) + ":" + std::to_string(r));
    if (write && r == 0x0120 && !silent.count(s)) {
      const uint16_t control = static_cast<uint16_t>(data[0] | (data[1] << 8));
      alControls.emplace_back(s, control);
      auto& reply = replies.emplace(s, registerReply).first->second;
      if (control & 0x10) {
        reply[0] &= 0x0f;
        reply[4] = reply[5] = 0;
      }
      if ((control & 0x0f) == kOp && reply[0] == kSafeOp) {
        if (refuseOp) {
          reply[0] = kSafeOp | 0x10;
          reply[4] = 0x11; // invalid requested state change
        } else {
          reply[0] = kOp;
        }
      }
    }
    return true;
  }
  bool startCount(uint16_t r) override {
    flight = counting = true;
    lost = std::exchange(loseNext, false);
    reg = r;
    log.add("mbx:count");
    return true;
  }
  int poll(uint8_t* data) override {
    if (frozen || lost)
      return -1;
    flight = false;
    if (counting) {
      counting = false;
      return answering;
    }
    if (!answered)
      return 0;
    if (coe && (reg == 0x080d || reg == 0x0805 || reg == 0x1000 || reg == 0x1100)) {
      std::fill_n(data, size, 0);
      if (reg == 0x080d) {
        data[0] = sdoReply ? 8 : 0;
      } else if (reg == 0x1000) {
        sdoReply = true;
      } else if (reg == 0x1100) {
        sdoReply = false;
        data[0] = 10;
        data[5] = static_cast<uint8_t>(3 | (count << 4));
        data[7] = 0x30;
        data[8] = 0x43;
        std::copy_n(sdoObject.begin(), 3, data + 9);
      }
      return 1;
    }
    const auto exact = registerReplies.find({slave, reg});
    const auto own = replies.find(slave);
    std::copy_n((exact != registerReplies.end() ? exact->second
                 : own == replies.end()          ? registerReply
                                                 : own->second)
                    .begin(),
                size, data);
    return 1;
  }
  void cancel() override { flight = counting = lost = false; }
};

struct ScriptedTransport final : BusTransport {
  explicit ScriptedTransport(Log& log, int slaves) : log_(log), count_(slaves), mailbox_(log) {
    outputs_.resize(slaves + 1, std::vector<uint8_t>(15, 0xAA));
    inputs_.resize(slaves + 1, std::vector<uint8_t>(20, 0xBB));
    al_.resize(slaves + 1);
  }
  Log& log_;
  std::string name_{"scripted"};
  int count_;
  int detected_{-1}, enumerated_{-1};
  bool open_{false}, available_{true};
  int wkc_{0};
  std::deque<int> wkcScript_;
  std::vector<std::vector<uint8_t>> outputs_, inputs_;
  std::set<uint16_t> absent_; // slaves that write no inputs into the frame
  std::vector<AlStatus> al_;
  std::deque<TransportError> errors_;
  int sdoResult_{1};
  int sdoReadSize_{-1}; // bytes a read answers; -1 answers exactly what was asked
  ScriptedMailbox mailbox_;

  const std::string& name() const override { return name_; }
  bool available() const override { return available_; }
  bool open() override {
    log_.add("open");
    open_ = true;
    return true;
  }
  void close() override {
    log_.add("close");
    open_ = false;
  }
  int detectSlaves() override {
    log_.add("detect");
    return detected_ < 0 ? count_ : detected_;
  }
  int countSlaves() override {
    log_.add("count");
    return detected_ < 0 ? count_ : detected_;
  }
  int enumerate() override {
    log_.add("enumerate");
    return enumerated_ < 0 ? count_ : enumerated_;
  }
  int slaveCount() const override { return count_; }
  DiscoveredSlave slave(uint16_t address) const override {
    return {address, "slave" + std::to_string(address),      0xfb, 0x63500000,
            1,       static_cast<uint16_t>(0x1000 + address)};
  }
  int mapProcessImage() override {
    log_.add("map");
    return 35 * count_;
  }
  ProcessDataView outputs(uint16_t slave) override { return {outputs_[slave].data(), 15}; }
  ProcessDataView inputs(uint16_t slave) override { return {inputs_[slave].data(), 20}; }
  int expectedWorkingCounter() const override { return 3 * count_; }
  void sendProcessData() override { log_.add("send"); }
  int receiveProcessData(std::chrono::microseconds) override {
    log_.add("receive");
    if (!wkcScript_.empty()) {
      wkc_ = wkcScript_.front();
      wkcScript_.pop_front();
    }
    for (uint16_t s = 1; s <= count_ && wkc_ > 0; ++s)
      if (!absent_.count(s))
        std::fill(inputs_[s].begin(), inputs_[s].end(), 0xBB);
    return wkc_;
  }
  void requestAlState(uint16_t slave, uint16_t state) override {
    log_.add("al:" + std::to_string(slave) + ":" + std::to_string(state));
    for (size_t i = 1; i < al_.size(); ++i)
      if (slave == 0 || slave == i)
        al_[i].state = state;
  }
  uint16_t readAlStatus() override {
    log_.add("readstate");
    return lowest();
  }
  uint16_t awaitAlState(uint16_t slave, uint16_t, std::chrono::microseconds) override {
    return slave == 0 ? lowest() : al_[slave].state;
  }
  AlStatus alStatus(uint16_t slave) const override {
    return slave == 0 ? AlStatus{lowest(), 0} : al_[slave];
  }
  void recordAlStatus(uint16_t slave, AlStatus status) override { al_[slave] = status; }
  int sdoWrite(uint16_t slave, uint16_t index, uint8_t, bool, int, const void*,
               std::chrono::microseconds) override {
    log_.add("sdoWrite:" + std::to_string(slave) + ":" + std::to_string(index));
    return sdoResult_;
  }
  int sdoRead(uint16_t slave, uint16_t index, uint8_t, bool, int& size, void* data,
              std::chrono::microseconds) override {
    log_.add("sdoRead:" + std::to_string(slave) + ":" + std::to_string(index));
    if (sdoReadSize_ >= 0)
      size = std::min(size, sdoReadSize_);
    std::fill_n(static_cast<uint8_t*>(data), size, 0x5A);
    return sdoResult_;
  }
  int readRegister(uint16_t, uint16_t, uint16_t, void*, std::chrono::microseconds) override {
    return 1;
  }
  bool popError(TransportError& error) override {
    if (errors_.empty())
      return false;
    error = errors_.front();
    errors_.pop_front();
    return true;
  }
  void syncDistributedClock0(uint16_t, bool, uint32_t, int32_t) override {}
  MailboxTransport& mailbox() override { return mailbox_; }

  uint16_t lowest() const {
    int state = kOp;
    for (size_t i = 1; i < al_.size(); ++i)
      state = std::min(state & 0x0f, al_[i].state & 0x0f) | ((state | al_[i].state) & 0x10);
    return static_cast<uint16_t>(state);
  }
};

struct ScriptedSlave final : EthercatSlaveBase {
  ScriptedSlave(Log& log, uint32_t address, std::string name) : log_(log), name_(std::move(name)) {
    address_ = address;
  }
  Log& log_;
  std::string name_;
  bool startupResult{true};
  PdoInfo info{0, 0, 15, 20, 0};
  std::vector<uint8_t> lastRead;
  std::string getName() const override { return name_; }
  bool startup() override {
    log_.add("slave.startup:" + name_);
    return startupResult;
  }
  bool answered() const override {
    return !bus_->inputsAllZero(static_cast<uint16_t>(address_));
  }
  void updateRead() override {
    log_.add("slave.read:" + name_);
    lastRead.resize(20);
    bus_->readTxPdo(static_cast<uint16_t>(address_),
                    *reinterpret_cast<std::array<uint8_t, 20>*>(lastRead.data()));
  }
  void updateWrite() override {
    log_.add("slave.write:" + name_);
    std::array<uint8_t, 15> pdo{};
    pdo.fill(static_cast<uint8_t>(address_));
    bus_->writeRxPdo(static_cast<uint16_t>(address_), pdo);
  }
  void shutdown() override { log_.add("slave.shutdown:" + name_); }
  PdoInfo getCurrentPdoInfo() const override { return info; }
};

struct Fixture {
  Log log;
  ScriptedTransport* transport;
  std::unique_ptr<EthercatBusBase> bus;
  std::vector<std::shared_ptr<ScriptedSlave>> slaves;
  explicit Fixture(int count = 2) {
    auto owned = std::make_unique<ScriptedTransport>(log, count);
    transport = owned.get();
    bus = std::make_unique<EthercatBusBase>(std::move(owned));
    for (int i = 1; i <= count; ++i) {
      auto slave = std::make_shared<ScriptedSlave>(log, i, "s" + std::to_string(i));
      slave->setEthercatBusBasePointer(bus.get());
      bus->addSlave(slave);
      slaves.push_back(slave);
    }
  }
  bool startup() {
    std::atomic<bool> abort{false};
    return bus->startup(abort, true, 0);
  }
  void activate() {
    transport->wkc_ = transport->expectedWorkingCounter();
    bus->setState(ETHERCAT_SM_STATE::OPERATIONAL);
    ASSERT_TRUE(bus->waitForState(ETHERCAT_SM_STATE::OPERATIONAL, 0, 0));
  }
};

} // namespace

TEST(BusCore, StartupOrdersDiscoveryPreOpSlaveStartupThenMapping) {
  Fixture f;
  EXPECT_FALSE(f.bus->getStartupSlaveCountMismatch().has_value());
  ASSERT_TRUE(f.startup());
  EXPECT_FALSE(f.bus->getStartupSlaveCountMismatch().has_value());
  const std::vector<std::string> expected{
      "open", "detect", "enumerate", "al:0:2", "slave.startup:s1", "slave.startup:s2", "map"};
  std::vector<std::string> seen;
  for (const auto& e : f.log.events)
    if (std::find(expected.begin(), expected.end(), e) != expected.end())
      seen.push_back(e);
  EXPECT_EQ(seen, expected);
  // The image is zeroed after mapping, before any slave callback wrote to it.
  for (uint16_t s = 1; s <= 2; ++s) {
    EXPECT_EQ(f.transport->outputs_[s], std::vector<uint8_t>(15, 0));
    EXPECT_EQ(f.transport->inputs_[s], std::vector<uint8_t>(20, 0));
  }
}

TEST(BusCore, EnumerationCountMismatchAfterSuccessfulDetectionRetainsCountsAndClosesBeforeConfiguration) {
  for (const int observed : {0, 1, 3}) {
    SCOPED_TRACE(observed);
    Fixture f;
    f.transport->detected_ = 2;
    f.transport->enumerated_ = observed;
    ASSERT_FALSE(f.startup());
    EXPECT_EQ(f.log.events, (std::vector<std::string>{"open", "detect", "enumerate", "close"}));
    EXPECT_FALSE(f.transport->open_);
    EXPECT_FALSE(f.bus->cyclicActive());
    EXPECT_EQ(f.bus->getNumberOfSlaves(), 0);
    const auto mismatch = f.bus->getStartupSlaveCountMismatch();
    ASSERT_TRUE(mismatch.has_value());
    EXPECT_EQ(mismatch->phase, EthercatBusBase::StartupSlaveCountMismatch::Phase::Enumeration);
    EXPECT_EQ(mismatch->expected, 2);
    EXPECT_EQ(mismatch->observed, observed);
  }
}

TEST(BusCore, DiscoveryCountMismatchRetainsObservedCountWithoutEnumerating) {
  for (const int observed : {0, 1, 3}) {
    SCOPED_TRACE(observed);
    Fixture f;
    f.transport->detected_ = observed;
    ASSERT_FALSE(f.startup());
    EXPECT_EQ(f.log.events, (std::vector<std::string>{"open", "detect", "close"}));
    EXPECT_FALSE(f.transport->open_);
    const auto mismatch = f.bus->getStartupSlaveCountMismatch();
    ASSERT_TRUE(mismatch.has_value());
    EXPECT_EQ(mismatch->phase, EthercatBusBase::StartupSlaveCountMismatch::Phase::Discovery);
    EXPECT_EQ(mismatch->expected, 2);
    EXPECT_EQ(mismatch->observed, observed);
  }
}

TEST(BusCore, NextStartupAttemptClearsPreviousCountMismatchEvenWhenBusIsUnavailable) {
  Fixture f;
  f.transport->enumerated_ = 1;
  ASSERT_FALSE(f.startup());
  ASSERT_TRUE(f.bus->getStartupSlaveCountMismatch().has_value());
  f.transport->available_ = false;
  ASSERT_FALSE(f.startup());
  EXPECT_FALSE(f.bus->getStartupSlaveCountMismatch().has_value());
  f.transport->available_ = true;
  f.transport->enumerated_ = 2;
  ASSERT_TRUE(f.startup());
  EXPECT_FALSE(f.bus->getStartupSlaveCountMismatch().has_value());
}

TEST(BusCore, SlaveStartupFailureStopsBeforeMapping) {
  Fixture f;
  f.slaves[0]->startupResult = false;
  EXPECT_FALSE(f.startup());
  EXPECT_EQ(std::count(f.log.events.begin(), f.log.events.end(), "slave.startup:s2"), 0);
  EXPECT_EQ(std::count(f.log.events.begin(), f.log.events.end(), "map"), 0);
}

TEST(BusCore, PdoSizeMismatchFailsStartup) {
  Fixture f;
  f.slaves[0]->info.rxPdoSize_ = 16;
  EXPECT_FALSE(f.startup());
  EXPECT_EQ(std::count(f.log.events.begin(), f.log.events.end(), "map"), 1)
      << "the mismatch is detected from the mapped image";
}

TEST(BusCore, CyclicExchangeOrdersWriteCallbacksSendReceiveThenReadCallbacks) {
  Fixture f;
  ASSERT_TRUE(f.startup());
  f.activate();
  f.log.events.clear();
  f.bus->updateWrite();
  f.bus->updateRead();
  EXPECT_EQ(f.log.events, (std::vector<std::string>{"slave.write:s1", "slave.write:s2", "send",
                                                    "receive", "slave.read:s1", "slave.read:s2"}));
  EXPECT_EQ(f.transport->outputs_[2], std::vector<uint8_t>(15, 2));
  EXPECT_EQ(f.bus->getWorkingCounter(), 6);
}

TEST(BusCore, SynchronousSdoRefusedWhileCyclicAndAllowedInSafeOp) {
  Fixture f;
  ASSERT_TRUE(f.startup());
  uint32_t value = 0;
  EXPECT_TRUE(f.bus->sendSdoRead(1, 0x1018, 4, false, value));
  EXPECT_EQ(value, 0x5A5A5A5Au);
  EXPECT_TRUE(f.bus->sendSdoWrite<uint32_t>(1, 0x34C6, 1, false, 7));
  f.activate();
  f.log.events.clear();
  EXPECT_FALSE(f.bus->sendSdoRead(1, 0x1018, 4, false, value));
  EXPECT_FALSE(f.bus->sendSdoWrite<uint32_t>(1, 0x34C6, 1, false, 7));
  std::string text;
  EXPECT_FALSE(f.bus->sendSdoReadVisibleString(1, 0x1008, 0, text));
  EXPECT_TRUE(f.log.events.empty()) << "no transport transfer may be attempted while cyclic";
  // The mailbox is the OP path.
  auto request = f.bus->requestSdo(1, 0x1018, 4, 4);
  EXPECT_EQ(request->status.load(), MailboxStatus::Pending);
  f.bus->setState(ETHERCAT_SM_STATE::SAFE_OP);
  EXPECT_EQ(request->status.load(), MailboxStatus::Cancelled)
      << "leaving OP cancels queued mailbox work";
  EXPECT_TRUE(f.bus->sendSdoRead(1, 0x1018, 4, false, value));
  EXPECT_EQ(f.bus->requestSdo(1, 0x1018, 4, 4)->status.load(), MailboxStatus::Unavailable);
}

TEST(BusCore, SdoSizeMismatchIsAFailureNotATruncation) {
  Fixture f;
  ASSERT_TRUE(f.startup());
  f.transport->sdoReadSize_ = 2;
  uint32_t value = 0;
  EXPECT_FALSE(f.bus->sendSdoRead(1, 0x1018, 4, false, value));
  std::string text;
  EXPECT_TRUE(f.bus->sendSdoReadVisibleString(1, 0x1008, 0, text))
      << "the size-returning read accepts shorter answers";
  EXPECT_EQ(text.size(), 2u);
}

TEST(BusCore, LowWorkingCounterSuppressesEveryReadCallbackAndTripsHealthAtOneHundred) {
  Fixture f;
  ASSERT_TRUE(f.startup());
  f.activate();
  const int full = f.transport->expectedWorkingCounter();
  auto cycle = [&](int wkc) {
    f.transport->wkc_ = wkc;
    f.log.events.clear();
    f.bus->updateWrite();
    f.bus->updateRead();
    return std::count_if(f.log.events.begin(), f.log.events.end(),
                         [](const std::string& e) { return e.rfind("slave.read", 0) == 0; });
  };
  EXPECT_EQ(cycle(full), 2);
  for (int i = 1; i <= 99; ++i) {
    EXPECT_EQ(cycle(full - 1), 0) << "cycle " << i;
    EXPECT_TRUE(f.bus->busIsOk()) << "cycle " << i;
  }
  EXPECT_EQ(cycle(full - 1), 0);
  EXPECT_FALSE(f.bus->busIsOk()) << "the hundredth consecutive low cycle";
  EXPECT_EQ(cycle(full - 1), 0);
  EXPECT_FALSE(f.bus->busIsOk());
  // One complete exchange restores health and the callbacks together.
  EXPECT_EQ(cycle(full), 2);
  EXPECT_TRUE(f.bus->busIsOk());
}

TEST(BusCore, FirstLowCycleSchedulesAnAlSweepWhoseAnswerIsObservedPerSlave) {
  Fixture f;
  ASSERT_TRUE(f.startup());
  f.activate();
  EXPECT_FALSE(f.bus->getSlaveALStatus(1).observed) << "nothing observed before a sweep";
  f.transport->mailbox_.registerReply = {0x14, 0x00, 0,
                                         0,    0x1b, 0x00}; // SAFE-OP + error, code 0x001b
  f.transport->wkc_ = f.transport->expectedWorkingCounter() - 1;
  // The shortfall's sweep reads each slave's AL status, then its ESC error counters.
  for (int i = 0; i < 10; ++i) {
    f.bus->updateWrite();
    f.bus->updateRead();
  }
  const auto al1 = f.bus->getSlaveALStatus(1);
  EXPECT_TRUE(al1.observed);
  EXPECT_EQ(al1.state, 0x14);
  EXPECT_EQ(al1.code, 0x1b);
  EXPECT_EQ(f.bus->getEthercatState(1), ETHERCAT_SM_STATE::ERROR)
      << "cyclic state reads use the sweep's observation";
  // A reply still on its way says nothing.
  f.transport->mailbox_.frozen = true;
  const auto al2 = f.bus->getSlaveALStatus(2);
  EXPECT_TRUE(al2.observed);
  EXPECT_EQ(al2.state, 0x14);
}

TEST(BusCore, LeavingOpForgetsObservationsAndSilentSlaveIsObservedOffTheBus) {
  Fixture f;
  ASSERT_TRUE(f.startup());
  f.activate();
  f.transport->mailbox_.frozen = true;
  f.transport->wkc_ = -1; // the link is down: no process data comes back either
  f.bus->updateWrite();
  f.bus->updateRead(); // schedules the sweep and starts the first datagram
  f.bus->updateWrite();
  f.bus->updateRead();
  EXPECT_FALSE(f.bus->getSlaveALStatus(1).observed);
  // The mailbox lifetime expires on a later tick; the frozen wire never answers.
  const auto deadline =
      std::chrono::steady_clock::now() + AsyncMailbox::kTimeout + std::chrono::milliseconds(50);
  while (std::chrono::steady_clock::now() < deadline && !f.bus->getSlaveALStatus(1).observed) {
    f.bus->updateWrite();
    f.bus->updateRead();
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  const auto al = f.bus->getSlaveALStatus(1);
  ASSERT_TRUE(al.observed);
  EXPECT_EQ(al.state, kNone);
  f.bus->setState(ETHERCAT_SM_STATE::SAFE_OP);
  EXPECT_FALSE(f.bus->getSlaveALStatus(1).observed)
      << "a state request invalidates every observation";
}

// Cycles the bus until `done` holds; the count and the degraded sweep run on
// wall-clock periods.
template <class Done>
bool cycleUntil(Fixture& f, Done done, std::chrono::milliseconds limit) {
  const auto deadline = std::chrono::steady_clock::now() + limit;
  while (std::chrono::steady_clock::now() < deadline) {
    f.bus->updateWrite();
    f.bus->updateRead();
    if (done())
      return true;
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
  }
  return false;
}

constexpr auto kCountWait = 3 * EthercatBusBase::kSlaveCountPeriod;

TEST(BusCore, BroadcastCountReportsSlavesBeyondTheConfiguredOnes) {
  Fixture f;
  ASSERT_TRUE(f.startup());
  f.activate();
  EXPECT_FALSE(f.bus->getUnconfiguredResponders().has_value()) << "no count before the first";
  f.transport->mailbox_.answering = 3; // a slave absent at startup was powered on
  auto unconfigured = [&](int n) {
    return [&f, n] { return f.bus->getUnconfiguredResponders() == std::optional<int>(n); };
  };
  ASSERT_TRUE(cycleUntil(f, unconfigured(1), kCountWait));
  EXPECT_TRUE(f.bus->busIsOk()) << "an unmapped slave does not lower the working counter";
  f.transport->mailbox_.answering = 2;
  EXPECT_TRUE(cycleUntil(f, unconfigured(0), kCountWait));
}

TEST(BusCore, RebootedSlaveIsUnconfiguredOnceItsStationAddressIsSilent) {
  Fixture f;
  ASSERT_TRUE(f.startup());
  f.activate();
  // Slave 2 rebooted: it answers a broadcast, but no longer at its station
  // address, and it exchanges no process data.
  f.transport->mailbox_.registerReply = {kOp, 0, 0, 0, 0, 0};
  f.transport->mailbox_.silent = {2};
  f.transport->mailbox_.answering = 2;
  f.transport->wkc_ = f.transport->expectedWorkingCounter() - 3;
  ASSERT_TRUE(cycleUntil(
      f, [&] { return f.bus->getUnconfiguredResponders() == std::optional<int>(1); }, kCountWait));
  EXPECT_EQ(f.bus->getSlaveALStatus(2).state, kNone);
  EXPECT_NE(f.bus->getSlaveALStatus(1).state, kNone);
}

TEST(BusCore, UnpoweredSlaveIsNotUnconfigured) {
  Fixture f;
  ASSERT_TRUE(f.startup());
  f.activate();
  f.transport->mailbox_.registerReply = {kOp, 0, 0, 0, 0, 0};
  f.transport->mailbox_.silent = {2};
  f.transport->mailbox_.answering = 1; // slave 2 answers nothing at all
  f.transport->wkc_ = f.transport->expectedWorkingCounter() - 3;
  ASSERT_TRUE(cycleUntil(f, [&] { return f.bus->getSlaveALStatus(2).observed; }, kCountWait));
  ASSERT_TRUE(cycleUntil(
      f, [&] { return f.bus->getUnconfiguredResponders().has_value(); }, kCountWait));
  EXPECT_EQ(*f.bus->getUnconfiguredResponders(), 0);
}

TEST(BusCore, AlSweepRepeatsWhileTheWorkingCounterStaysLow) {
  Fixture f;
  ASSERT_TRUE(f.startup());
  f.activate();
  f.transport->wkc_ = f.transport->expectedWorkingCounter() - 1;
  f.log.events.clear();
  const std::string sweepOfSlave1 = "mbx:start:1:" + std::to_string(0x0130);
  ASSERT_TRUE(cycleUntil(
      f,
      [&] { return std::count(f.log.events.begin(), f.log.events.end(), sweepOfSlave1) >= 3; },
      6 * EthercatBusBase::kDegradedSweepPeriod))
      << "a slave that leaves or returns after the first low cycle must still be observed";
}

TEST(BusCore, CountWithoutAnAnswerIsNoObservation) {
  Fixture f;
  ASSERT_TRUE(f.startup());
  f.activate();
  f.transport->mailbox_.answering = 3;
  ASSERT_TRUE(cycleUntil(
      f, [&] { return f.bus->getUnconfiguredResponders().has_value(); }, kCountWait));
  f.transport->mailbox_.frozen = true; // the link carries no frame back
  EXPECT_TRUE(cycleUntil(
      f, [&] { return !f.bus->getUnconfiguredResponders().has_value(); },
      kCountWait + std::chrono::duration_cast<std::chrono::milliseconds>(AsyncMailbox::kTimeout)))
      << "a stale count must not stay current";
}

TEST(BusCore, ASilentSlaveWithholdsOnlyItsOwnFeedback) {
  Fixture f;
  ASSERT_TRUE(f.startup());
  f.activate();
  f.transport->mailbox_.registerReply = {kOp, 0, 0, 0, 0, 0};
  f.transport->mailbox_.silent = {2};
  // Slave 2 contributes nothing; slave 1 its full 3.
  f.transport->wkc_ = f.transport->expectedWorkingCounter() - 3;
  ASSERT_TRUE(cycleUntil(f, [&] { return f.bus->getSlaveALStatus(2).state == kNone &&
                                         f.bus->getSlaveALStatus(1).observed; }, kCountWait));
  f.log.events.clear();
  f.bus->updateWrite();
  f.bus->updateRead();
  EXPECT_EQ(std::count(f.log.events.begin(), f.log.events.end(), "slave.read:s1"), 1);
  EXPECT_EQ(std::count(f.log.events.begin(), f.log.events.end(), "slave.read:s2"), 0);
}

TEST(BusCore, AShortfallTheSweepCannotExplainWithholdsEveryone) {
  Fixture f;
  ASSERT_TRUE(f.startup());
  f.activate();
  f.transport->mailbox_.registerReply = {kOp, 0, 0, 0, 0, 0};
  f.transport->mailbox_.silent = {2};
  // Slave 2 is seen silent, but slave 1 also lost a datagram: 3 != 2.
  f.transport->wkc_ = f.transport->expectedWorkingCounter() - 4;
  ASSERT_TRUE(cycleUntil(f, [&] { return f.bus->getSlaveALStatus(2).state == kNone; }, kCountWait));
  f.log.events.clear();
  for (int i = 0; i < 5; ++i) {
    f.bus->updateWrite();
    f.bus->updateRead();
  }
  EXPECT_EQ(std::count_if(f.log.events.begin(), f.log.events.end(),
                          [](const std::string& e) { return e.rfind("slave.read", 0) == 0; }),
            0);
}

TEST(BusCore, AFullExchangeOverridesAStaleSilentObservation) {
  Fixture f;
  ASSERT_TRUE(f.startup());
  f.activate();
  f.transport->mailbox_.registerReply = {kOp, 0, 0, 0, 0, 0};
  f.transport->mailbox_.silent = {2};
  f.transport->mailbox_.answering = 2;
  f.transport->wkc_ = f.transport->expectedWorkingCounter() - 3;
  ASSERT_TRUE(cycleUntil(f, [&] { return f.bus->getSlaveALStatus(2).state == kNone; }, kCountWait));
  // The read was lost; slave 2 exchanges again and the sweep stops.
  f.transport->mailbox_.silent.clear();
  f.transport->wkc_ = f.transport->expectedWorkingCounter();
  EXPECT_TRUE(cycleUntil(
      f, [&] { return f.bus->getUnconfiguredResponders() == std::optional<int>(0); }, kCountWait))
      << "a stale silent record must not read as a returned drive";
  EXPECT_EQ(f.bus->getRespondingSlaves(), std::optional<int>(2));
}

TEST(BusCore, SlaveCountProbeOpensOnlyAStoppedBus) {
  Fixture f;
  f.transport->detected_ = 3;
  EXPECT_EQ(f.bus->probeSlaveCount(), 3);
  EXPECT_EQ(f.log.events, (std::vector<std::string>{"open", "count", "close"}))
      << "a probe never resets the slaves' AL state the operator diagnoses from";
  EXPECT_FALSE(f.transport->open_);
  f.transport->detected_ = -1;
  ASSERT_TRUE(f.startup());
  f.log.events.clear();
  EXPECT_EQ(f.bus->probeSlaveCount(), -1);
  EXPECT_TRUE(f.log.events.empty()) << "a started bus is never reopened";
}

TEST(BusCore, ShutdownRequestsInitBeforeSlaveShutdownAndClosesLast) {
  Fixture f;
  ASSERT_TRUE(f.startup());
  f.log.events.clear();
  f.bus->shutdown();
  auto pos = [&](const std::string& e) {
    return std::distance(f.log.events.begin(),
                         std::find(f.log.events.begin(), f.log.events.end(), e));
  };
  EXPECT_LT(pos("al:0:1"), pos("slave.shutdown:s1"));
  EXPECT_LT(pos("slave.shutdown:s2"), pos("close"));
  EXPECT_EQ(f.log.events.back(), "close");
}

TEST(BusCore, NonCyclicMonitoringReadsTheSegmentAndCyclicMonitoringOnlySchedules) {
  Fixture f;
  ASSERT_TRUE(f.startup());
  f.transport->al_[2].state = kSafeOp;
  f.log.events.clear();
  EXPECT_FALSE(f.bus->doBusMonitoring(false));
  EXPECT_EQ(std::count(f.log.events.begin(), f.log.events.end(), "readstate"), 1);
  f.activate();
  f.log.events.clear();
  EXPECT_TRUE(f.bus->doBusMonitoring(false));
  EXPECT_EQ(std::count(f.log.events.begin(), f.log.events.end(), "readstate"), 0)
      << "no blocking segment read on the cyclic path";
}

TEST(BusCore, SdoFailureDrainsTheTransportErrorQueue) {
  Fixture f;
  ASSERT_TRUE(f.startup());
  f.transport->sdoResult_ = 0;
  f.transport->errors_.push_back({TransportError::Type::SdoAbort, 1, 0x34C6, 1, 0x06090030, 0.0});
  EXPECT_FALSE(f.bus->sendSdoWrite<uint32_t>(1, 0x34C6, 1, false, 5));
  TransportError leftover;
  EXPECT_FALSE(f.transport->popError(leftover));
}

TEST(BusCore, ASafeOpSlaveAddsOnlyItsInputsAndKeepsEveryoneExchanging) {
  Fixture f;
  ASSERT_TRUE(f.startup());
  f.activate();
  f.transport->mailbox_.registerReply = {kOp, 0, 0, 0, 0, 0};
  f.transport->mailbox_.replies[2] = {kSafeOp | 0x10, 0, 0, 0, 0x1b, 0};
  // Slave 2 fell back to SAFE-OP: its inputs still count 1, its outputs nothing.
  f.transport->wkc_ = f.transport->expectedWorkingCounter() - 2;
  ASSERT_TRUE(cycleUntil(
      f, [&] { return f.bus->getSlaveALStatus(2).state == (kSafeOp | 0x10) &&
                      f.bus->getSlaveALStatus(1).observed; },
      kCountWait));
  f.log.events.clear();
  f.bus->updateWrite();
  f.bus->updateRead();
  EXPECT_EQ(std::count(f.log.events.begin(), f.log.events.end(), "slave.read:s1"), 1);
  EXPECT_EQ(std::count(f.log.events.begin(), f.log.events.end(), "slave.read:s2"), 1)
      << "a SAFE-OP slave's inputs are valid";
  // One datagram more lost is a shortfall the sweep cannot explain.
  f.transport->wkc_ = f.transport->expectedWorkingCounter() - 3;
  f.log.events.clear();
  f.bus->updateWrite();
  f.bus->updateRead();
  EXPECT_EQ(std::count_if(f.log.events.begin(), f.log.events.end(),
                          [](const std::string& e) { return e.rfind("slave.read", 0) == 0; }),
            0);
}

TEST(BusCore, RequestOperationalAcknowledgesThenRequestsOpUntilTheSlaveReportsIt) {
  Fixture f;
  ASSERT_TRUE(f.startup());
  EXPECT_FALSE(f.bus->requestOperational(2)) << "not cyclic";
  f.activate();
  EXPECT_FALSE(f.bus->requestOperational(2)) << "nothing observed yet";
  f.transport->mailbox_.registerReply = {kOp, 0, 0, 0, 0, 0};
  f.transport->mailbox_.replies[2] = {kSafeOp | 0x10, 0, 0, 0, 0x1b, 0};
  f.transport->wkc_ = f.transport->expectedWorkingCounter() - 2;
  ASSERT_TRUE(cycleUntil(f, [&] { return f.bus->getSlaveALStatus(2).observed &&
                                         f.bus->getSlaveALStatus(1).observed; }, kCountWait));
  EXPECT_FALSE(f.bus->requestOperational(1)) << "already in OP";
  EXPECT_FALSE(f.bus->requestOperational(0));
  EXPECT_FALSE(f.bus->requestOperational(3)) << "no such slave";
  EXPECT_TRUE(f.transport->mailbox_.alControls.empty());
  // As a caller does: renewed each cycle while it still wants the slave back.
  ASSERT_TRUE(cycleUntil(
      f, [&] {
        f.bus->requestOperational(2);
        return f.bus->getSlaveALStatus(2).state == kOp;
      },
      std::chrono::milliseconds(2000)));
  using Control = std::pair<uint16_t, uint16_t>;
  EXPECT_EQ(f.transport->mailbox_.alControls,
            (std::vector<Control>{{2, kSafeOp | 0x10}, {2, kOp}}))
      << "the error is acknowledged before OP is requested, and only slave 2 is touched";
  EXPECT_EQ(f.bus->getSlaveALStatus(2).code, 0);
  EXPECT_FALSE(f.bus->requestOperational(2)) << "back in OP: nothing more to do";
}

TEST(BusCore, RequestOperationalLeavesASlaveBelowSafeOpAlone) {
  Fixture f;
  ASSERT_TRUE(f.startup());
  f.activate();
  f.transport->mailbox_.registerReply = {kOp, 0, 0, 0, 0, 0};
  for (const uint16_t state : {uint16_t(kPreOp | 0x10), kInit, kNone}) {
    SCOPED_TRACE(state);
    f.transport->mailbox_.replies[2] = {static_cast<uint8_t>(state), 0, 0, 0, 0, 0};
    f.transport->mailbox_.silent.clear();
    if (state == kNone)
      f.transport->mailbox_.silent = {2};
    f.transport->wkc_ = f.transport->expectedWorkingCounter() - 3;
    ASSERT_TRUE(cycleUntil(
        f, [&] { return f.bus->getSlaveALStatus(2).observed &&
                        f.bus->getSlaveALStatus(2).state == state; },
        std::chrono::milliseconds(3000)));
    EXPECT_FALSE(f.bus->requestOperational(2))
        << "its process-data configuration may be gone; only a bring-up restores it";
  }
  EXPECT_TRUE(f.transport->mailbox_.alControls.empty());
}

TEST(BusCore, AnOperationalRequestNobodyRenewsEnds) {
  Fixture f;
  ASSERT_TRUE(f.startup());
  f.activate();
  f.transport->mailbox_.registerReply = {kOp, 0, 0, 0, 0, 0};
  f.transport->mailbox_.replies[2] = {kSafeOp | 0x10, 0, 0, 0, 0x1b, 0};
  f.transport->mailbox_.refuseOp = true; // it falls back each time OP is requested
  f.transport->wkc_ = f.transport->expectedWorkingCounter() - 2;
  ASSERT_TRUE(cycleUntil(f, [&] { return f.bus->getSlaveALStatus(2).observed; }, kCountWait));
  ASSERT_TRUE(f.bus->requestOperational(2));
  ASSERT_TRUE(cycleUntil(f, [&] { return !f.transport->mailbox_.alControls.empty(); },
                         std::chrono::milliseconds(500)));
  // Past the hold nothing renewed: the retries stop.
  cycleUntil(f, [] { return false; }, 2 * EthercatBusBase::kOperationalRequestHold);
  const auto written = f.transport->mailbox_.alControls.size();
  cycleUntil(f, [] { return false; }, 3 * EthercatBusBase::kOperationalRequestHold);
  EXPECT_EQ(f.transport->mailbox_.alControls.size(), written);
  EXPECT_NE(f.bus->getSlaveALStatus(2).state, kOp);
}

TEST(BusCore, AShortfallRecordsTheAffectedSlavesAlStateAndEscCountersOnce) {
  Fixture f;
  ASSERT_TRUE(f.startup());
  f.activate();
  auto& mailbox = f.transport->mailbox_;
  mailbox.registerReply = {kOp, 0, 0, 0, 0, 0};
  mailbox.registerReplies[{1, 0x0130}] = {kOp, 0, 0, 0, 0, 0};
  mailbox.registerReplies[{1, 0x0300}] = {}; // a clean link
  mailbox.registerReplies[{2, 0x0130}] = {kSafeOp | 0x10, 0, 0, 0, 0x1b, 0};
  std::array<uint8_t, 32> counters{};
  counters[0x03] = 5; // RX physical errors, port 1
  counters[0x11] = 1; // lost link, port 1
  mailbox.registerReplies[{2, 0x0300}] = counters;
  EXPECT_EQ(f.bus->linkEvidenceGeneration(), 0u);
  f.transport->wkc_ = f.transport->expectedWorkingCounter() - 2;
  ASSERT_TRUE(cycleUntil(f, [&] { return f.bus->linkEvidenceGeneration() == 1; }, kCountWait));
  const auto evidence = f.bus->getLinkEvidence();
  EXPECT_EQ(evidence.workingCounter, 4);
  EXPECT_EQ(evidence.expectedWorkingCounter, 6);
  ASSERT_EQ(evidence.slaves.size(), 1u) << "slave 1 stayed in OP with no counter moving";
  const auto& slave = evidence.slaves[0];
  EXPECT_EQ(slave.address, 2);
  EXPECT_TRUE(slave.answered);
  EXPECT_EQ(slave.state, kSafeOp | 0x10);
  EXPECT_EQ(slave.code, 0x1b);
  ASSERT_TRUE(slave.countersRead);
  EXPECT_TRUE(slave.countersMoved);
  const auto lines = EthercatBusBase::describeLinkEvidence("eno1", evidence);
  ASSERT_EQ(lines.size(), 1u);
  for (const std::string part : {"working counter 4 < 6", "s2 (slave 2)", "SAFE_OP", "ERROR",
                                 "code 0x001b", "Sync manager watchdog", "rx_phy_p1=5",
                                 "lost_link_p1=1", "(moved)"})
    EXPECT_NE(lines[0].find(part), std::string::npos) << part << " in: " << lines[0];
  // The bus going not ok after its hundredth low cycle records once more; then, while the
  // shortfall goes on, later sweeps observe but neither read counters nor record again
  // within the report's 30 s reminder period.
  ASSERT_TRUE(cycleUntil(f, [&] { return f.bus->linkEvidenceGeneration() == 2; }, kCountWait));
  EXPECT_FALSE(f.bus->busIsOk());
  const std::string counterRead = "mbx:start:2:" + std::to_string(0x0300);
  const std::string alRead = "mbx:start:2:" + std::to_string(0x0130);
  f.log.events.clear();
  cycleUntil(f, [] { return false; }, 4 * EthercatBusBase::kDegradedSweepPeriod);
  EXPECT_GE(std::count(f.log.events.begin(), f.log.events.end(), alRead), 2);
  EXPECT_EQ(std::count(f.log.events.begin(), f.log.events.end(), counterRead), 0);
  EXPECT_EQ(f.bus->linkEvidenceGeneration(), 2u);
}

TEST(BusCore, LinkEvidenceNamesASilentSlaveAndAShortfallNoSlaveExplains) {
  EthercatBusBase::LinkEvidence evidence;
  evidence.workingCounter = 3;
  evidence.expectedWorkingCounter = 6;
  auto lines = EthercatBusBase::describeLinkEvidence("eno1", evidence);
  ASSERT_EQ(lines.size(), 1u);
  EXPECT_NE(lines[0].find("every slave in OP and no ESC error counter moved"), std::string::npos)
      << lines[0];
  EthercatBusBase::SlaveLinkEvidence silent;
  silent.address = 7;
  silent.name = "drive7";
  evidence.slaves.push_back(silent);
  lines = EthercatBusBase::describeLinkEvidence("eno1", evidence);
  ASSERT_EQ(lines.size(), 1u);
  EXPECT_NE(lines[0].find("drive7 (slave 7): no answer (off the bus); ESC counters unread"),
            std::string::npos)
      << lines[0];
}

// A segment whose slaves change between two cycles: the working counter and the AL answers
// follow from their states. It cycles without waiting, so every bound is in cycles.
struct Segment : Fixture {
  // V1's bus: 22 drives and 3 junctions, 2 ms a cycle, feedback invalid after 100 ms.
  static constexpr int kSlaves = 25, kLossCycles = 50;
  // The change's own cycle, one AL read a cycle, the one in flight at the change, its answer.
  static constexpr int kRound = kSlaves + 3;
  std::map<uint16_t, uint16_t> fallen; // slaves out of OP; kNone: silent
  std::set<uint16_t> zeros;            // answer, but send only zeros
  std::set<uint16_t> delivered;        // whose data the last cycle handed on
  int datagrams{0};                    // the mailbox's in the last cycle
  Segment() : Fixture(kSlaves) {}
  void run() {
    ASSERT_TRUE(startup());
    transport->mailbox_.registerReply = {kOp, 0, 0, 0, 0, 0};
    transport->mailbox_.answering = kSlaves;
    activate();
  }
  void put(uint16_t slave, uint16_t state) {
    auto& mailbox = transport->mailbox_;
    fallen.erase(slave);
    mailbox.silent.erase(slave);
    mailbox.replies.erase(slave);
    if (state == kOp)
      return;
    fallen[slave] = state;
    if (state == kNone)
      mailbox.silent.insert(slave);
    else
      mailbox.replies[slave] = {static_cast<uint8_t>(state)};
  }
  int counter() const {
    int wkc = transport->expectedWorkingCounter();
    for (const auto& [slave, state] : fallen)
      wkc -= (state & 0x0f) == kSafeOp ? 2 : 3;
    return wkc;
  }
  void cycle(std::optional<int> wkc = {}) {
    transport->wkc_ = wkc.value_or(counter());
    transport->absent_ = zeros;
    for (const auto& [slave, state] : fallen)
      if ((state & 0x0f) != kSafeOp)
        transport->absent_.insert(slave);
    log.events.clear();
    bus->updateWrite();
    bus->updateRead();
    delivered.clear();
    datagrams = 0;
    for (const auto& event : log.events) {
      if (event.rfind("slave.read:s", 0) == 0)
        delivered.insert(static_cast<uint16_t>(std::stoi(event.substr(12))));
      datagrams += event.rfind("mbx:", 0) == 0;
    }
  }
  bool everyoneElseDelivered(const std::set<uint16_t>& lost) const {
    if (delivered.size() != kSlaves - lost.size())
      return false;
    return std::none_of(lost.begin(), lost.end(),
                        [&](uint16_t slave) { return delivered.count(slave) != 0; });
  }
  // Cycles until exactly the others' data flows; nobody's may before.
  int cyclesWithheld(const std::set<uint16_t>& lost) {
    for (int cycles = 0; cycles < 4 * kLossCycles; ++cycles) {
      cycle();
      EXPECT_LE(datagrams, 1);
      if (everyoneElseDelivered(lost))
        return cycles;
      EXPECT_TRUE(delivered.empty()) << "unexplained, but " << delivered.size() << " delivered";
    }
    return 4 * kLossCycles;
  }
};
static_assert(Segment::kRound < Segment::kLossCycles);

TEST(BusCore, ASlaveLostAnywhereInASweepWithholdsTheOthersForOneRound) {
  for (const uint16_t victim : {1, 2, 13, Segment::kSlaves})
    // From before the sweep's first read to past its error counters.
    for (int into = 0; into <= 4 * Segment::kSlaves + 4; ++into) {
      SCOPED_TRACE("slave " + std::to_string(victim) + ", cycle " + std::to_string(into));
      Segment s;
      s.run();
      s.cycle(s.counter() - 1); // one short frame starts the sweep
      for (int i = 0; i < into; ++i)
        s.cycle();
      s.put(victim, kNone);
      ASSERT_LE(s.cyclesWithheld({victim}), Segment::kRound);
    }
}

TEST(BusCore, ASlaveLostJustAfterAnothersSweepIsFoundAtOnce) {
  Segment s;
  s.run();
  s.put(3, kNone);
  ASSERT_LE(s.cyclesWithheld({3}), Segment::kRound);
  for (int i = 0; i < 4 * Segment::kSlaves; ++i)
    s.cycle();
  s.put(7, kNone);
  EXPECT_LE(s.cyclesWithheld({3, 7}), Segment::kRound);
  // One of two returning in SAFE-OP keeps the counter short, with a new value.
  for (int i = 0; i < 4 * Segment::kSlaves; ++i)
    s.cycle();
  s.put(7, kSafeOp);
  EXPECT_LE(s.cyclesWithheld({3}), Segment::kRound);
}

TEST(BusCore, AConnectorThatBouncesIsFoundOneRoundAfterItsLastContact) {
  for (const bool another_lost : {false, true}) {
    SCOPED_TRACE(another_lost);
    Segment s;
    s.run();
    std::set<uint16_t> lost{2};
    if (another_lost) {
      s.put(20, kNone);
      lost.insert(20);
    }
    for (int i = 0; i < 10; ++i) {
      s.put(2, i % 2 ? kOp : kNone);
      s.cycle();
    }
    s.put(2, kNone);
    EXPECT_LE(s.cyclesWithheld(lost), Segment::kRound);
  }
}

// The counter stays as it was, so only the empty input block tells that the lost slave is gone.
TEST(BusCore, ASlaveLostAsAnotherReturnsHasNoDataHandedOn) {
  for (const uint16_t returning : {1, 13, Segment::kSlaves})
    for (const uint16_t lost : {2, 12, Segment::kSlaves - 1})
      // From inside the sweep that follows the first loss to long after it.
      for (const int after : {0, 5, 20, 60, 150}) {
        SCOPED_TRACE(std::to_string(returning) + " returns as " + std::to_string(lost) +
                     " is lost, cycle " + std::to_string(after));
        Segment s;
        s.run();
        s.put(returning, kNone);
        ASSERT_LE(s.cyclesWithheld({returning}), Segment::kRound);
        for (int i = 0; i < after; ++i)
          s.cycle();
        s.put(returning, kOp);
        s.put(lost, kNone);
        int withheld = 0;
        for (int cycles = 0; !s.everyoneElseDelivered({lost}); ++cycles) {
          ASSERT_LT(cycles, Segment::kLossCycles);
          s.cycle();
          ASSERT_LE(s.datagrams, 1);
          ASSERT_FALSE(s.delivered.count(lost)) << "cycle " << cycles;
          withheld += s.delivered.empty();
        }
        EXPECT_LE(withheld, Segment::kRound);
      }
}

// The swap at every offset of the sweep that looks for the first loss, also with a lost AL reply.
TEST(BusCore, ASwapDuringTheSweepIsFoundWithinTheLossTimeout) {
  for (const bool reply_lost : {false, true}) {
    int longest = 0;
    for (const uint16_t returning : {1, 13, Segment::kSlaves})
      for (const uint16_t lost : {2, 12, Segment::kSlaves - 1})
        for (int into = 1; into <= 2 * Segment::kRound; ++into) {
          SCOPED_TRACE(std::to_string(returning) + " returns as " + std::to_string(lost) +
                       " is lost, cycle " + std::to_string(into) +
                       (reply_lost ? ", one reply lost" : ""));
          Segment s;
          s.run();
          s.put(returning, kNone);
          for (int i = 0; i < into; ++i)
            s.cycle();
          s.put(returning, kOp);
          s.put(lost, kNone);
          s.transport->mailbox_.loseNext = reply_lost;
          int withheld = 0;
          for (int cycles = 0; !s.everyoneElseDelivered({lost}); ++cycles) {
            ASSERT_LT(cycles, Segment::kLossCycles);
            s.cycle();
            ASSERT_FALSE(s.delivered.count(lost)) << "cycle " << cycles;
            withheld += s.delivered.empty();
          }
          longest = std::max(longest, withheld);
          for (int i = 0; i < Segment::kLossCycles; ++i) {
            s.cycle();
            ASSERT_TRUE(s.everyoneElseDelivered({lost})) << "cycle " << i << " after";
          }
          EXPECT_EQ(s.bus->getSlaveALStatus(lost).state, kNone);
          for (uint16_t slave = 1; slave <= Segment::kSlaves; ++slave)
            if (slave != lost) {
              EXPECT_NE(s.bus->getSlaveALStatus(slave).state, kNone) << slave;
            }
        }
    RecordProperty(reply_lost ? "withheld_reply_lost" : "withheld", longest);
    if (!reply_lost) {
      EXPECT_LE(longest, Segment::kRound / 2) << "the slaves without data are read first";
    }
  }
}

// Both drives of the swap are still recorded silent: neither counts as exchanging.
TEST(BusCore, ASwapOfTwoSlavesRecordedSilentIsFoundWithinTheLossTimeout) {
  for (uint16_t back = 1; back <= Segment::kSlaves; back += 2)
    for (uint16_t other = 2; other <= Segment::kSlaves; other += 2)
      for (int after = 1; after <= 10; ++after) {
        SCOPED_TRACE(std::to_string(back) + " returns, " + std::to_string(after) +
                     " cycles later " + std::to_string(other) + " does as it drops out again");
        Segment s;
        s.run();
        s.put(back, kNone);
        s.put(other, kNone);
        for (int i = 0; i < 200; ++i)
          s.cycle();
        ASSERT_TRUE(s.everyoneElseDelivered({back, other}));
        s.put(back, kOp);
        for (int i = 0; i < after; ++i)
          s.cycle();
        s.put(back, kNone);
        s.put(other, kOp);
        int withheld = 0;
        for (int i = 0; i < 2 * Segment::kLossCycles; ++i) {
          s.cycle();
          ASSERT_FALSE(s.delivered.count(back)) << "cycle " << i;
          withheld = s.delivered.count(back == 11 ? 13 : 11) ? 0 : withheld + 1;
          ASSERT_LE(withheld, Segment::kRound);
        }
        EXPECT_TRUE(s.everyoneElseDelivered({back}));
      }
}

// Two slaves return in SAFE-OP as a third falls to it: +1 +1 -2. Nobody newly lacks data.
TEST(BusCore, SlavesThatReturnBehindAnUnchangedCounterAreReadAtOnce) {
  Segment s;
  s.run();
  s.put(3, kNone);
  s.put(8, kNone);
  for (int i = 0; i < 200; ++i)
    s.cycle();
  const int before = s.counter();
  for (const uint16_t slave : {3, 8, 15})
    s.put(slave, kSafeOp);
  ASSERT_EQ(s.counter(), before);
  int cycles = 0;
  for (; cycles < Segment::kLossCycles && !s.everyoneElseDelivered({}); ++cycles)
    s.cycle();
  EXPECT_LE(cycles, Segment::kRound);
}

// What a wrong assumption about a drive costs: a slave that answers with only zeros is withheld
// while the counter is short, and only it. Below SAFE-OP a slave is not asked for data.
TEST(BusCore, AnAnsweringSlaveThatSendsOnlyZerosIsWithheldOnlyWhileTheCounterIsShort) {
  constexpr uint16_t kLost = 20, kZeros = 7, kPreOp = 3;
  for (const uint16_t state : {kOp, kSafeOp}) {
    SCOPED_TRACE(state);
    Segment s;
    s.run();
    s.zeros = {kZeros};
    s.cycle();
    EXPECT_TRUE(s.everyoneElseDelivered({})) << "full counter";
    s.put(kZeros, state);
    s.put(kPreOp, 0x02);
    s.put(kLost, kNone);
    const std::set<uint16_t> withheld{kLost, kZeros, kPreOp};
    EXPECT_LE(s.cyclesWithheld(withheld), Segment::kRound);
    int datagrams = 0;
    for (int i = 0; i < 8 * Segment::kRound; ++i) {
      s.cycle();
      EXPECT_TRUE(s.everyoneElseDelivered(withheld)) << i;
      if (i >= 4 * Segment::kRound) // past the sweep and its error counters
        datagrams += s.datagrams;
    }
    EXPECT_LE(datagrams, 2 * Segment::kSlaves) << "it keeps no sweep going";
    EXPECT_EQ(s.bus->getSlaveALStatus(kZeros).state, state) << "not lost";
    EXPECT_EQ(s.bus->getSlaveALStatus(kPreOp).state, 0x02);
    for (const auto slave : withheld)
      s.put(slave, kOp);
    s.cycle();
    EXPECT_TRUE(s.everyoneElseDelivered({}));
  }
}

TEST(BusCore, ALostFrameLeavesNoOldInputsBehind) {
  Segment s;
  s.run();
  s.cycle();
  ASSERT_FALSE(s.bus->inputsAllZero(1));
  s.transport->wkc_ = -1; // nothing came back
  s.bus->updateWrite();
  s.bus->updateRead();
  for (uint16_t slave = 1; slave <= Segment::kSlaves; ++slave)
    EXPECT_TRUE(s.bus->inputsAllZero(slave)) << slave;
}

TEST(BusCore, ALostAlReplyDoesNotMakeAHealthySlaveSilent) {
  constexpr uint16_t kLost = 20;
  Segment s;
  s.run();
  s.put(kLost, kNone);
  for (int i = 0; i < 5; ++i) // into the round, before it reaches the lost one
    s.cycle();
  s.transport->mailbox_.frozen = true;
  const auto until = std::chrono::steady_clock::now() + AsyncMailbox::kTimeout;
  const auto noneSilent = [&] {
    for (uint16_t slave = 1; slave <= Segment::kSlaves; ++slave)
      if (slave != kLost && s.bus->getSlaveALStatus(slave).observed &&
          s.bus->getSlaveALStatus(slave).state == kNone)
        return false;
    return true;
  };
  while (std::chrono::steady_clock::now() < until) {
    s.cycle();
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  s.transport->mailbox_.frozen = false;
  int cycles = 0;
  while (!s.everyoneElseDelivered({kLost})) {
    ASSERT_LE(++cycles, Segment::kRound + 1) << "the lost reply costs one more read";
    s.cycle();
    ASSERT_TRUE(noneSilent());
  }
  EXPECT_EQ(s.bus->getSlaveALStatus(kLost).state, kNone);
}

TEST(BusCore, AnAlReadThatWasNeverSentSaysNothingAboutTheSlave) {
  constexpr uint16_t kLost = 20, kRefused = 7;
  for (int into = 0; into <= Segment::kRound; ++into) {
    SCOPED_TRACE(into);
    Segment s;
    s.run();
    s.put(kLost, kNone);
    int refusals = 0;
    s.transport->mailbox_.refuse = [&](uint16_t slave, uint16_t reg) {
      return slave == kRefused && reg == 0x0130 && refusals++ == 0;
    };
    for (int i = 0; i < into; ++i)
      s.cycle();
    EXPECT_LE(into + s.cyclesWithheld({kLost}), Segment::kRound + 1);
    for (int i = 0; i <= Segment::kRound; ++i) { // the rest of the round
      s.cycle();
      EXPECT_TRUE(s.everyoneElseDelivered({kLost}));
    }
    EXPECT_EQ(s.bus->getSlaveALStatus(kRefused).state, kOp);
    EXPECT_GE(refusals, 2) << "read again";
  }
}

TEST(BusCore, OneLostReplyAfterADropoutStaysInsideTheLossTimeout) {
  constexpr uint16_t kLost = 20;
  for (const int replies : {1, 2}) {
    int longest = 0;
    for (int into = 0; into < Segment::kRound; ++into) {
      SCOPED_TRACE(std::to_string(replies) + " lost, cycle " + std::to_string(into));
      Segment s;
      s.run();
      s.put(kLost, kNone);
      for (int i = 0; i < into; ++i)
        s.cycle();
      int withheld = into;
      for (int i = 0; i < replies && !s.everyoneElseDelivered({kLost}); ++i) {
        s.transport->mailbox_.loseNext = true;
        while (s.transport->mailbox_.loseNext && !s.everyoneElseDelivered({kLost})) {
          s.cycle();
          ++withheld;
        }
      }
      withheld += s.cyclesWithheld({kLost});
      longest = std::max(longest, withheld);
      EXPECT_LT(withheld, Segment::kLossCycles);
      for (uint16_t slave = 1; slave <= Segment::kSlaves; ++slave)
        if (slave != kLost) {
          EXPECT_NE(s.bus->getSlaveALStatus(slave).state, kNone) << slave;
        }
    }
    RecordProperty("withheld_" + std::to_string(replies) + "_lost", longest);
  }
}

TEST(BusCore, ALostSlaveCountDelaysAnAlReadByTheReplyWaitOnly) {
  constexpr uint16_t kLost = 20;
  Segment s;
  s.run();
  s.transport->mailbox_.loseNext = true;
  const auto counted = [&] {
    return std::count(s.log.events.begin(), s.log.events.end(), "mbx:count") > 0;
  };
  const auto deadline = std::chrono::steady_clock::now() + kCountWait;
  while (!counted() && std::chrono::steady_clock::now() < deadline) {
    s.cycle();
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  ASSERT_TRUE(counted());
  s.put(kLost, kNone);
  EXPECT_LT(s.cyclesWithheld({kLost}), Segment::kLossCycles);
}

// Process frames get lost too: the cycle in which a read is given up may be without one.
TEST(BusCore, LostProcessFramesDoNotTurnALostReplyIntoSilence) {
  constexpr uint16_t kLost = 20;
  Segment s;
  s.run();
  s.put(kLost, kNone);
  for (int i = 0; i < 5; ++i)
    s.cycle();
  s.transport->mailbox_.frozen = true;
  const auto until =
      std::chrono::steady_clock::now() + AsyncMailbox::kTimeout + std::chrono::milliseconds(100);
  for (int i = 1; std::chrono::steady_clock::now() < until; ++i) {
    s.cycle(i % 40 == 0 ? std::nullopt : std::optional<int>(-1));
    for (uint16_t slave = 1; slave <= Segment::kSlaves; ++slave)
      ASSERT_FALSE(slave != kLost && s.bus->getSlaveALStatus(slave).observed &&
                   s.bus->getSlaveALStatus(slave).state == kNone)
          << "slave " << slave << ", cycle " << i;
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
}

// The cable cut at the master: the frames get lost on the way, or cannot be sent at all.
TEST(BusCore, ADeadLinkMakesEverySlaveSilent) {
  for (const bool sendable : {true, false}) {
    SCOPED_TRACE(sendable);
    Segment s;
    s.run();
    if (sendable)
      s.transport->mailbox_.frozen = true;
    else
      s.transport->mailbox_.refuse = [](uint16_t, uint16_t) { return true; };
    const auto silent = [&] {
      int count = 0;
      for (uint16_t slave = 1; slave <= Segment::kSlaves; ++slave)
        count += s.bus->getSlaveALStatus(slave).observed &&
                 s.bus->getSlaveALStatus(slave).state == kNone;
      return count;
    };
    int cycles = 0;
    while (silent() < Segment::kSlaves && cycles < 1000) {
      s.cycle(-1);
      ++cycles;
    }
    EXPECT_LT(cycles, 1000);
    RecordProperty(sendable ? "cycles_sendable" : "cycles_unsendable", cycles);
  }
}

// A connector that works loose makes and breaks contact for long, at any rhythm: no rhythm may
// keep step with the reads and leave the flapping slave recorded wrong.
TEST(BusCore, NoFlappingRhythmWithholdsTheOthersPastTheLossTimeout) {
  constexpr uint16_t kFlapping = 22, kLost = 20, kHealthy = 11;
  for (const bool another_lost : {false, true})
    for (int off = 1; off <= 60; ++off)
      for (const int on : {1, off / 2, off - 1, off, off + 1, 25, 60}) {
        if (on < 1)
          continue;
        SCOPED_TRACE(std::to_string(on) + " cycles on, " + std::to_string(off) + " off" +
                     (another_lost ? ", another lost" : ""));
        Segment s;
        s.run();
        if (another_lost) {
          s.put(kLost, kNone);
          ASSERT_LE(s.cyclesWithheld({kLost}), Segment::kRound);
        }
        int withheld = 0, longest = 0;
        for (int i = 0; i < 800; ++i) {
          const int phase = i % (on + off);
          if (phase == 0 || phase == off)
            s.put(kFlapping, phase == 0 ? kNone : kOp);
          s.cycle();
          withheld = s.delivered.count(kHealthy) ? 0 : withheld + 1;
          longest = std::max(longest, withheld);
          ASSERT_LE(s.datagrams, 1);
          ASSERT_FALSE(phase < off && s.delivered.count(kFlapping)) << "data for a silent slave";
          ASSERT_FALSE(another_lost && s.delivered.count(kLost)) << "data for a silent slave";
        }
        EXPECT_LT(longest, Segment::kLossCycles);
      }
}

// A connector that works loose in the middle of the chain takes several slaves with it.
TEST(BusCore, NeighborsFlappingTogetherWithholdNobodyElse) {
  constexpr uint16_t kFirst = 3, kLost = 20;
  for (const int neighbors : {5, 12})
    for (int off = 1; off <= 60; off += 5)
      for (int on = 1; on <= 60; on += 5) {
        SCOPED_TRACE(std::to_string(neighbors) + " neighbors, " + std::to_string(on) +
                     " cycles on, " + std::to_string(off) + " off");
        Segment s;
        s.run();
        s.put(kLost, kNone);
        ASSERT_LE(s.cyclesWithheld({kLost}), Segment::kRound);
        int withheld = 0, longest = 0;
        for (int i = 0; i < 800; ++i) {
          const int phase = i % (on + off);
          if (phase == 0 || phase == off)
            for (int n = 0; n < neighbors; ++n)
              s.put(static_cast<uint16_t>(kFirst + n), phase == 0 ? kNone : kOp);
          s.cycle();
          for (const auto slave : s.delivered)
            ASSERT_FALSE(s.fallen.count(slave)) << "data for silent slave " << slave;
          withheld = s.delivered.count(1) && s.delivered.count(kLost + 1) ? 0 : withheld + 1;
          longest = std::max(longest, withheld);
        }
        ASSERT_EQ(longest, 0) << "their data says who is there";
      }
}

// Slave 7 takes its outputs but sends nothing, slave 9 sends but takes none: the counter of one
// lost slave. AL reads find both in OP, so nothing explains it and nobody may be trusted.
TEST(BusCore, ASlaveThatTakesNoOutputsDoesNotHideBehindOneThatSendsNothing) {
  for (const bool third_flaps : {false, true}) {
    SCOPED_TRACE(third_flaps);
    Segment s;
    s.run();
    s.zeros = {7};
    int handedOn = 0, longest = 0;
    for (int i = 0; i < 1000; ++i) { // past several periodic sweeps
      if (third_flaps && i % 10 == 0)
        s.put(14, i % 20 ? kOp : kNone);
      s.cycle(s.counter() - 3);
      ASSERT_FALSE(s.delivered.count(7));
      handedOn = s.delivered.count(9) ? handedOn + 1 : 0;
      longest = std::max(longest, handedOn);
      if (!third_flaps && i > Segment::kRound) {
        ASSERT_TRUE(s.delivered.empty()) << i;
      }
      std::this_thread::sleep_for(std::chrono::microseconds(500)); // sweeps follow the clock
    }
    EXPECT_LE(longest, 10) << "the third one's rhythm";
  }
}

// Slaves 7 and 9 as above. Reads that miss slave 7, never two in a row, must not
// make it the lost one.
TEST(BusCore, MissedReadsOfASlaveWithoutDataHandNoHiddenOneOn) {
  constexpr uint16_t kSendsNothing = 7;
  for (int missed = 2; missed < 8; ++missed) {
    SCOPED_TRACE(missed);
    Segment s;
    s.run();
    s.zeros = {kSendsNothing};
    auto& mailbox = s.transport->mailbox_;
    int reads = 0;
    mailbox.refuse = [&](uint16_t slave, uint16_t reg) {
      if (slave == kSendsNothing && reg == 0x0130) {
        const int read = reads++;
        if (read == missed || read == missed + 2)
          mailbox.silent.insert(kSendsNothing);
        else
          mailbox.silent.erase(kSendsNothing);
      }
      return false;
    };
    for (int i = 0; i < 400; ++i) {
      s.cycle(s.transport->expectedWorkingCounter() - 3);
      if (i > Segment::kRound) {
        ASSERT_TRUE(s.delivered.empty()) << i;
      }
    }
    EXPECT_GT(reads, missed + 3);
  }
}

// Both send data and the counter stays as it was, so only AL reads after the swap explain it.
TEST(BusCore, ASwapOfSafeOpAndOpDuringASweepIsFoundWithinTheLossTimeout) {
  constexpr uint16_t kLost = 20;
  for (const uint16_t rises : {1, 9, 25})
    for (const uint16_t falls : {2, 14, 22})
      for (int into = 0; into <= Segment::kRound; ++into) {
        SCOPED_TRACE(std::to_string(rises) + " to OP, " + std::to_string(falls) +
                     " to SAFE-OP, cycle " + std::to_string(into));
        Segment s;
        s.run();
        s.put(rises, kSafeOp);
        for (int i = 0; i < 4 * Segment::kRound; ++i)
          s.cycle();
        s.put(kLost, kNone);
        for (int i = 0; i < into; ++i)
          s.cycle();
        s.put(rises, kOp);
        s.put(falls, kSafeOp);
        int withheld = 0, longest = 0;
        for (int i = 0; i < 3 * Segment::kLossCycles; ++i) {
          s.cycle();
          withheld = s.everyoneElseDelivered({kLost}) ? 0 : withheld + 1;
          longest = std::max(longest, withheld);
        }
        ASSERT_LE(longest, Segment::kRound);
      }
}

// As above, once more after the first shortfall was explained, or ended before it was.
TEST(BusCore, EveryShortfallGetsItsExtraRoundOfAlReads) {
  constexpr uint16_t kLost = 20, kRises = 9, kFalls = 2;
  for (int until = 0; until <= 3 * Segment::kRound; until += 3)
    for (const bool full : {false, true})
      for (int into = 0; into <= Segment::kRound; into += 2) {
        if (!full && until < 2 * Segment::kRound)
          continue; // the first swap is not explained yet
        SCOPED_TRACE(std::to_string(until) + (full ? " cycles, full, cycle " : " cycles, cycle ") +
                     std::to_string(into));
        Segment s;
        s.run();
        int withheld = 0, longest = 0;
        for (const bool second : {false, true}) {
          s.put(kFalls, kOp);
          s.put(kRises, kSafeOp);
          for (int i = 0; i < (second && full ? 0 : 4 * Segment::kRound); ++i)
            s.cycle();
          s.put(kLost, kNone);
          for (int i = 0; i < into; ++i)
            s.cycle();
          s.put(kRises, kOp);
          s.put(kFalls, kSafeOp);
          withheld = longest = 0;
          for (int i = 0; i < (second ? 3 * Segment::kLossCycles : until); ++i) {
            s.cycle();
            withheld = s.everyoneElseDelivered({kLost}) ? 0 : withheld + 1;
            longest = std::max(longest, withheld);
          }
          s.put(kLost, kOp);
          if (full) {
            s.put(kFalls, kOp);
            for (int i = 0; i < Segment::kRound; ++i)
              s.cycle();
          }
        }
        ASSERT_LT(longest, Segment::kLossCycles);
      }
}

TEST(BusCore, AMissedAlReadWithholdsOnlyItsOwnSlave) {
  constexpr uint16_t kLost = 20, kMissed = 5;
  Segment s;
  s.run();
  s.put(kLost, kNone);
  s.transport->mailbox_.silent.insert(kMissed); // its data keeps arriving
  for (int i = 0; i < 400; ++i) {
    if (s.bus->getSlaveALStatus(kMissed).state == kNone)
      s.transport->mailbox_.silent.erase(kMissed);
    s.cycle();
    ASSERT_GE(s.delivered.size(), size_t{Segment::kSlaves - 2}) << i;
    ASSERT_FALSE(s.delivered.count(kLost));
  }
  EXPECT_FALSE(s.transport->mailbox_.silent.count(kMissed)) << "never missed";
}

// The contact closed just for one read: by its AL state the slave is there, and it sends nothing.
TEST(BusCore, AnAlReadThatReachesALostSlaveWithholdsTheOthersOnlyBriefly) {
  constexpr uint16_t kLost = 20;
  for (int reached = 0; reached < 5; ++reached) {
    SCOPED_TRACE(reached);
    Segment s;
    s.run();
    s.put(kLost, kNone);
    auto& mailbox = s.transport->mailbox_;
    int reads = 0;
    mailbox.refuse = [&](uint16_t slave, uint16_t reg) {
      if (slave == kLost && reg == 0x0130) {
        if (reads++ == reached)
          mailbox.silent.erase(kLost);
        else
          mailbox.silent.insert(kLost);
      }
      return false;
    };
    int withheld = 0;
    for (int i = 0; i < 2000 && reads < reached + 3; ++i) {
      s.cycle();
      withheld += !s.everyoneElseDelivered({kLost});
      std::this_thread::sleep_for(std::chrono::microseconds(500)); // sweeps follow the clock
    }
    EXPECT_GE(reads, reached + 3);
    EXPECT_LE(withheld, Segment::kRound);
    s.put(3, kNone);
    EXPECT_EQ(s.cyclesWithheld({3, kLost}), 0) << "found silent, it is forgotten";
  }
}

// A lost frame empties every slave's inputs. One that answered in that cycle and is lost in the
// next has not answered without sending data.
TEST(BusCore, ALostFrameMakesNoSlaveOneThatAnswersWithoutData) {
  constexpr uint16_t kLost = 20;
  for (int into = 0; into < Segment::kSlaves; ++into) {
    SCOPED_TRACE(into);
    Segment s;
    s.run();
    s.put(kLost, kNone);
    for (int i = 0; i <= into; ++i)
      s.cycle();
    s.cycle(-1);
    const auto& mailbox = s.transport->mailbox_;
    if (!mailbox.flight || mailbox.reg != 0x0130 || mailbox.slave == kLost)
      continue;
    const uint16_t read = mailbox.slave;
    s.put(read, kNone);
    EXPECT_EQ(s.cyclesWithheld({kLost, read}), 0) << read;
  }
}

TEST(BusCore, DataAFullCounterOrANewStartForgetsWhoAnsweredWithoutData) {
  enum class After { Data, FullCounter, Restart };
  for (const auto after : {After::Data, After::FullCounter, After::Restart}) {
    SCOPED_TRACE(static_cast<int>(after));
    Segment s;
    s.run();
    s.zeros = {7};
    for (int i = 0; i < 2 * Segment::kRound; ++i)
      s.cycle(s.transport->expectedWorkingCounter() - 3);
    ASSERT_TRUE(s.delivered.empty());
    if (after == After::Restart) {
      s.bus->setState(ETHERCAT_SM_STATE::SAFE_OP);
      s.activate();
    } else if (after == After::FullCounter) {
      s.cycle(s.transport->expectedWorkingCounter());
    }
    const uint16_t lost = after == After::Data ? 20 : 7;
    s.zeros.clear();
    s.put(lost, kNone);
    EXPECT_EQ(s.cyclesWithheld({lost}), 0);
  }
}

TEST(BusCore, ASlaveRecordedSilentIsHandedOnOnlyAfterItsAlRead) {
  Segment s;
  s.run();
  s.put(20, kNone);
  s.put(5, kNone);
  for (int i = 0; i < 4 * Segment::kRound; ++i)
    s.cycle();
  ASSERT_EQ(s.bus->getSlaveALStatus(5).state, kNone);
  s.put(5, kOp);
  for (int i = 0; i <= Segment::kRound; ++i) {
    const bool silent = s.bus->getSlaveALStatus(5).state == kNone;
    s.cycle();
    EXPECT_GE(s.delivered.size(), size_t{Segment::kSlaves - 2}) << "the others wait for nothing";
    if (silent && s.bus->getSlaveALStatus(5).state == kNone) {
      EXPECT_FALSE(s.delivered.count(5));
    }
  }
  EXPECT_TRUE(s.everyoneElseDelivered({20}));
}

// Only the outputs' datagram came back, with a counter that happens to match.
TEST(BusCore, AMatchingCounterWithoutInputsHandsNothingOn) {
  for (const int settle : {0, 2 * Segment::kRound}) {
    Segment s;
    s.run();
    s.put(20, kNone);
    for (int i = 0; i < settle; ++i)
      s.cycle();
    for (uint16_t slave = 1; slave <= Segment::kSlaves; ++slave)
      s.zeros.insert(slave);
    s.cycle();
    EXPECT_TRUE(s.delivered.empty()) << settle;
  }
}

TEST(BusCore, AReturnedSlavesSilenceIsReadAgainAtOnce) {
  for (uint16_t slave = 1; slave <= Segment::kSlaves; ++slave) {
    SCOPED_TRACE(slave);
    Segment s;
    s.run();
    s.put(slave, kNone);
    for (int i = 0; i < Segment::kRound; ++i) // the others' data does not wait for the read
      s.cycle();
    ASSERT_EQ(s.bus->getSlaveALStatus(slave).state, kNone);
    s.put(slave, kOp);
    int cycles = 0;
    while (s.bus->getSlaveALStatus(slave).state == kNone && cycles <= Segment::kRound) {
      s.cycle();
      ++cycles;
    }
    EXPECT_LE(cycles, Segment::kRound);
  }
}

// A sweep cut while the counter changed leaves slaves due, and they may have come back meanwhile.
TEST(BusCore, NoSilenceOutlastsTheReturnOfFlappingSlaves) {
  constexpr uint16_t kFirst = 3, kLast = 7;
  for (int flaps = 0; flaps < 60; ++flaps) {
    SCOPED_TRACE(flaps);
    Segment s;
    s.run();
    const auto put = [&](uint16_t state) {
      for (uint16_t slave = kFirst; slave <= kLast; ++slave)
        s.put(slave, state);
    };
    for (int i = 0; i < 4 * flaps; ++i) {
      if (i % 2 == 0)
        put(i % 4 ? kOp : kNone);
      s.cycle();
    }
    put(kOp);
    for (int i = 0; i < 2 * Segment::kRound; ++i)
      s.cycle();
    for (uint16_t slave = kFirst; slave <= kLast; ++slave) {
      const auto al = s.bus->getSlaveALStatus(slave);
      EXPECT_FALSE(al.observed && al.state == kNone) << "slave " << slave;
    }
  }
}

// An AL read waits for the SDO before it, six datagrams, so the bound of one round does not hold.
TEST(BusCore, ASlaveLostDuringSdoTrafficIsFoundOneReadPerSdo) {
  Segment s;
  s.run();
  s.transport->mailbox_.coe = true;
  std::array<MailboxRequest::Ptr, 2> stream; // one under way, one waiting
  int answered = 0;
  auto cycle = [&] {
    for (auto& sdo : stream)
      if (!sdo || sdo->status != MailboxStatus::Pending) {
        answered += sdo && sdo->status == MailboxStatus::Success;
        sdo = s.bus->requestSdo(1, 0x1018, 4, 4);
      }
    s.cycle();
    ASSERT_LE(s.datagrams, 1);
  };
  for (int i = 0; i < 20; ++i)
    cycle();
  s.put(Segment::kSlaves, kNone);
  answered = 0;
  int withheld = 0;
  for (; withheld < 1000; ++withheld) {
    cycle();
    if (s.everyoneElseDelivered({Segment::kSlaves}))
      break;
    ASSERT_TRUE(s.delivered.empty());
  }
  EXPECT_LE(withheld, 13 * Segment::kRound) << "at most the two SDOs between two reads";
  EXPECT_GE(answered, withheld / 13) << "the SDOs go on";
  RecordProperty("withheld", withheld);
}

TEST(BusCore, AnUnexplainedSteadyShortfallSweepsOnceAPeriod) {
  // Counter 0 with nobody answering, no frame back at all, and a constant deficit.
  for (const std::string fault : {"silent", "no frame", "deficit"}) {
    SCOPED_TRACE(fault);
    Segment s;
    s.run();
    if (fault != "deficit")
      for (int slave = 1; slave <= Segment::kSlaves; ++slave)
        s.put(static_cast<uint16_t>(slave), kNone);
    const int wkc = fault == "silent" ? 0 : fault == "no frame" ? -1 : s.counter() - 1;
    for (int i = 0; i < 6 * Segment::kSlaves; ++i) { // the sweep and its error counters
      s.cycle(wkc);
      EXPECT_TRUE(s.delivered.empty());
    }
    int datagrams = 0;
    const auto began = std::chrono::steady_clock::now();
    for (int i = 0; i < 50; ++i) {
      s.cycle(wkc);
      datagrams += s.datagrams;
    }
    if (std::chrono::steady_clock::now() - began < EthercatBusBase::kDegradedSweepPeriod / 2) {
      EXPECT_EQ(datagrams, 0);
    }
  }
}

TEST(BusCore, ACounterThatNeverSettlesStarvesNeitherTheSlaveCountNorAnSdo) {
  Segment s;
  s.run();
  s.put(3, kNone);
  s.transport->mailbox_.answering = Segment::kSlaves - 1;
  int cycles = 0;
  auto flap = [&] {
    s.put(9, ++cycles % 2 ? kNone : kOp);
    s.cycle();
    EXPECT_LE(s.datagrams, 1);
  };
  const auto deadline = std::chrono::steady_clock::now() + kCountWait;
  while (!s.bus->getRespondingSlaves() && std::chrono::steady_clock::now() < deadline) {
    flap();
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  EXPECT_EQ(s.bus->getRespondingSlaves(), std::optional<int>(Segment::kSlaves - 1));
  const auto sdo = s.bus->requestSdo(1, 0x1018, 4, 4);
  const std::string first = "mbx:start:1:" + std::to_string(0x080d); // SM1 status
  int waited = 0;
  do
    flap();
  while (!std::count(s.log.events.begin(), s.log.events.end(), first) && ++waited < 10);
  EXPECT_LE(waited, 1) << "an SDO waits for one AL read at most";
}

TEST(BusCore, AReturnedSlavesOldSilenceDoesNotExplainAnothersLoss) {
  Segment s;
  s.run();
  s.put(20, kNone);
  ASSERT_LE(s.cyclesWithheld({20}), Segment::kRound);
  s.put(20, kOp);
  s.cycle();
  ASSERT_EQ(s.delivered.size(), size_t(Segment::kSlaves)) << "a full exchange";
  // The counter misses as much as with slave 20 silent, but it is slave 4's.
  s.put(4, kNone);
  EXPECT_LE(s.cyclesWithheld({4}), Segment::kRound);
}
