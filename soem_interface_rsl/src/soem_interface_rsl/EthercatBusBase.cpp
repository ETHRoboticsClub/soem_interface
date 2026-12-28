/*
** Copyright (2019-2020) Robotics Systems Lab - ETH Zurich:
** Markus Staeuble, Jonas Junger, Johannes Pankert, Philipp Leemann,
** Tom Lankhorst, Samuel Bachmann, Gabriel Hottiger, Lennert Nachtigall,
** Mario Mauerer, Remo Diethelm
**
** This file is part of the soem_interface_rsl.
**
** The soem_interface_rsl is free software: you can redistribute it and/or modify
** it under the terms of the GNU General Public License as published by
** the Free Software Foundation, either version 3 of the License, or
** (at your option) any later version.
**
** The seom_interface is distributed in the hope that it will be useful,
** but WITHOUT ANY WARRANTY; without even the implied warranty of
** MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
** GNU General Public License for more details.
**
** You should have received a copy of the GNU General Public License
** along with the soem_interface_rsl.  If not, see <https://www.gnu.org/licenses/>.
*/

#include <soem_interface_rsl/EthercatBusBase.hpp>

#include "WorkingCounterReport.hpp"

#include <algorithm>
#include <soem_interface_rsl/EthercatSlaveBase.hpp>

// Only the ETG constants, error-string tables and SOEM timeouts; every segment
// access goes through the BusTransport.
#include <soem_rsl/ethercat.h>

#include <cstdio>
#include <set>
#include <sstream>

namespace soem_interface_rsl {

struct EthercatBusBaseTemplateAdapter::EthercatSlaveBaseImpl {
  EthercatSlaveBaseImpl() = delete;
  explicit EthercatSlaveBaseImpl(std::unique_ptr<BusTransport> transport)
      : transport_(std::move(transport)), mailbox_(transport_->mailbox()), wkc_(0) {
    for (auto& status : observedAL_) status.store(kUnobservedAL);
  }

  const std::string& getName() const { return transport_->name(); }

  std::optional<std::chrono::steady_clock::time_point>
  getProcessDataSourceTime(uint16_t slave) const {
    std::lock_guard<std::mutex> guard(sourceTimeMutex_);
    if (slave >= processDataSourceTimes_.size()) return std::nullopt;
    return processDataSourceTimes_[slave];
  }

  bool busIsAvailable() const { return transport_->available(); }

  int getNumberOfSlaves() const {
    if (!initlialized_) {
      MELO_WARN_STREAM("[SOEM_Interface] requesting number of slaves on not inited bus.")
      return 0;
    }
    std::lock_guard<std::mutex> contextLock(contextMutex_);
    return transport_->slaveCount();
  }

  bool addSlave(const EthercatSlaveBasePtr& slave) {
    for (const auto& existingSlave : slaves_) {
      if (slave->getAddress() == existingSlave->getAddress()) {
        MELO_ERROR_STREAM("[" << getName() << "] "
                              << "Slave '" << existingSlave->getName() << "' and slave '" << slave->getName()
                              << "' have identical addresses (" << slave->getAddress() << ").");
        return false;
      }
    }

    slaves_.push_back(slave);
    // ensure that they are sorted in adress order. this makes access simpler (access via slaveaddress -1)
    std::sort(slaves_.begin(), slaves_.end(),
              [](const EthercatSlaveBasePtr& a, const EthercatSlaveBasePtr& b) -> bool { return a->getAddress() < b->getAddress(); });
    {
      std::lock_guard<std::mutex> guard(sourceTimeMutex_);
      processDataSourceTimes_.resize(std::max(
          processDataSourceTimes_.size(), static_cast<std::size_t>(slave->getAddress()) + 1));
      // A fake producer advertises an engaged zero before its first complete
      // frame; preserve that distinction from real SOEM's nullopt fallback.
      processDataSourceTimes_[slave->getAddress()] = transport_->processDataSourceTime();
    }
    return true;
  }

  bool startup(std::atomic<bool>& abortFlag, const bool sizeCheck, int maxDiscoverRetries) {
    startupSlaveCountMismatch_.reset();
    const std::string& name_ = getName();
    if (!busIsAvailable()) {
      const std::string why = transport_->availabilityDiagnosis();
      MELO_ERROR_STREAM("[" << name_ << "] "
                            << "Bus is not available." << (why.empty() ? "" : " " + why));
      if (why.empty()) printSoemInterfaces();
      return false;
    }

    {
      std::lock_guard<std::mutex> contextLock(contextMutex_);
      if (!transport_->open()) {
        MELO_ERROR_STREAM("[" << name_ << "] "
                              << "No socket connection. Execute as root.");
        return false;
      }
      for (int retry = 0; retry <= maxDiscoverRetries; retry++) {
        if (abortFlag) {
          MELO_WARN_STREAM("[soem_interface_rsl::" << name_ << "] "
                                                   << "Shutdown during waiting for slaves.");
          transport_->close();
          return false;  // avoid that executation continues.
        }
        const int detected = transport_->detectSlaves();
        if (detected == static_cast<int>(slaves_.size())) break;
        if (retry == maxDiscoverRetries) {
          startupSlaveCountMismatch_ = EthercatBusBase::StartupSlaveCountMismatch{
              EthercatBusBase::StartupSlaveCountMismatch::Phase::Discovery,
              static_cast<int>(slaves_.size()), detected};
          MELO_ERROR_STREAM("[soem_interface_rsl::" << name_ << "] "
                                                    << "No slaves have been found.");
          transport_->close();
          return false;
        }
        // Sleep and retry.
        soem_interface_rsl::threadSleep(ecatConfigRetrySleep_);
        MELO_INFO_STREAM("[soem_interface_rsl::" << name_ << "] No slaves have been found, retrying " << retry + 1 << "/"
                                                 << maxDiscoverRetries << " ...");
      }

      // A slot that answered the scan but failed its identity/mailbox setup
      // leaves the segment unusable; the bus cannot be configured around it.
      const int enumerated = transport_->enumerate();
      if (enumerated != static_cast<int>(slaves_.size())) {
        startupSlaveCountMismatch_ = EthercatBusBase::StartupSlaveCountMismatch{
            EthercatBusBase::StartupSlaveCountMismatch::Phase::Enumeration,
            static_cast<int>(slaves_.size()), enumerated};
        MELO_ERROR_STREAM("[soem_interface_rsl::" << name_ << "] "
                                                  << "Slave enumeration did not configure every expected slave.");
        transport_->close();
        return false;
      }

      int nSlaves = transport_->slaveCount();
      // Print the slaves which have been detected.
      MELO_INFO_STREAM("[soem_interface_rsl::" << name_ << "] The following " << nSlaves << " slaves have been found and configured:");
      for (int slave = 1; slave <= nSlaves; slave++) {
        MELO_INFO_STREAM("[soem_interface_rsl::" << name_ << "] Address: " << slave << " - Name: '"
                                                 << transport_->slave(static_cast<uint16_t>(slave)).name << "'");
      }

      // Check if the given slave addresses are valid.
      bool slaveAddressesAreOk = true;
      for (const auto& slave : slaves_) {
        auto address = static_cast<int>(slave->getAddress());
        if (address == 0) {
          MELO_ERROR_STREAM("[soem_interface_rsl::" << name_ << "] "
                                                    << "Slave '" << slave->getName() << "': Invalid address " << address << ".");
          slaveAddressesAreOk = false;
        }
        if (address > nSlaves) {
          MELO_ERROR_STREAM("[soem_interface_rsl::" << name_ << "] "
                                                    << "Slave '" << slave->getName() << "': Invalid address " << address << ", "
                                                    << "only " << nSlaves << " slave(s) found.");
          slaveAddressesAreOk = false;
        }
      }
      if (!slaveAddressesAreOk) {
        transport_->close();
        return false;
      }

      // some slave might require SAFE_OP during setup...
      busDiagnosisLog_.errorCounters_.resize(slaves_.size());
      operationalWanted_.assign(slaves_.size() + 1, {});
      sweepCounters_.assign(slaves_.size(), {});
      sweepCountersRead_.assign(slaves_.size(), false);
      alDue_.assign(slaves_.size(), false);
      suspects_.assign(slaves_.size(), false);
      withoutData_.assign(slaves_.size(), false);
      answersWithoutData_.assign(slaves_.size(), false);
      missedOnce_.assign(slaves_.size(), false);
      recordedCounters_.assign(slaves_.size(), {});
      nSlaves_ = slaves_.size();
      initlialized_ = true;
      setStateLocked(EC_STATE_PRE_OP);
      waitForStateLocked(EC_STATE_PRE_OP, 0);
    }

    // Validate the entire live chain before any slave startup can configure a drive.
    bool preflightOk = true;
    for (auto& slave : slaves_) {
      if (abortFlag) return false;
      if (!slave->preflightStartup()) {
        MELO_ERROR_STREAM("[soem_interface_rsl::" << name_ << "] Slave '" << slave->getName()
                          << "' failed read-only startup preflight.");
        preflightOk = false;
      }
    }
    if (!preflightOk) return false;

    // Initialize the communication interfaces of all slaves.
    for (auto& slave : slaves_) {
      MELO_INFO_STREAM("[soem_interface_rsl::" << name_ << "] Starting slave: " << slave->getName())
      if (!slave->startup()) {
        MELO_ERROR_STREAM("[soem_interface_rsl::" << name_ << "] Slave '" << slave->getName() << "' was not initialized successfully.");
        return false;
      } else {
        MELO_DEBUG_STREAM("[soem_interface_rsl::" << name_ << "] Successfully started slave: " << slave->getName())
      }
    }

    std::lock_guard<std::mutex> contextLock(contextMutex_);
    // Set up the communication IO mapping.
    // Note: mapProcessImage requests the slaves to go to SAFE-OP.
    [[maybe_unused]] int ioMapSize = transport_->mapProcessImage();
    MELO_DEBUG_STREAM("[soem_interface_rsl::" << name_ << "] Configured ioMap with size: " << ioMapSize)

    // Check if the size of the IO mapping fits our slaves.
    bool ioMapIsOk = true;
    // do this check only if 'sizeCheck' is true
    if (sizeCheck) {
      for (const auto& slave : slaves_) {
        const EthercatSlaveBase::PdoInfo pdoInfo = slave->getCurrentPdoInfo();
        const auto address = static_cast<uint16_t>(slave->getAddress());
        const auto rxSize = transport_->outputs(address).size;
        const auto txSize = transport_->inputs(address).size;
        if (pdoInfo.rxPdoSize_ != rxSize) {
          MELO_ERROR_STREAM("[soem_interface_rsl::" << name_ << "] "
                                                    << "RxPDO size mismatch: The slave '" << slave->getName() << "' expects a size of "
                                                    << pdoInfo.rxPdoSize_ << " bytes but the slave found at its address "
                                                    << slave->getAddress() << " requests " << rxSize << " bytes).");
          ioMapIsOk = false;
        }
        if (pdoInfo.txPdoSize_ != txSize) {
          MELO_ERROR_STREAM("[soem_interface_rsl::" << name_ << "] "
                                                    << "TxPDO size mismatch: The slave '" << slave->getName() << "' expects a size of "
                                                    << pdoInfo.txPdoSize_ << " bytes but the slave found at its address "
                                                    << slave->getAddress() << " requests " << txSize << " bytes).");
          ioMapIsOk = false;
        }
      }
    }
    if (!ioMapIsOk) {
      return false;
    }

    // Initialize the memory with zeroes.
    for (int slave = 1; slave <= transport_->slaveCount(); slave++) {
      const auto address = static_cast<uint16_t>(slave);
      auto in = transport_->inputs(address);
      auto out = transport_->outputs(address);
      if (in.data != nullptr) memset(in.data, 0, in.size);
      if (out.data != nullptr) memset(out.data, 0, out.size);
    }

    workingCounterTooLowCounter_ = 0;

    return true;
  }

  std::optional<EthercatBusBase::StartupSlaveCountMismatch> getStartupSlaveCountMismatch() const {
    return startupSlaveCountMismatch_;
  }

  void updateRead() {
    if (!sentProcessData_) {
      MELO_DEBUG_STREAM("No process data to read.");
      return;
    }

    //! Receive the EtherCAT data.
    updateReadStamp_ = std::chrono::high_resolution_clock::now();
    std::optional<std::chrono::steady_clock::time_point> sourceTime;
    {
      std::lock_guard<std::mutex> guard(contextMutex_);
      wkc_ = transport_->receiveProcessData(std::chrono::microseconds(EC_TIMEOUTRET));
      sourceTime = transport_->processDataSourceTime();
      cyclesWithoutFrame_ = wkc_ < 0 ? cyclesWithoutFrame_ + 1 : 0;
    }
    sentProcessData_ = false;
    serviceMailbox();

    int expectedWorkingCounter = transport_->expectedWorkingCounter();
    //! Check the working counter.
    if (wkc_ < expectedWorkingCounter) {
      ++workingCounterTooLowCounter_;
      if (wkc_ != previousWkc_) {
        requestSweep();
      } else if (!diagnosticSweep_ &&
                 (sweepDue_ || updateReadStamp_ - lastSweepEnd_ >= EthercatBusBase::kDegradedSweepPeriod)) {
        startSweep();
      }
      previousWkc_ = wkc_;
      reportWorkingCounter(expectedWorkingCounter);
      // One slave lost in the frame in which another returns leaves the sum as it was: a slave
      // that starts or stops leaving data has every slave read again, also if a sweep runs already.
      if (slavesWithDataChanged()) requestSweep();
      // The working counter is one sum over the frame. When it equals exactly
      // what the slaves the AL sweep sees exchanging contribute, their data is
      // valid and only the others are withheld: one rebooted or unpowered slave
      // does not stale the whole bus. Those that left data may explain it instead, unless a slave
      // answers without sending any: it may take its outputs, and then another that takes none
      // would stay hidden. Any other shortfall withholds everyone.
      const bool dataTells = std::find(answersWithoutData_.begin(), answersWithoutData_.end(), true) ==
                             answersWithoutData_.end();
      const bool explainedByData = dataTells && wkc_ == workingCounterOf(Exchanging::ByData);
      if (!explainedByData && wkc_ != workingCounterOf(Exchanging::ByAl)) {
        // Every slave is read, but one may have changed after its read: once more at once, and
        // after that at the sweep's period.
        if (alReadsLeft_ == 0 && !sweptAgain_) {
          sweptAgain_ = true;
          requestSweep();
        }
        if (!dataTells) readAgainWithoutData();
        return;
      }
      sweptAgain_ = false;
      for (size_t i = 0; i < slaves_.size(); ++i) {
        const auto address = static_cast<uint16_t>(slaves_[i]->getAddress());
        if (!exchanging(address) || withoutData_[i]) continue;
        slaves_[i]->updateRead();
        std::lock_guard<std::mutex> guard(sourceTimeMutex_);
        processDataSourceTimes_[address] = sourceTime;
      }
      return;
    }
    // Reset working counter too low counter.
    workingCounterTooLowCounter_ = 0;
    std::fill(answersWithoutData_.begin(), answersWithoutData_.end(), false);
    askedWithoutData_ = sweptAgain_ = false;
    // A slave recorded silent is back.
    if (wkc_ != previousWkc_ && std::any_of(slaves_.begin(), slaves_.end(), [this](const auto& slave) {
          return observedAL_[static_cast<uint16_t>(slave->getAddress())].load() == EC_STATE_NONE;
        }))
      requestSweep();
    // A sweep that was cut may have left one of them recorded silent.
    if (sweepDue_ && !diagnosticSweep_) startSweep();
    previousWkc_ = wkc_;
    exchangedSinceAl_.fill(true);
    reportWorkingCounter(expectedWorkingCounter);

    //! Each slave attached to this bus reads its data to the buffer.
    for (auto& slave : slaves_) {
      slave->updateRead();
    }
    {
      std::lock_guard<std::mutex> guard(sourceTimeMutex_);
      for (const auto& slave : slaves_)
        processDataSourceTimes_[static_cast<uint16_t>(slave->getAddress())] = sourceTime;
    }
  }

  void updateWrite() {
    if (sentProcessData_) {
      MELO_DEBUG_STREAM("[soem_interface_rsl] Sending new process data without reading the previous one.");
    }

    //! Each slave attached to this bus write its data to the buffer.
    for (auto& slave : slaves_) {
      slave->updateWrite();
    }

    //! Send the EtherCAT data.
    updateWriteStamp_ = std::chrono::high_resolution_clock::now();
    std::lock_guard<std::mutex> guard(contextMutex_);
    // A frame that does not come back must not leave the last one's inputs as its own.
    for (const auto& slave : slaves_) {
      const auto in = transport_->inputs(static_cast<uint16_t>(slave->getAddress()));
      std::fill_n(in.data, in.size, uint8_t{0});
    }
    transport_->sendProcessData();
    sentProcessData_ = true;
  }

  const std::chrono::time_point<std::chrono::high_resolution_clock>& getUpdateReadStamp() const { return updateReadStamp_; }

  const std::chrono::time_point<std::chrono::high_resolution_clock>& getUpateWriteStamp() const { return updateWriteStamp_; }

  void shutdown() {
    if (initlialized_) {
      {
        std::lock_guard<std::mutex> guard(contextMutex_);
        // Set the slaves to state Init; a slave off the bus cannot hold this up.
        if (transport_->slaveCount() > 0) setStateSkippingSilentLocked(EC_STATE_INIT);
      }  // release the contextMutex_ in case slave wants to do low_level commands at shutdown.
      for (auto& slave : slaves_) {
        slave->shutdown();
      }
    }

    // Close the port.
    std::lock_guard<std::mutex> guard(contextMutex_);
    MELO_INFO_STREAM("[soem_interface_rsl::" << getName() << "] Closing socket ...");
    transport_->close();
    // Sleep to make sure the socket is closed, because ecx_close is non-blocking.
    soem_interface_rsl::threadSleep(0.5);
    initlialized_ = false;
  }

  bool setStateSkippingSilent(const uint16_t state) {
    std::lock_guard<std::mutex> guard(contextMutex_);
    return setStateSkippingSilentLocked(state);
  }

  void setState(const uint16_t state, const uint16_t slave = 0) {
    std::lock_guard<std::mutex> guard(contextMutex_);
    setStateLocked(state, slave);
  }

  bool waitForState(const uint16_t state, const uint16_t slave = 0, const unsigned int maxRetries = 20) {
    std::lock_guard<std::mutex> guard(contextMutex_);
    return waitForStateLocked(state, slave, maxRetries);
  }

  ETHERCAT_SM_STATE getEthercatState(const uint16_t slave = 0) {
    uint16_t stateRaw = getState(slave);
    // check if Error
    if ((stateRaw & 0xf0) == EC_STATE_ERROR) {
      return ETHERCAT_SM_STATE::ERROR;
    }
    switch (stateRaw & 0x0f) {
      case EC_STATE_INIT:
        return ETHERCAT_SM_STATE::INIT;
      case EC_STATE_BOOT:
        return ETHERCAT_SM_STATE::BOOT;
      case EC_STATE_PRE_OP:
        return ETHERCAT_SM_STATE::PRE_OP;
      case EC_STATE_SAFE_OP:
        return ETHERCAT_SM_STATE::SAFE_OP;
      case EC_STATE_OPERATIONAL:
        return ETHERCAT_SM_STATE::OPERATIONAL;
      default:
        return ETHERCAT_SM_STATE::NONE;  // should not happen.
    }
    return ETHERCAT_SM_STATE::NONE;
  }

  bool busIsOk() const { return workingCounterTooLowCounter_ < maxWorkingCounterTooLow_; }

  void reportWorkingCounter(int expectedWorkingCounter) {
    using Event = WorkingCounterReport::Event;
    const auto& report = workingCounterReport_;
    switch (workingCounterReport_.update(workingCounterTooLowCounter_, WorkingCounterReport::Clock::now())) {
      case Event::None:
        break;
      case Event::Shortfalls:
        recordEvidenceNext(expectedWorkingCounter);
        MELO_WARN_STREAM("[soem_interface_rsl::" << getName() << "] Working counter is too low: " << wkc_.load() << " < "
                                                 << expectedWorkingCounter << " (" << report.shortfalls()
                                                 << " shortfall(s) began since the last report)")
        break;
      case Event::BusLost:
        recordEvidenceNext(expectedWorkingCounter);
        MELO_ERROR_STREAM("[soem_interface_rsl::" << getName() << "] Bus is not ok: working counter too low for "
                                                  << report.lostCycles() << " cycles in a row (" << wkc_.load() << " < "
                                                  << expectedWorkingCounter << ")")
        break;
      case Event::StillLost:
        MELO_ERROR_STREAM("[soem_interface_rsl::" << getName() << "] Bus is still not ok: working counter too low for "
                                                  << report.lostCycles() << " cycles in a row (" << wkc_.load() << " < "
                                                  << expectedWorkingCounter << ")")
        break;
      case Event::BusRecovered:
        MELO_WARN_STREAM("[soem_interface_rsl::" << getName() << "] Bus is ok again after " << report.lostCycles()
                                                 << " cycles with a too-low working counter")
        break;
    }
  }

  MailboxRequest::Ptr requestSdo(uint16_t slave, uint16_t index, uint8_t sub, uint8_t size,
                                 bool write, uint32_t value) {
    return mailbox_.submit(write ? MailboxRequest::Kind::Write : MailboxRequest::Kind::Read,
                           slave, index, sub, size, value);
  }

  void serviceMailbox() {
    std::lock_guard<std::mutex> guard(contextMutex_);
    if (!cyclicActive_) return;
    mailbox_.tick();
    serviceRecovery();
    if (diagnosticRequest_) {
      const auto status = diagnosticRequest_->status.load(std::memory_order_acquire);
      if (status == MailboxStatus::Pending) return;
      const uint16_t address = diagnosticRequest_->slave;
      if (diagnosticRequest_->index == ECT_REG_ALSTAT) {
        // A read that was not sent, or whose reply did not come back, says nothing about the
        // slave: its last record stands and it stays due. On a dead link it is silence.
        const bool unanswered = status == MailboxStatus::Timeout || status == MailboxStatus::NotSent;
        // One silent read of a slave that answers without data may be a miss, and with that slave
        // counted as gone another that takes no outputs would be trusted: the second counts.
        const bool missed = status == MailboxStatus::TransportError && answersWithoutData_[diagnosticSlave_] &&
                            !missedOnce_[diagnosticSlave_];
        if (!unanswered) missedOnce_[diagnosticSlave_] = missed;
        const bool replyLost = missed || (unanswered && cyclesWithoutFrame_ < EthercatBusBase::kLinkDownCycles);
        if (status == MailboxStatus::Success) {
          const auto& data = diagnosticRequest_->registers;
          const AlStatus observed{static_cast<uint16_t>(data[0] | (uint16_t(data[1]) << 8)),
                                  static_cast<uint16_t>(data[4] | (uint16_t(data[5]) << 8))};
          transport_->recordAlStatus(address, observed);
          observe(address, uint32_t(observed.state) | (uint32_t(observed.code) << 16));
        } else if (!replyLost) {
          // No answer is an observation: the slave is off the bus. A cancelled or unavailable
          // read says nothing.
          transport_->recordAlStatus(address, {EC_STATE_NONE, transport_->alStatus(address).code});
          const bool silent = unanswered || status == MailboxStatus::TransportError;
          observe(address, silent ? uint32_t(EC_STATE_NONE) : kUnobservedAL);
        }
        if (observedAL_[address].load() == EC_STATE_NONE) suspects_[diagnosticSlave_] = true;
        if (!replyLost)
          answersWithoutData_[diagnosticSlave_] =
              status == MailboxStatus::Success && askedWithoutData_ && exchanging(address);
        ++alReads_;
        // An answer from before the counter's last change leaves the slave due.
        if (!replyLost && !readBeforeChange_ && alDue_[diagnosticSlave_]) {
          alDue_[diagnosticSlave_] = false;
          --alReadsLeft_;
        }
        readBeforeChange_ = false;
      } else {
        if (status == MailboxStatus::Success) {
          const auto& raw = diagnosticRequest_->registers;
          size_t i = 0;
          for (const auto& reg : REG::ERROR_COUNTERS_LIST) {
            const uint8_t value = raw[reg.addr - kEscCountersBase];
            auto& counter = busDiagnosisLog_.errorCounters_[counterSlave_][i++];
            counter.fullValue += static_cast<uint8_t>(value - counter.previousValue);
            counter.previousValue = value;
          }
          std::copy_n(raw.begin(), kEscCountersSpan, sweepCounters_[counterSlave_].begin());
          sweepCountersRead_[counterSlave_] = true;
        }
        ++counterSlave_;
      }
      diagnosticRequest_.reset();
    }
    if (diagnosticSweep_ && !slaves_.empty()) serviceSweep();
    serviceSlaveCount();
  }

  // An AL sweep reads every slave's AL status, one datagram a cycle, then the ESC error
  // counters if they are wanted.
  void startSweep() {
    diagnosticSweep_ = true;
    sweepDue_ = false;
    alReads_ = 0;
    counterSlave_ = 0;
    std::fill(sweepCountersRead_.begin(), sweepCountersRead_.end(), false);
    dueEverySlave();
  }

  void dueEverySlave() {
    std::fill(alDue_.begin(), alDue_.end(), true);
    alReadsLeft_ = slaves_.size();
    readBeforeChange_ = diagnosticRequest_ && diagnosticRequest_->index == ECT_REG_ALSTAT;
  }

  // The working counter fell, or changed while short: the slave behind it may have been read
  // before the change, so every slave is read after it.
  void requestSweep() {
    if (diagnosticSweep_) dueEverySlave();
    else startSweep();
  }

  // Asks every slave, also those recorded silent: two of them may swap before they are read.
  bool slavesWithDataChanged() {
    bool changed = false;
    for (size_t i = 0; i < slaves_.size(); ++i) {
      const bool empty = !slaves_[i]->answered();
      changed = changed || empty != withoutData_[i];
      withoutData_[i] = empty;
      if (empty) continue;
      answersWithoutData_[i] = false;
      if (i == diagnosticSlave_) askedWithoutData_ = false;
    }
    return changed;
  }

  // A loose contact may have closed just for the AL read. While that leaves the counter
  // unexplained, the slave is read again.
  void readAgainWithoutData() {
    for (size_t i = 0; i < slaves_.size(); ++i) {
      if (!answersWithoutData_[i] || alDue_[i]) continue;
      alDue_[i] = true;
      ++alReadsLeft_;
    }
  }

  void serviceSweep() {
    if (evidencePending_ && counterSlave_ == 0) {
      sweepEvidence_ = true;
      evidencePending_ = false;
    }
    // A counter that never settles keeps every slave due. After enough reads the error counters
    // take every other turn and the sweep ends, for the slave count and the drop evidence.
    const bool overdue = alReads_ >= kMaxSweepRounds * slaves_.size();
    if (alReadsLeft_ > 0 && !(overdue && alReads_ % 2 == 0)) {
      diagnosticSlave_ = nextAlRead();
      // Not after a single empty frame: a lost one empties them all.
      askedWithoutData_ = workingCounterTooLowCounter_ > 0 && withoutData_[diagnosticSlave_];
      submitDiagnostic(diagnosticSlave_, ECT_REG_ALSTAT, 6);
      return;
    }
    // A slave that did not answer its AL read would only time out again.
    const bool counters = diagnosticCounters_ || sweepEvidence_;
    while (counters && counterSlave_ < slaves_.size() && !answeredAl(counterSlave_)) ++counterSlave_;
    if (counters && counterSlave_ < slaves_.size()) {
      if (overdue) ++alReads_;
      submitDiagnostic(counterSlave_, kEscCountersBase, kEscCountersSpan);
      return;
    }
    const bool cut = alReadsLeft_ > 0;
    endSweep();
    sweepDue_ = cut;
  }

  // Slaves once seen silent, or without data now, come first, taking turns with the round over
  // the others. Whose turn it is follows no period, or a flapping slave could stay in step with
  // its reads and be recorded wrong each time.
  size_t nextAlRead() {
    turn_ ^= turn_ << 13;
    turn_ ^= turn_ >> 17;
    turn_ ^= turn_ << 5;
    if (turn_ & 1) {
      const size_t suspect = nextDue(suspectCursor_, true);
      if (suspect < slaves_.size()) {
        suspectCursor_ = suspect + 1;
        return suspect;
      }
    }
    const size_t slave = nextDue(roundCursor_, false);
    roundCursor_ = slave + 1;
    return slave;
  }

  // The first slave due from `first` on, wrapping; the number of slaves if none is.
  size_t nextDue(size_t first, bool suspectsOnly) const {
    for (size_t step = 0; step < slaves_.size(); ++step) {
      const size_t i = (first + step) % slaves_.size();
      if (alDue_[i] && (!suspectsOnly || suspects_[i] || withoutData_[i])) return i;
    }
    return slaves_.size();
  }

  // Goes out in this cycle if the wire is free, so a sweep takes one cycle per slave.
  void submitDiagnostic(size_t index, uint16_t reg, uint8_t size) {
    diagnosticRequest_ = mailbox_.submit(MailboxRequest::Kind::Register,
        static_cast<uint16_t>(slaves_[index]->getAddress()), reg, 0, size);
    mailbox_.startIfIdle();
  }

  bool answeredAl(size_t index) const {
    const uint32_t observed = observedAL_[slaves_[index]->getAddress()].load();
    return observed != kUnobservedAL && observed != EC_STATE_NONE;
  }

  void endSweep() {
    diagnosticSweep_ = false;
    busDiagnosisLog_.ecatApplicationLayerStatus = EC_STATE_OPERATIONAL;
    for (const auto& device : slaves_) {
      const auto previous = busDiagnosisLog_.ecatApplicationLayerStatus;
      const auto state = transport_->alStatus(static_cast<uint16_t>(device->getAddress())).state;
      busDiagnosisLog_.ecatApplicationLayerStatus = std::min(int(previous & 0x0f), int(state & 0x0f)) |
                                                   ((previous | state) & EC_STATE_ERROR);
    }
    busDiagnosisLog_.fullyUpdated = true;
    lastSweepEnd_ = std::chrono::high_resolution_clock::now();
    if (sweepEvidence_) recordEvidence();
    sweepEvidence_ = false;
  }

  void observe(uint16_t address, uint32_t status) {
    observedAL_[address].store(status);
    exchangedSinceAl_[address] = false;
  }

  // What a slave's process data is judged by: its last AL answer, unless a full exchange
  // since then showed it back.
  uint32_t judgedAl(uint16_t address) const {
    return exchangedSinceAl_[address] ? kUnobservedAL : observedAL_[address].load();
  }

  // A slave exchanges process data in SAFE-OP and OP; one the sweep has not
  // observed is assumed to.
  bool exchanging(uint16_t address) const {
    const uint32_t observed = judgedAl(address);
    if (observed == kUnobservedAL) return true;
    const uint16_t state = observed & 0x0f;
    return state == EC_STATE_SAFE_OP || state == EC_STATE_OPERATIONAL;
  }

  // Which slaves exchange is told by the AL answers, or by who left data in this frame.
  enum class Exchanging { ByAl, ByData };

  // The working counter those slaves produce, as SOEM's expected working counter counts them:
  // 2 for outputs and 1 for inputs each. A slave in SAFE-OP takes no outputs and adds only its
  // inputs' 1.
  int workingCounterOf(Exchanging rule) const {
    int wkc = 0;
    for (size_t i = 0; i < slaves_.size(); ++i) {
      const auto address = static_cast<uint16_t>(slaves_[i]->getAddress());
      if (rule == Exchanging::ByData ? withoutData_[i] : !exchanging(address)) continue;
      const uint32_t observed = judgedAl(address);
      const bool takesOutputs = observed == kUnobservedAL || (observed & 0x0f) != EC_STATE_SAFE_OP;
      wkc += (takesOutputs && transport_->outputs(address).size > 0 ? 2 : 0) +
             (transport_->inputs(address).size > 0 ? 1 : 0);
    }
    return wkc;
  }

  bool requestOperational(uint16_t slave) {
    std::lock_guard<std::mutex> guard(contextMutex_);
    if (!cyclicActive_ || slave == 0 || slave >= operationalWanted_.size()) return false;
    const uint32_t observed = observedAL_[slave].load();
    if (observed == kUnobservedAL || (observed & 0x0f) != EC_STATE_SAFE_OP) return false;
    if (operationalWanted_[slave] <= std::chrono::steady_clock::now())
      MELO_WARN_STREAM("[soem_interface_rsl::" << getName() << "] Slave " << slaves_[slave - 1]->getName() << " in "
                                               << EthercatBusBase::getStateString(uint16_t(observed))
                                               << ": acknowledging and requesting OP")
    operationalWanted_[slave] = std::chrono::steady_clock::now() + EthercatBusBase::kOperationalRequestHold;
    return true;
  }

  // One wanted slave at a time back to OP (requestOperational): read its AL status, then
  // acknowledge an error or request OP, settle, and read again, until it reports OP, falls
  // below SAFE-OP, or nobody renews the request.
  void serviceRecovery() {
    const auto now = std::chrono::steady_clock::now();
    if (recoveryRequest_) {
      const auto status = recoveryRequest_->status.load(std::memory_order_acquire);
      if (status == MailboxStatus::Pending) return;
      const uint16_t slave = recoveryRequest_->slave;
      const bool read = recoveryRequest_->kind == MailboxRequest::Kind::Register;
      const auto& data = recoveryRequest_->registers;
      const AlStatus observed{static_cast<uint16_t>(data[0] | (uint16_t(data[1]) << 8)),
                              static_cast<uint16_t>(data[4] | (uint16_t(data[5]) << 8))};
      recoveryRequest_.reset();
      if (!read || status != MailboxStatus::Success) {
        recoveryNextAt_ = now + EthercatBusBase::kOperationalSettle;
        return;
      }
      transport_->recordAlStatus(slave, observed);
      observe(slave, uint32_t(observed.state) | (uint32_t(observed.code) << 16));
      if ((observed.state & 0x0f) != EC_STATE_SAFE_OP || now >= operationalWanted_[slave]) {
        if (observed.state == EC_STATE_OPERATIONAL)
          MELO_WARN_STREAM("[soem_interface_rsl::" << getName() << "] Slave " << slaves_[slave - 1]->getName()
                                                   << " is back in OP")
        operationalWanted_[slave] = {};
        return;
      }
      const uint16_t control = (observed.state & EC_STATE_ERROR) ? uint16_t(EC_STATE_SAFE_OP | EC_STATE_ACK)
                                                                 : uint16_t(EC_STATE_OPERATIONAL);
      recoveryRequest_ = mailbox_.submit(MailboxRequest::Kind::RegisterWrite, slave, ECT_REG_ALCTL, 0, 2, control);
      return;
    }
    if (now < recoveryNextAt_) return;
    const size_t slots = operationalWanted_.size();
    for (size_t step = 1; step < slots; ++step) {
      const auto slave = static_cast<uint16_t>(1 + (recoveryCursor_ + step - 1) % (slots - 1));
      if (now >= operationalWanted_[slave]) continue;
      recoveryCursor_ = slave;
      recoveryRequest_ = mailbox_.submit(MailboxRequest::Kind::Register, slave, ECT_REG_ALSTAT, 0, 6);
      return;
    }
  }

  void recordEvidenceNext(int expectedWorkingCounter) {
    evidencePending_ = true;
    if (!diagnosticSweep_) startSweep();
    evidenceWkc_ = wkc_.load();
    evidenceExpectedWkc_ = expectedWorkingCounter;
  }

  // At the end of an evidence sweep: the slaves out of OP or silent, and those whose ESC
  // error counters moved since the previous record.
  void recordEvidence() {
    EthercatBusBase::LinkEvidence evidence;
    evidence.workingCounter = evidenceWkc_;
    evidence.expectedWorkingCounter = evidenceExpectedWkc_;
    for (size_t i = 0; i < slaves_.size(); ++i) {
      const auto address = static_cast<uint16_t>(slaves_[i]->getAddress());
      const uint32_t observed = observedAL_[address].load();
      EthercatBusBase::SlaveLinkEvidence slave;
      slave.address = address;
      slave.answered = observed != kUnobservedAL && (observed & 0x0f) != EC_STATE_NONE;
      slave.state = slave.answered ? uint16_t(observed) : uint16_t(EC_STATE_NONE);
      slave.code = slave.answered ? uint16_t(observed >> 16) : 0;
      slave.countersRead = sweepCountersRead_[i];
      if (slave.countersRead) {
        slave.counters = sweepCounters_[i];
        slave.countersMoved = slave.counters != recordedCounters_[i];
        recordedCounters_[i] = slave.counters;
      }
      if (slave.answered && slave.state == EC_STATE_OPERATIONAL && !slave.countersMoved) continue;
      slave.name = slaves_[i]->getName();
      evidence.slaves.push_back(std::move(slave));
    }
    evidence.generation = linkEvidenceGeneration_.load() + 1;
    linkEvidence_ = std::move(evidence);
    linkEvidenceGeneration_.store(linkEvidence_.generation);
  }

  uint64_t linkEvidenceGeneration() const { return linkEvidenceGeneration_.load(); }
  EthercatBusBase::LinkEvidence getLinkEvidence() const {
    std::lock_guard<std::mutex> guard(contextMutex_);
    return linkEvidence_;
  }

  // A slave that lost power forgets its station address, so the AL sweep can
  // never see it return; only a broadcast does. Every answering slave that is
  // not one of the configured slaves still answering at its station address is
  // unconfigured: rebooted, or absent when the bus started. Counted between
  // sweeps, against the last complete one.
  void serviceSlaveCount() {
    const auto now = std::chrono::high_resolution_clock::now();
    if (countRequest_) {
      const auto status = countRequest_->status.load(std::memory_order_acquire);
      if (status == MailboxStatus::Pending) return;
      if (status == MailboxStatus::Success) {
        // A silent observation counts only while the exchange is short: once the
        // working counter is full every configured slave answers, whatever a
        // lost sweep read recorded.
        const bool short_ = wkc_ < transport_->expectedWorkingCounter();
        int answering = 0;
        for (const auto& slave : slaves_)
          answering += short_ && observedAL_[slave->getAddress()].load() == EC_STATE_NONE ? 0 : 1;
        const int responding = static_cast<int>(countRequest_->value);
        respondingSlaves_.store(responding);
        unconfiguredResponders_.store(std::max(0, responding - answering));
      } else {
        // A link with no frame back is not a count.
        respondingSlaves_.store(-1);
        unconfiguredResponders_.store(-1);
      }
      countRequest_.reset();
      nextCountAt_ = now + EthercatBusBase::kSlaveCountPeriod;
    }
    if (now < nextCountAt_ || diagnosticSweep_ || diagnosticRequest_) return;
    countRequest_ = mailbox_.submit(MailboxRequest::Kind::Count, 0, ECT_REG_TYPE, 0, 2);
  }

  EthercatBusBase::SlaveALStatus getSlaveALStatus(uint16_t slave) const {
    const uint32_t value = slave < EC_MAXSLAVE ? observedAL_[slave].load() : kUnobservedAL;
    return {value != kUnobservedAL, uint16_t(value), uint16_t(value >> 16)};
  }
  int getWorkingCounter() const { return wkc_.load(); }
  std::optional<int> getUnconfiguredResponders() const {
    const int value = unconfiguredResponders_.load();
    return value < 0 ? std::nullopt : std::optional<int>(value);
  }
  std::optional<int> getRespondingSlaves() const {
    const int value = respondingSlaves_.load();
    return value < 0 ? std::nullopt : std::optional<int>(value);
  }
  int probeSlaveCount() {
    std::lock_guard<std::mutex> guard(contextMutex_);
    if (initlialized_ || !busIsAvailable() || !transport_->open()) return -1;
    const int count = transport_->countSlaves();
    transport_->close();
    return count;
  }
  bool cyclicActive() {
    std::lock_guard<std::mutex> guard(contextMutex_);
    return cyclicActive_;
  }

  bool doBusMonitoring(bool logErrorCounterForDiagnosis) {
    if (cyclicActive_) {
      if (!diagnosticSweep_) startSweep();
      diagnosticCounters_ = logErrorCounterForDiagnosis;
      return busIsOk();
    }
    if (!initlialized_) {
      return false;
    }
    const std::string& name_ = getName();
    bool allFine = true;
    busDiagnosisLog_.fullyUpdated = false;
    BusDiagState nextBusDiagState{BusDiagState::StateReading};
    MELO_DEBUG_STREAM("[DriveManager::DoBusMonitoring::" << name_ << "] Running Bus Monitoring/Diagnosis")

    if (busDiagState_ == BusDiagState::StateReading) {
      if (logErrorCounterForDiagnosis) {
        nextBusDiagState = BusDiagState::CounterReading;
      }
      // read all the states from all slaves.
      MELO_DEBUG_STREAM("[DriveManager::DoBusMonitoring::" << name_ << "] Running Bus Monitoring/Diagnosis State/AlstatusCode")

      int lowestSlaveState = getState(0);  // one datagram iff all slaves in the same state, otherwise one datagram per slave.

      std::lock_guard<std::mutex> guard(contextMutex_);
      if ((lowestSlaveState & 0x0f) < EC_STATE_OPERATIONAL) {  // if ECAT Error bus state is e.g. 0x14 = 0x10 (error) + 0x04 (safeOP)
        MELO_WARN_STREAM("[EthercatBus::BusMonitoring::" << name_ << "] No all slaves in EC_STATE_OPERATIONAL")
        for (const auto& slave : slaves_) {
          const auto address = static_cast<uint16_t>(slave->getAddress());
          const auto al = transport_->alStatus(address);
          MELO_WARN_STREAM("[EthercatBus::BusMonitoring::"
                           << name_ << "] Slave: " << slave->getName()
                           << " in state: " << EthercatBusBase::getStateString(al.state))

          if ((al.state & 0x0f) < EC_STATE_OPERATIONAL) {
            MELO_INFO_STREAM("[soem_interface_rsl::" << name_ << "] Slave: " << slave->getName() << " alStatusCode: 0x" << std::setfill('0')
                                                     << std::setw(8) << std::hex << al.code << " "
                                                     << ec_ALstatuscode2string(al.code));

            if (al.state == EC_STATE_NONE && !lostLogged_.count(address)) {
              lostLogged_.insert(address);
              MELO_ERROR_STREAM("[EthercatBus::BusMonitoring] Slave: "
                                << slave->getName() << " no valid state read - slave probably lost - check your cables ;-) !")
              // todo  Trying to recover the lost slave. !NOT IMPLEMENTED! example: in soem_rsl simple_test.c
              // slave (sdks) would require an optional virtual method, something like: slave->recover() in case they loose connection.
              // (could fix partially shacky cables in software..)
            }
          }
        }
        allFine = false;
      }
    }

    // only reached if errorCounterDiagnosis enabled.
    if (busDiagState_ == BusDiagState::CounterReading) {
      MELO_DEBUG_STREAM(
          "[DriveManager::DoBusMonitoring::" << name_ << "] Running Bus Monitoring/Diagnosis counter slave no: " << busDiagOfCurrentSlave_)
      nextBusDiagState = BusDiagState::StateReading;
      auto& selectedSlave = slaves_[busDiagOfCurrentSlave_];
      // Reading from registers: e.g. ECT_REG_RXERR, addr_0x0300 - 0x0307 (check Ethercat Specification ETG1000.4 for details)
      // one frame per slave.( BRD call would OR together the error counters, therefore for exact number one frame per slave required.)
      // we therefore continously update our saved values by mixing in a single datagram per call to this function and sweeping over the
      // slaves.
      uint8_t rawData[kEscCountersSpan];
      memset(rawData, 0xbe, kEscCountersSpan);
      std::lock_guard<std::mutex> guard(contextMutex_);
      if (transport_->readRegister(static_cast<uint16_t>(selectedSlave->getAddress()), kEscCountersBase,
                                   kEscCountersSpan, rawData, std::chrono::microseconds(EC_TIMEOUTRET3))) {
        size_t currentRegNo{0};
        for (const auto& reg : REG::ERROR_COUNTERS_LIST) {
          uint8_t value = rawData[reg.addr - kEscCountersBase];
          if (busDiagnosisLog_.errorCounters_[busDiagOfCurrentSlave_][currentRegNo].previousValue > value) {
            // we had an overflow, (or multiple..) lets assume it was one, we just have to diagnose fast enough..
            busDiagnosisLog_.errorCounters_[busDiagOfCurrentSlave_][currentRegNo].fullValue +=
                (255 - busDiagnosisLog_.errorCounters_[busDiagOfCurrentSlave_][currentRegNo].previousValue) + value;
          } else {
            busDiagnosisLog_.errorCounters_[busDiagOfCurrentSlave_][currentRegNo].fullValue += value;
          }
          currentRegNo++;
        }
      } else {
        MELO_WARN_STREAM(
            "[soem_interface_rsl::BusMonitoring::" << name_ << "] Could not read Error counters for slave: " << selectedSlave->getName())
      }
      busDiagOfCurrentSlave_++;
      if (busDiagOfCurrentSlave_ >= nSlaves_) {
        busDiagOfCurrentSlave_ = 0;
        busDiagnosisLog_.fullyUpdated = true;
      }
    }
    busDiagState_ = nextBusDiagState;
    return allFine;
  }

  bool getBusDiagnosisLog(BusDiagnosisLog& busDiagnosisLogOut) {
    std::lock_guard<std::mutex> guard(contextMutex_);
    if (busDiagnosisLog_.fullyUpdated) {
      busDiagnosisLogOut = busDiagnosisLog_;
      busDiagnosisLog_.fullyUpdated = false;
      return true;
    }
    return false;
  }

  void syncDistributedClock0(const uint16_t slave, const bool activate, const double cycleTime, const double cycleShift) {
    // todo verify!
    MELO_INFO_STREAM("Bus '" << getName() << "', slave " << slave << ":  " << (activate ? "Activating" : "Deactivating")
                             << " distributed clock synchronization...");

    transport_->syncDistributedClock0(slave, activate, static_cast<uint32_t>(cycleTime * 1e9),
                                      static_cast<int32_t>(1e9 * cycleShift));

    MELO_INFO_STREAM("Bus '" << getName() << "', slave " << slave << ":  " << (activate ? "Activated" : "Deactivated")
                             << " distributed clock synchronization.");
  }

  EthercatBusBase::PdoSizePair getHardwarePdoSizes(const uint16_t slave) {
    std::lock_guard<std::mutex> guard(contextMutex_);
    return std::make_pair(transport_->outputs(slave).size, transport_->inputs(slave).size);
  }

  EthercatBusBase::PdoSizeMap getHardwarePdoSizes() {
    EthercatBusBase::PdoSizeMap pdoMap;

    for (const auto& slave : slaves_) {
      pdoMap.insert(std::make_pair(slave->getName(), getHardwarePdoSizes(slave->getAddress())));
    }
    return pdoMap;
  }

  // A mailbox transfer to a slave the started bus does not hold (the bus not
  // started yet, or an address past the scan) fails like any other transfer;
  // it must not take the master down.
  bool slaveOnBus(const uint16_t slave, const char* what) const {
    const int count = initlialized_ ? transport_->slaveCount() : 0;
    if (slave >= 1 && static_cast<int>(slave) <= count) return true;
    MELO_ERROR_STREAM("[soem_interface_rsl::" << getName() << "] " << what << ": slave " << slave << " is not on the bus ("
                                              << count << " slave(s) configured).");
    return false;
  }

  void logSdoFailure(const uint16_t slave, const uint16_t index, const uint8_t subindex, const int wkc, const char* what) {
    MELO_ERROR_STREAM("Slave " << slave << ": Working counter too low (" << wkc << ") for " << what << " SDO (ID: 0x" << std::setfill('0')
                               << std::setw(4) << std::hex << index << ", SID 0x" << std::setfill('0') << std::setw(2) << std::hex
                               << static_cast<uint16_t>(subindex) << ").");
    checkForSdoErrors(slave, index);
    const auto al = transport_->alStatus(slave);
    if (slave == 0) {
      MELO_INFO_STREAM("[soem_interface_rsl::" << getName() << "] Worst AL status code of all slaves, alStatusCode: 0x" << std::setfill('0')
                                               << std::setw(8) << std::hex << al.code << " " << ec_ALstatuscode2string(al.code));
    } else {
      MELO_INFO_STREAM("[soem_interface_rsl::" << getName() << "] Slave: " << slaves_[slave - 1]->getName() << " alStatusCode: 0x"
                                               << std::setfill('0') << std::setw(8) << std::hex << al.code << " "
                                               << ec_ALstatuscode2string(al.code));
    }
  }

  bool sdoWrite(const uint16_t slave, const uint16_t index, const uint8_t subindex, const bool completeAccess, int size, void* buf) {
    int wkc = 0;
    {
      if (!slaveOnBus(slave, __func__)) return false;
      std::lock_guard<std::mutex> guard(contextMutex_);
      if (cyclicActive_) return false; // Runtime callers must use requestSdo().
      wkc = transport_->sdoWrite(slave, index, subindex, completeAccess, size, buf, std::chrono::microseconds(EC_TIMEOUTRXM));
    }
    if (wkc <= 0) {
      logSdoFailure(slave, index, subindex, wkc, "writing");
      return false;
    }
    return true;
  }

  bool sdoRead(const uint16_t slave, const uint16_t index, const uint8_t subindex, const bool completeAccess, int size, void* buf) {
    int requestedSize = size;
    int wkc = 0;
    {
      if (!slaveOnBus(slave, __func__)) return false;
      std::lock_guard<std::mutex> guard(contextMutex_);
      if (cyclicActive_) return false; // Runtime callers must use requestSdo().
      wkc = transport_->sdoRead(slave, index, subindex, completeAccess, size, buf, std::chrono::microseconds(EC_TIMEOUTRXM));
    }
    if (wkc <= 0) {
      logSdoFailure(slave, index, subindex, wkc, "reading");
      return false;
    }
    if (size != requestedSize) {
      MELO_ERROR_STREAM("Slave " << slave << ": Size mismatch (expected " << requestedSize << " bytes, read " << size
                                 << " bytes) for reading SDO (ID: 0x" << std::setfill('0') << std::setw(4) << std::hex << index
                                 << ", SID 0x" << std::setfill('0') << std::setw(2) << std::hex << static_cast<uint16_t>(subindex) << ").");
      return false;
    }
    return true;
  }

  int sdoReadSize(const uint16_t slave, const uint16_t index, const uint8_t subindex, const bool completeAccess, int size, void* buf) {
    int wkc = 0;
    {
      if (!slaveOnBus(slave, __func__)) return 0;
      std::lock_guard<std::mutex> guard(contextMutex_);
      if (cyclicActive_) return 0; // Runtime callers must use requestSdo().
      wkc = transport_->sdoRead(slave, index, subindex, completeAccess, size, buf, std::chrono::microseconds(EC_TIMEOUTRXM));
    }
    if (wkc <= 0) {
      logSdoFailure(slave, index, subindex, wkc, "reading");
      return 0;
    }
    return size;
  }

  void readTxPdo(const uint16_t slave, int size, void* buf) const {
    assert(static_cast<int>(slave) <= transport_->slaveCount());
    std::lock_guard<std::mutex> guard(contextMutex_);
    const auto in = transport_->inputs(slave);
    assert(size == (int)in.size);
    memcpy(buf, in.data, size);
  }

  bool inputsAllZero(const uint16_t slave) const {
    std::lock_guard<std::mutex> guard(contextMutex_);
    const auto in = transport_->inputs(slave);
    return std::all_of(in.data, in.data + in.size, [](uint8_t byte) { return byte == 0; });
  }

  void writeRxPdo(const uint16_t slave, int size, const void* buf) {
    assert(static_cast<int>(slave) <= transport_->slaveCount());
    std::lock_guard<std::mutex> guard(contextMutex_);
    const auto out = transport_->outputs(slave);
    assert((int)out.size == size);
    memcpy(out.data, buf, size);
  }

 private:
  uint16_t getState(const uint16_t slave) {
    std::lock_guard<std::mutex> guard(contextMutex_);
    int lowest_state = EC_STATE_OPERATIONAL;
    if (cyclicActive_) {
      for (int i = 1; i <= transport_->slaveCount(); ++i) {
        const auto state = transport_->alStatus(static_cast<uint16_t>(i)).state;
        lowest_state = std::min(lowest_state & 0x0f, int(state & 0x0f)) |
                       ((lowest_state | state) & EC_STATE_ERROR);
      }
    } else {
      lowest_state = transport_->readAlStatus();
    }

    // readAlStatus refreshes every slave, in the worst case with one datagram per slave, and or's all the ALStatusCodes.
    // therefore we update here the bus AL StatusCode which is the OR of all slave's ALStatusCode!
    busDiagnosisLog_.ecatApplicationLayerStatus = transport_->alStatus(0).code;
    if (slave == 0) {
      return static_cast<uint16_t>(lowest_state);
    }
    return transport_->alStatus(slave).state;
  }

  void setStateLocked(const uint16_t state, const uint16_t slave = 0) {
    if (!initlialized_) {
      MELO_WARN_STREAM("[soem_interface_rsl::" << getName() << "] Bus " << getName() << " was not successfully initialized, skipping operation");
      return;
    }
    if (slave == 0) {
      cyclicActive_ = state == EC_STATE_OPERATIONAL;
      if (cyclicActive_) mailbox_.enable(transport_->slaveCount());
      else mailbox_.disable();
      diagnosticRequest_.reset();
      for (auto& status : observedAL_) status.store(kUnobservedAL);
      exchangedSinceAl_.fill(false);
      previousWkc_.reset();
      cyclesWithoutFrame_ = 0;
      std::fill(suspects_.begin(), suspects_.end(), false);
      std::fill(answersWithoutData_.begin(), answersWithoutData_.end(), false);
      std::fill(missedOnce_.begin(), missedOnce_.end(), false);
      askedWithoutData_ = sweptAgain_ = false;
      roundCursor_ = suspectCursor_ = 0;
      diagnosticSweep_ = sweepDue_ = false;
      sweepEvidence_ = evidencePending_ = false;
      countRequest_.reset();
      recoveryRequest_.reset();
      std::fill(operationalWanted_.begin(), operationalWanted_.end(), std::chrono::steady_clock::time_point{});
      unconfiguredResponders_.store(-1);
      respondingSlaves_.store(-1);
      nextCountAt_ = std::chrono::high_resolution_clock::now() + EthercatBusBase::kSlaveCountPeriod;
    }
    if (state == EC_STATE_OPERATIONAL) {
      transport_->sendProcessData();
      wkc_ = transport_->receiveProcessData(std::chrono::microseconds(EC_TIMEOUTRET));
    }
    transport_->requestAlState(slave, state);
    if (slave == 0) {
      MELO_DEBUG_STREAM("[soem_interface_rsl::" << getName() << "] All slaves on State " << EthercatBusBase::getStateString(state)
                                                << " has been set.");
    } else {
      MELO_DEBUG_STREAM("[soem_interface_rsl::" << getName() << "] Slave " << slaves_[slave - 1]->getName() << " State "
                                                << EthercatBusBase::getStateString(state) << " has been set.");
    }
  }

  bool setStateSkippingSilentLocked(const uint16_t state) {
    const std::string& name_ = getName();
    if (!initlialized_) {
      MELO_WARN_STREAM("[soem_interface_rsl::" << name_ << "] Bus " << name_ << " was not successfully initialized, skipping operation");
      return false;
    }
    setStateLocked(state);
    const auto probe = std::chrono::duration_cast<std::chrono::microseconds>(EthercatBusBase::kAlStateProbe);
    std::vector<uint16_t> pending;
    std::vector<std::string> silent;
    for (uint16_t address = 1; address <= static_cast<uint16_t>(slaves_.size()); ++address) {
      const uint16_t observed = transport_->awaitAlState(address, state, probe);
      if (observed == state) continue;
      if (observed == EC_STATE_NONE) silent.push_back(slaves_[address - 1]->getName());
      else pending.push_back(address);
    }
    const auto deadline = std::chrono::steady_clock::now() + EthercatBusBase::kAlStateSettle;
    bool reached = true;
    for (const uint16_t address : pending) {
      const auto remaining = std::chrono::duration_cast<std::chrono::microseconds>(
          std::max(std::chrono::steady_clock::duration::zero(), deadline - std::chrono::steady_clock::now()));
      const uint16_t observed = transport_->awaitAlState(address, state, remaining);
      if (observed == state) continue;
      if (observed == EC_STATE_NONE) {
        silent.push_back(slaves_[address - 1]->getName());
        continue;
      }
      reached = false;
      MELO_WARN_STREAM("[soem_interface_rsl::" << name_ << "] Slave " << slaves_[address - 1]->getName() << ": target state "
                                               << EthercatBusBase::getStateString(state) << " not reached within "
                                               << EthercatBusBase::kAlStateSettle.count() << " ms; current state 0x" << std::hex
                                               << observed << std::dec);
    }
    for (const auto& slave : silent) {
      MELO_WARN_STREAM("[soem_interface_rsl::" << name_ << "] Slave " << slave << " answers nothing (off the bus); its "
                                               << EthercatBusBase::getStateString(state) << " transition is not waited for");
    }
    return reached;
  }

  bool waitForStateLocked(const uint16_t state, const uint16_t slave = 0, const unsigned int maxRetries = 20) {
    const std::string& name_ = getName();
    if (!initlialized_) {
      MELO_WARN_STREAM("[soem_interface_rsl::" << name_ << "] Bus " << name_ << " was not successfully initialized, skipping operation");
      return false;
    }
    uint16_t returnedState = 0;
    uint16_t currentState = transport_->awaitAlState(slave, state, std::chrono::microseconds(20000));
    if (currentState == state) {
      MELO_INFO_STREAM("[soem_interface_rsl::" << name_ << "] Slave: " << slave << ": State " << EthercatBusBase::getStateString(state)
                                               << " has been reached directly")
      return true;
    }
    for (unsigned int retry = 0; retry <= maxRetries; retry++) {
      int timeout = EC_TIMEOUTSTATE;
      switch (static_cast<ec_state>(state)) {
        case EC_STATE_NONE:
        case EC_STATE_INIT:
        case EC_STATE_PRE_OP:
        case EC_STATE_BOOT:
          break;
        case EC_STATE_SAFE_OP:
          timeout = EC_TIMEOUTSTATE * 4;
          break;
        case EC_STATE_OPERATIONAL:
          transport_->sendProcessData();
          wkc_ = transport_->receiveProcessData(std::chrono::microseconds(EC_TIMEOUTRET));
          timeout = 20000;
          break;
        case EC_STATE_ACK:
          break;
      }
      returnedState = transport_->awaitAlState(slave, state, std::chrono::microseconds(timeout));
      if (returnedState == state) {
        MELO_INFO_STREAM("[soem_interface_rsl::" << name_ << "] Slave: " << slave << ": State " << EthercatBusBase::getStateString(state)
                                                 << " has been reached after " << retry << " retries");
        return true;
      }
    }
    MELO_WARN_STREAM("[soem_interface_rsl::" << name_ << "] Slave " << slave << ": Targetstate " << EthercatBusBase::getStateString(state)
                                             << " has not been reached. Current State: " << returnedState);

    const auto al = transport_->alStatus(slave);
    if (slave == 0) {
      MELO_INFO_STREAM("[soem_interface_rsl::" << name_ << "] Worst AL status code of all slaves, alStatusCode: 0x" << std::setfill('0')
                                               << std::setw(8) << std::hex << al.code << " " << ec_ALstatuscode2string(al.code));
    } else {
      MELO_INFO_STREAM("[soem_interface_rsl::" << name_ << "] Slave: " << slaves_[slave - 1]->getName() << " alStatusCode: 0x"
                                               << std::setfill('0') << std::setw(8) << std::hex << al.code << " "
                                               << ec_ALstatuscode2string(al.code));
    }
    return false;
  }

  std::string getErrorString(const TransportError& error) {
    std::stringstream stream;
    stream << "Time: " << error.timeSec;

    switch (error.type) {
      case TransportError::Type::SdoAbort:
        stream << " SDO slave: " << error.slave << " index: 0x" << std::setfill('0') << std::setw(4) << std::hex << error.index << "."
               << std::setfill('0') << std::setw(2) << std::hex << static_cast<uint16_t>(error.subindex) << " error: 0x" << std::setfill('0')
               << std::setw(8) << std::hex << error.code << " " << ec_sdoerror2string(error.code);
        break;
      case TransportError::Type::Emergency:
        stream << " EMERGENCY slave: " << error.slave << " error: 0x" << std::setfill('0') << std::setw(4) << std::hex << error.code;
        break;
      case TransportError::Type::Packet:
        stream << " PACKET slave: " << error.slave << " index: 0x" << std::setfill('0') << std::setw(4) << std::hex << error.index << "."
               << std::setfill('0') << std::setw(2) << std::hex << static_cast<uint16_t>(error.subindex) << " error: 0x" << std::setfill('0')
               << std::setw(8) << std::hex << error.code;
        break;
      case TransportError::Type::SdoInfo:
        stream << " SDO slave: " << error.slave << " index: 0x" << std::setfill('0') << std::setw(4) << std::hex << error.index << "."
               << std::setfill('0') << std::setw(2) << std::hex << static_cast<uint16_t>(error.subindex) << " error: 0x" << std::setfill('0')
               << std::setw(8) << std::hex << error.code << " " << ec_sdoerror2string(error.code);
        break;
      case TransportError::Type::SoE:
        stream << " SoE slave: " << error.slave << " index: 0x" << std::setfill('0') << std::setw(4) << std::hex << error.index
               << " error: 0x" << std::setfill('0') << std::setw(8) << std::hex << error.code << " "
               << ec_soeerror2string(static_cast<uint16_t>(error.code));
        break;
      case TransportError::Type::Mailbox:
        stream << " MBX slave: " << error.slave << " error: 0x" << std::setfill('0') << std::setw(8) << std::hex << error.code << " "
               << ec_mbxerror2string(static_cast<uint16_t>(error.code));
        break;
      default:
        stream << " MBX slave: " << error.slave << " error: 0x" << std::setfill('0') << std::setw(8) << std::hex << error.code;
        break;
    }
    return stream.str();
  }

  /*!
   * Check if an error for the SDO index of the slave exists.
   * @param slave   Address of the slave.
   * @param index   Index of the SDO.
   * @return True if an error for the index exists.
   */
  bool checkForSdoErrors(const uint16_t slave, const uint16_t index) {
    TransportError error;
    while (transport_->popError(error)) {
      std::string errorStr = getErrorString(error);
      MELO_ERROR_STREAM(errorStr);
      if (error.slave == slave && error.index == index) {
        soem_interface_rsl::common::MessageLog::insertMessage(message_logger::log::levels::Level::Error, errorStr);
        return true;
      }
    }
    return false;
  }

  std::unique_ptr<BusTransport> transport_;
  AsyncMailbox mailbox_;
  std::optional<EthercatBusBase::StartupSlaveCountMismatch> startupSlaveCountMismatch_;

  //! Whether the bus has been initialized successfully
  bool initlialized_{false};

  //! List of slaves.
  std::vector<EthercatSlaveBasePtr> slaves_;
  mutable std::mutex sourceTimeMutex_;
  std::vector<std::optional<std::chrono::steady_clock::time_point>> processDataSourceTimes_;

  //! Bool indicating whether PDO data has been sent and not read yet.
  bool sentProcessData_{false};

  //! Working counter of the most recent PDO.
  std::atomic<int> wkc_;

  //! Time of the last successful PDO reading.
  std::chrono::time_point<std::chrono::high_resolution_clock> updateReadStamp_;
  //! Time of the last successful PDO writing.
  std::chrono::time_point<std::chrono::high_resolution_clock> updateWriteStamp_;

  //! Time to sleep between the retries.
  const double ecatConfigRetrySleep_{1.0};

  //! Count working counter too low in a row.
  unsigned int workingCounterTooLowCounter_{0};
  //! Maximal number of working counter to low.
  const unsigned int maxWorkingCounterTooLow_{100};
  //! Reports the bus going not ok and coming back once each; while it stays not ok, a reminder
  //! at most every 30 s, so a bus that is down for good does not fill the log.
  WorkingCounterReport workingCounterReport_{maxWorkingCounterTooLow_, std::chrono::seconds(30)};

  //! Bus Diagnosis Counters, and dl status log
  BusDiagnosisLog busDiagnosisLog_{};
  enum class BusDiagState { StateReading = 0, CounterReading = 1 };
  BusDiagState busDiagState_{BusDiagState::StateReading};
  size_t nSlaves_{0};                // number of slaves on the bus - set after startup.
  size_t busDiagOfCurrentSlave_{0};  // running variable to send only one frame per slave.
  std::set<uint16_t> lostLogged_;    // slaves already reported lost by the non-cyclic monitoring.

  mutable std::mutex contextMutex_;

  bool cyclicActive_{false}; // protected by contextMutex_
  bool diagnosticSweep_{false}, diagnosticCounters_{false};
  static constexpr uint32_t kUnobservedAL = 0xffffffff;
  std::array<std::atomic<uint32_t>, EC_MAXSLAVE> observedAL_{};
  // Per slave address: took part in a full exchange since its last AL answer.
  std::array<bool, EC_MAXSLAVE> exchangedSinceAl_{};
  std::optional<int> previousWkc_;
  int cyclesWithoutFrame_{0}; // in a row
  bool sweepDue_{false}; // the last sweep ended with slaves due
  static constexpr size_t kMaxSweepRounds = 4;
  size_t alReads_{0}, alReadsLeft_{0};
  // Per slave index: to be read since the counter's last change; seen silent since OP.
  std::vector<bool> alDue_, suspects_;
  std::vector<bool> withoutData_; // left no data in the last short frame
  // Found in SAFE-OP or OP by an AL read sent after it had left no data, and has left none since.
  std::vector<bool> answersWithoutData_, missedOnce_; // missedOnce_: its last AL read was silent
  bool sweptAgain_{false}; // every slave was read once more for a counter still unexplained
  bool askedWithoutData_{false}; // the AL read in flight is such a read
  bool readBeforeChange_{false}; // the AL read in flight
  uint32_t turn_{1};             // xorshift state, never 0
  size_t diagnosticSlave_{0}, counterSlave_{0}, roundCursor_{0}, suspectCursor_{0};
  MailboxRequest::Ptr diagnosticRequest_;
  std::chrono::time_point<std::chrono::high_resolution_clock> lastSweepEnd_{};
  MailboxRequest::Ptr countRequest_;
  // The ESC error counters span 0x0300 to 0x0313 with two reserved bytes at 0x030E: the
  // lost-link counters sit at their own addresses, not packed after the PDI counter.
  static constexpr uint16_t kEscCountersBase = 0x0300;
  static constexpr uint8_t kEscCountersSpan = 0x0314 - kEscCountersBase;
  bool evidencePending_{false}, sweepEvidence_{false};
  int evidenceWkc_{0}, evidenceExpectedWkc_{0};
  std::vector<std::array<uint8_t, 20>> sweepCounters_, recordedCounters_; // per slave index
  std::vector<bool> sweepCountersRead_;
  EthercatBusBase::LinkEvidence linkEvidence_; // protected by contextMutex_
  std::atomic<uint64_t> linkEvidenceGeneration_{0};
  // Per slave address, until when requestOperational wants it back in OP.
  std::vector<std::chrono::steady_clock::time_point> operationalWanted_;
  MailboxRequest::Ptr recoveryRequest_;
  std::chrono::steady_clock::time_point recoveryNextAt_{};
  size_t recoveryCursor_{0};
  std::chrono::time_point<std::chrono::high_resolution_clock> nextCountAt_{};
  std::atomic<int> unconfiguredResponders_{-1};  // -1: no count since the bus entered OP
  std::atomic<int> respondingSlaves_{-1};

};

EthercatBusBaseTemplateAdapter::EthercatBusBaseTemplateAdapter(std::unique_ptr<BusTransport> transport)
    : pImpl_(std::make_unique<EthercatSlaveBaseImpl>(std::move(transport))) {}

// has to be defined in cpp! otherwise EthercatBusBaseTemplateAdapter is incomplete type.
EthercatBusBaseTemplateAdapter::~EthercatBusBaseTemplateAdapter() = default;

bool EthercatBusBaseTemplateAdapter::sdoWriteForward(const uint16_t slave, const uint16_t index, const uint8_t subindex,
                                                     const bool completeAccess, int size, void* buf) {
  return pImpl_->sdoWrite(slave, index, subindex, completeAccess, size, buf);
}

bool EthercatBusBaseTemplateAdapter::sdoReadForward(const uint16_t slave, const uint16_t index, const uint8_t subindex,
                                                    const bool completeAccess, int size, void* buf) {
  return pImpl_->sdoRead(slave, index, subindex, completeAccess, size, buf);
}

int EthercatBusBaseTemplateAdapter::sdoReadSizeForward(const uint16_t slave, const uint16_t index, const uint8_t subindex,
                                                       const bool completeAccess, int size, void* buf) {
  return pImpl_->sdoReadSize(slave, index, subindex, completeAccess, size, buf);
}

void EthercatBusBaseTemplateAdapter::readTxPdoForward(const uint16_t slave, int size, void* buf) const {
  pImpl_->readTxPdo(slave, size, buf);
}

void EthercatBusBaseTemplateAdapter::writeRxPdoForward(const uint16_t slave, int size, const void* buf) {
  pImpl_->writeRxPdo(slave, size, buf);
}

//***************************

EthercatBusBase::EthercatBusBase(const std::string& name) : EthercatBusBaseTemplateAdapter(makeSoemTransport(name)) {}

EthercatBusBase::EthercatBusBase(std::unique_ptr<BusTransport> transport) : EthercatBusBaseTemplateAdapter(std::move(transport)) {}

EthercatBusBase::~EthercatBusBase() = default;

bool EthercatBusBase::inputsAllZero(uint16_t slave) const { return pImpl_->inputsAllZero(slave); }

bool EthercatBusBase::busIsAvailable(const std::string& name) {
  return soemInterfaceExists(name);
}

void EthercatBusBase::printAvailableBusses() {
  printSoemInterfaces();
}

const std::string& EthercatBusBase::getName() const {
  return pImpl_->getName();
}

std::optional<std::chrono::steady_clock::time_point>
EthercatBusBase::getProcessDataSourceTime(uint16_t slave) const {
  return pImpl_->getProcessDataSourceTime(slave);
}

bool EthercatBusBase::busIsAvailable() const {
  return pImpl_->busIsAvailable();
}

int EthercatBusBase::getNumberOfSlaves() const {
  return pImpl_->getNumberOfSlaves();
}

bool EthercatBusBase::addSlave(const EthercatSlaveBasePtr& slave) {
  return pImpl_->addSlave(slave);
}

bool EthercatBusBase::startup(const bool sizeCheck, int maxDiscoverRetries) {
  std::atomic<bool> tmpAtomicForStart{false};
  return pImpl_->startup(tmpAtomicForStart, sizeCheck, maxDiscoverRetries);
}

bool EthercatBusBase::startup(std::atomic<bool>& abortFlag, const bool sizeCheck, int maxDiscoverRetries) {
  return pImpl_->startup(abortFlag, sizeCheck, maxDiscoverRetries);
}

std::optional<EthercatBusBase::StartupSlaveCountMismatch> EthercatBusBase::getStartupSlaveCountMismatch() const {
  return pImpl_->getStartupSlaveCountMismatch();
}

void EthercatBusBase::updateRead() {
  pImpl_->updateRead();
}

void EthercatBusBase::updateWrite() {
  pImpl_->updateWrite();
}

void EthercatBusBase::shutdown() {
  pImpl_->shutdown();
  pImpl_.reset(nullptr);
}

void EthercatBusBase::setState(const uint16_t state, const uint16_t slave) {
  pImpl_->setState(state, slave);
}

void EthercatBusBase::setState(soem_interface_rsl::ETHERCAT_SM_STATE state, const uint16_t slave) {
  pImpl_->setState(static_cast<uint16_t>(state), slave);
}

bool EthercatBusBase::waitForState(const uint16_t state, const uint16_t slave, const unsigned int maxRetries) {
  return pImpl_->waitForState(state, slave, maxRetries);
}
bool EthercatBusBase::waitForState(soem_interface_rsl::ETHERCAT_SM_STATE state, const uint16_t slave, const unsigned int maxRetries) {
  return pImpl_->waitForState(static_cast<uint16_t>(state), slave, maxRetries);
}

bool EthercatBusBase::setStateSkippingSilent(soem_interface_rsl::ETHERCAT_SM_STATE state) {
  return pImpl_->setStateSkippingSilent(static_cast<uint16_t>(state));
}

bool EthercatBusBase::busIsOk() const {
  return pImpl_->busIsOk();
}

std::string EthercatBusBase::getStateString(uint16_t state) {
  std::string stateStr{};
  switch (state & 0x0f) {
    case EC_STATE_INIT:
      stateStr += "EC_STATE_INIT";
      break;
    case EC_STATE_PRE_OP:
      stateStr += "EC_STATE_PRE_OP";
      break;
    case EC_STATE_SAFE_OP:
      stateStr += "EC_STATE_SAFE_OP";
      break;
    case EC_STATE_OPERATIONAL:
      stateStr += "EC_STATE_OPERATIONAL";
      break;
    case EC_STATE_BOOT:
      stateStr += "EC_STATE_BOOT";
      break;
    default:
      break;
  }
  if ((state & 0xf0) == EC_STATE_ERROR) {
    stateStr += " + EC_STATE_ERROR";
  }
  if ((state & 0xf0) == (EC_STATE_ERROR + EC_STATE_ACK)) {
    stateStr += " + EC_STATE_ERROR + EC_STATE_ACK";
  }
  return stateStr;
}

void EthercatBusBase::syncDistributedClock0(const uint16_t slave, const bool activate, const double cycleTime, const double cycleShift) {
  pImpl_->syncDistributedClock0(slave, activate, cycleTime, cycleShift);
}

EthercatBusBase::PdoSizeMap EthercatBusBase::getHardwarePdoSizes() {
  return pImpl_->getHardwarePdoSizes();
}

EthercatBusBase::PdoSizePair EthercatBusBase::getHardwarePdoSizes(const uint16_t slave) {
  return pImpl_->getHardwarePdoSizes(slave);
}

soem_interface_rsl::ETHERCAT_SM_STATE EthercatBusBase::getEthercatState(const uint16_t slave) {
  return pImpl_->getEthercatState(slave);
}

bool EthercatBusBase::doBusMonitoring(bool logErrorCounterForDiagnosis) {
  return pImpl_->doBusMonitoring(logErrorCounterForDiagnosis);
}

bool EthercatBusBase::getBusDiagnosisLog(BusDiagnosisLog& busDiagnosisLogOut) {
  return pImpl_->getBusDiagnosisLog(busDiagnosisLogOut);
}

bool EthercatBusBase::sendSdoReadVisibleString(const uint16_t slave, const uint16_t index, const uint8_t subindex, std::string& value) {
  assert(static_cast<int>(slave) <= getNumberOfSlaves());
  char buffer[128];
  int length = sizeof(buffer) - 1;

  int readLength = sdoReadSizeForward(slave, index, subindex, false, length, &buffer);
  if (readLength == 0) {
    return false;
  }

  value.clear();
  for (int i = 0; i < readLength; ++i) {
    if (buffer[i] != 0x0) {
      value += buffer[i];
    } else {
      break;
    }
  }
  return true;
}

const std::chrono::time_point<std::chrono::high_resolution_clock>& EthercatBusBase::getUpdateReadStamp() const {
  return pImpl_->getUpdateReadStamp();
}

const std::chrono::time_point<std::chrono::high_resolution_clock>& EthercatBusBase::getUpdateWriteStamp() const {
  return pImpl_->getUpateWriteStamp();
}

template <>
bool EthercatBusBase::sendSdoRead<std::string>(const uint16_t slave, const uint16_t index, const uint8_t subindex,
                                               const bool completeAccess, std::string& value) {
  assert(static_cast<int>(slave) <= getNumberOfSlaves());
  // Expected length of the string. String needs to be preallocated
  int size = value.length();
  // Create buffer with the length of the string
  char buffer[size];
  bool success = sdoReadForward(slave, index, subindex, completeAccess, size, &buffer);
  value = std::string(buffer, size);
  return success;
}

template <>
bool EthercatBusBase::sendSdoWrite<std::string>(const uint16_t slave, const uint16_t index, const uint8_t subindex,
                                                const bool completeAccess, const std::string value) {
  assert(static_cast<int>(slave) <= getNumberOfSlaves());
  const int size = value.length();
  std::string valueCopy{value};
  char* dataPtr = valueCopy.data();
  return sdoWriteForward(slave, index, subindex, completeAccess, size, dataPtr);
}

MailboxRequest::Ptr EthercatBusBase::requestSdo(uint16_t slave, uint16_t index, uint8_t subindex,
                                              uint8_t size, bool write, uint32_t value) {
  return pImpl_->requestSdo(slave, index, subindex, size, write, value);
}

EthercatBusBase::SlaveALStatus EthercatBusBase::getSlaveALStatus(uint16_t slave) const {
  return pImpl_->getSlaveALStatus(slave);
}
int EthercatBusBase::getWorkingCounter() const { return pImpl_->getWorkingCounter(); }
std::optional<int> EthercatBusBase::getUnconfiguredResponders() const {
  return pImpl_->getUnconfiguredResponders();
}
std::optional<int> EthercatBusBase::getRespondingSlaves() const { return pImpl_->getRespondingSlaves(); }
int EthercatBusBase::probeSlaveCount() { return pImpl_->probeSlaveCount(); }
bool EthercatBusBase::cyclicActive() const { return pImpl_->cyclicActive(); }
bool EthercatBusBase::requestOperational(uint16_t slave) { return pImpl_->requestOperational(slave); }
uint64_t EthercatBusBase::linkEvidenceGeneration() const { return pImpl_->linkEvidenceGeneration(); }
EthercatBusBase::LinkEvidence EthercatBusBase::getLinkEvidence() const { return pImpl_->getLinkEvidence(); }

std::vector<std::string> EthercatBusBase::describeLinkEvidence(const std::string& bus, const LinkEvidence& evidence) {
  std::vector<std::string> lines;
  std::ostringstream head;
  head << "[soem_interface_rsl::" << bus << "] working counter " << evidence.workingCounter << " < "
       << evidence.expectedWorkingCounter << ": ";
  if (evidence.slaves.empty()) {
    lines.push_back(head.str() + "every slave in OP and no ESC error counter moved (a frame lost or late on the master's side)");
    return lines;
  }
  for (const auto& slave : evidence.slaves) {
    std::ostringstream line;
    line << head.str() << slave.name << " (slave " << slave.address << "): ";
    if (!slave.answered) {
      line << "no answer (off the bus)";
    } else {
      char code[8];
      std::snprintf(code, sizeof(code), "0x%04x", slave.code);
      line << "AL " << getStateString(slave.state) << ", code " << code << " " << ec_ALstatuscode2string(slave.code);
    }
    if (!slave.countersRead) {
      line << "; ESC counters unread";
    } else {
      const auto& c = slave.counters;
      std::ostringstream counts;
      const auto add = [&counts](const std::string& label, uint8_t value) {
        if (value != 0) counts << " " << label << "=" << int(value);
      };
      for (int port = 0; port < 4; ++port) {
        add("rx_frame_p" + std::to_string(port), c[2 * port]);
        add("rx_phy_p" + std::to_string(port), c[2 * port + 1]);
        add("fwd_p" + std::to_string(port), c[0x08 + port]);
        add("lost_link_p" + std::to_string(port), c[0x10 + port]);
      }
      add("ecat_pu", c[0x0C]);
      add("pdi", c[0x0D]);
      line << "; ESC counters" << (counts.str().empty() ? " all zero" : counts.str())
           << (slave.countersMoved ? " (moved)" : " (unchanged)");
    }
    lines.push_back(line.str());
  }
  return lines;
}

}  // namespace soem_interface_rsl
