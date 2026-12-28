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
#pragma once

#include <cassert>
// std
#include <array>
#include <atomic>
#include <chrono>
#include <optional>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

// soem_rsl

#include <message_logger/message_logger.hpp>
// soem_interface_rsl

#include <soem_interface_rsl/common/soem_rsl_export.h>
#include <soem_interface_rsl/AsyncMailbox.hpp>
#include <soem_interface_rsl/BusTransport.hpp>
#include <soem_interface_rsl/common/EthercatTypes.hpp>
#include <soem_interface_rsl/common/ExtendedRegisters.hpp>
#include <soem_interface_rsl/common/Macros.hpp>
#include <soem_interface_rsl/common/ObjectDictionaryUtilities.hpp>
#include <soem_interface_rsl/common/ThreadSleep.hpp>

namespace soem_interface_rsl {

// forward declaration for EthercatSlaveBase
class EthercatSlaveBase;
using EthercatSlaveBasePtr = std::shared_ptr<EthercatSlaveBase>;

// Template Adatper for pImpl Design with Templates. https://en.cppreference.com/w/cpp/language/pimpl
class SOEM_RSL_EXPORT EthercatBusBaseTemplateAdapter {
 private:
  struct EthercatSlaveBaseImpl;

 protected:
  std::unique_ptr<EthercatSlaveBaseImpl> pImpl_;
  bool sdoWriteForward(const uint16_t slave, const uint16_t index, const uint8_t subindex, const bool completeAccess, int size, void* buf);
  bool sdoReadForward(const uint16_t slave, const uint16_t index, const uint8_t subindex, const bool completeAccess, int size, void* buf);
  int sdoReadSizeForward(const uint16_t slave, const uint16_t index, const uint8_t subindex, const bool completeAccess, int size,
                         void* buf);
  void readTxPdoForward(const uint16_t slave, int size, void* buf) const;
  void writeRxPdoForward(const uint16_t slave, int size, const void* buf);

 public:
  explicit EthercatBusBaseTemplateAdapter(std::unique_ptr<BusTransport> transport);
  ~EthercatBusBaseTemplateAdapter();
};

/**
 * @brief      Class for managing an ethercat bus containing one or multpile
 *             slaves
 */
class SOEM_RSL_EXPORT EthercatBusBase : private EthercatBusBaseTemplateAdapter {
 public:
  using PdoSizePair = std::pair<uint16_t, uint16_t>;
  using PdoSizeMap = std::unordered_map<std::string, PdoSizePair>;

  EthercatBusBase() = delete;
  /*!
   * Constructor for a SOEM bus on a NIC.
   * @param name Name of the bus, e.g. "eth0".
   */
  explicit EthercatBusBase(const std::string& name);

  /*!
   * Constructor over an explicit transport (SOEM or a fake CoE segment). The
   * bus core above the transport is the same either way.
   */
  explicit EthercatBusBase(std::unique_ptr<BusTransport> transport);

  /*!
   * Destructor.
   */
  virtual ~EthercatBusBase();

  /*!
   * Get the name of the bus.
   * @return Name of the bus.
   */
  const std::string& getName() const;

  // Physical input production time accepted with this slave's latest Reading.
  // Nullopt means process-data receipt itself is authoritative.
  std::optional<std::chrono::steady_clock::time_point>
  getProcessDataSourceTime(uint16_t slave) const;

  /*!
   * Check if a NIC is available to SOEM.
   * @param name Name of the bus.
   * @return True if available.
   */
  static bool busIsAvailable(const std::string& name);

  /*!
   * Print all NICs available to SOEM.
   */
  static void printAvailableBusses();

  /*!
   * Check if this bus is available.
   * @return True if available.
   */
  bool busIsAvailable() const;

  /*!
   * Get the number of slaves which were detected on this bus.
   * @return Number of slaves.
   */
  int getNumberOfSlaves() const;

  /*!
   * Add an EtherCAT slave.
   * @slave EtherCAT slave.
   * @return True if successful.
   */
  bool addSlave(const EthercatSlaveBasePtr& slave);

  /*!
   * Startup the bus communication.
   * @param abortFlag  during startup it is waited till all the slaves are ready this can take some time, the abortFlag can be set to abort
   * this operation.
   * @param sizeCheck	perform a check of the Rx and Tx Pdo sizes defined in the PdoInfo oject of the slaves
   * @param maxDiscoverRetries	number of retries till the configured number of slaves are found on the bus.
   * @return True if successful.
   */
  bool startup(bool sizeCheck, int maxDiscoverRetries = 10);

  bool startup(std::atomic<bool>& abortFlag, bool sizeCheck, int maxDiscoverRetries = 10);

  struct StartupSlaveCountMismatch {
    enum class Phase { Discovery, Enumeration };
    Phase phase;
    int expected;
    int observed;
  };

  // Read after startup returns and before shutdown. Preserved when failed
  // startup closes the transport; reset by the next startup attempt.
  std::optional<StartupSlaveCountMismatch> getStartupSlaveCountMismatch() const;

  /*!
   * Update step 1: Read all PDOs.
   */
  void updateRead();

  // The last AL-state sweep's answer for a slave. `observed` with `state`
  // EC_STATE_NONE means the slave answered nothing: it is off the bus.
  struct SlaveALStatus { bool observed; uint16_t state, code; };
  SlaveALStatus getSlaveALStatus(uint16_t slave) const;
  int getWorkingCounter() const;
  // Slaves answering a broadcast beyond the configured slaves still answering
  // at their station address: drives that rebooted or were absent at startup.
  // Counted every kSlaveCountPeriod while cyclic; nullopt before the first count.
  std::optional<int> getUnconfiguredResponders() const;
  // Slaves that answered the last broadcast count; nullopt as above.
  std::optional<int> getRespondingSlaves() const;
  // A drive's logic supply settles within seconds; counting twice a second
  // keeps the bus load at one tiny datagram per 500 ms while a return is
  // still seen well within the master's settle time.
  static constexpr std::chrono::milliseconds kSlaveCountPeriod{500};
  // While the working counter stays low at one value, the AL sweep repeats at
  // this spacing, matching the master's 250 ms bus monitor; a changed value
  // has every slave read again at once.
  static constexpr std::chrono::milliseconds kDegradedSweepPeriod{250};
  // Cycles in a row without any process frame back before the link counts as down and every
  // unanswered slave as silent. At 2 ms that is the 100 ms the drives' feedback stays valid,
  // so a shorter interruption makes no slave silent.
  static constexpr int kLinkDownCycles = 50;
  // Slaves answering a broadcast read on a bus that is not started (opens and
  // closes the segment, writes nothing); -1 when started or not openable.
  int probeSlaveCount();
  // Brings a slave the AL sweep observed in SAFE-OP, with or without the error flag, back
  // to OP through the mailbox pump: acknowledges the error, requests OP and re-reads the
  // slave's AL status until it reports OP. A request stands for kOperationalRequestHold;
  // the caller repeats it while it still wants the slave back, so one nobody renews ends.
  // Any other observed state is refused: below SAFE-OP the slave's process-data
  // configuration may be gone, which only a full bring-up restores. The caller decides
  // whether the slave may take outputs again; this only restores the exchange. Never
  // blocks. True when the request stands.
  bool requestOperational(uint16_t slave);
  static constexpr std::chrono::milliseconds kOperationalRequestHold{100};
  // Between an AL control write and the read that checks it.
  static constexpr std::chrono::milliseconds kOperationalSettle{10};
  // What the bus saw of its slaves after its working counter fell. Each shortfall the
  // working-counter report logs (at most once per reminder period) and each loss of the
  // bus has the next AL sweep also read every answering slave's ESC error counters; the
  // sweep's end records the slaves out of OP, silent, or whose counters moved since the
  // previous record. Built on the cyclic thread without I/O; a reader formats and logs it.
  struct SlaveLinkEvidence {
    uint16_t address{0};
    std::string name;
    bool answered{false};       // its AL status read was answered
    uint16_t state{0}, code{0}; // AL status (with the error flag) and AL status code
    bool countersRead{false};
    // ESC registers 0x0300 to 0x0313 as read: RX frame and physical errors per port
    // (0x0300 + 2 port, + 1), forwarded RX errors (0x0308 + port), processing-unit and
    // PDI errors (0x030C, 0x030D), lost links per port (0x0310 + port).
    std::array<uint8_t, 20> counters{};
    bool countersMoved{false}; // changed since the previous record (since power-on first)
  };
  struct LinkEvidence {
    uint64_t generation{0}; // 0: nothing recorded yet
    int workingCounter{0}, expectedWorkingCounter{0}; // at the shortfall
    std::vector<SlaveLinkEvidence> slaves;
  };
  uint64_t linkEvidenceGeneration() const;
  LinkEvidence getLinkEvidence() const;
  // One concise line per recorded slave; one line for the bus when none left OP and no
  // counter moved (a frame lost or late on the master's side).
  static std::vector<std::string> describeLinkEvidence(const std::string& bus, const LinkEvidence& evidence);
  // True while the bus is in OP: the synchronous SDO calls are refused then
  // and callers must use requestSdo().
  bool cyclicActive() const;

  MailboxRequest::Ptr requestSdo(uint16_t slave, uint16_t index, uint8_t subindex,
                               uint8_t size, bool write = false, uint32_t value = 0);

  /*!
   * Update step 2: Write all PDOs.
   */
  void updateWrite();

  /*!
   * Get the time of the last successful PDO reading, not threadsafe.
   * @return Stamp.
   */
  const std::chrono::time_point<std::chrono::high_resolution_clock>& getUpdateReadStamp() const;

  /*!
   * Get the time of the last successful PDO writing, not threadsafe
   * @return Stamp.
   */
  const std::chrono::time_point<std::chrono::high_resolution_clock>& getUpdateWriteStamp() const;

  /*!
   * Shutdown the bus communication.
   */
  void shutdown();

  /*!
   * Set the desired EtherCAT state machine state.
   * @param state Desired state.
   * @param slave Address of the slave, default  0 for all slaves.
   */
  void setState(const uint16_t state, const uint16_t slave = 0);

  /*!
   * Set the desired EtherCAT state machine state.
   * @param state Desired state for all slaves on the bus.
   * @param slave Address of the slave, default  0 for all slaves.
   */
  void setState(ETHERCAT_SM_STATE state, const uint16_t slave = 0);

  /*!
   * Wait for an EtherCAT state machine state to be reached.
   * @param state      Desired state.
   * @param slave      Address of the slave, 0 for all slaves.
   * @param maxRetries Maximum number of retries.
   * @param retrySleep Duration to sleep between the retries.
   * @return True if the state has been reached within the timeout.
   */
  bool waitForState(const uint16_t state, const uint16_t slave = 0, const unsigned int maxRetries = 40);
  bool waitForState(ETHERCAT_SM_STATE state, const uint16_t slave = 0, const unsigned int maxRetries = 40);

  // Bounded bus-wide state change for leaving OP: every slave that answers is
  // taken to `state`; a slave that answers nothing (off the bus: its AL status
  // reads NONE) is reported and skipped instead of holding the transition. The
  // wait is one kAlStateProbe per slave plus one kAlStateSettle shared by the
  // slaves still in transition, so a dead slave never turns a shutdown into
  // the slave-0 wait's retries. True when every answering slave reached `state`.
  bool setStateSkippingSilent(ETHERCAT_SM_STATE state);
  static constexpr std::chrono::milliseconds kAlStateProbe{20};
  static constexpr std::chrono::milliseconds kAlStateSettle{2000};  // EC_TIMEOUTSTATE

  /*!
   * Reads the ethercat state machine state, updates the state information of all slaves.
   * Therefore reads all slaves in case not all slaves are in the same state.
   * @param slave address of the slave, 0 for the lowest state of all slaves
   * @return Ethercat State Machine Enum.
   */

  soem_interface_rsl::ETHERCAT_SM_STATE getEthercatState(const uint16_t slave = 0);

  /*!
   * Checks if all slaves are in EC_STATE_OPERATIONAL, therefore reads EC state from all slaves!
   * If not does some basic printing for potential debugging.
   * @param logErrorCounterForDiagnosis runs some error counter diagnosis, which are available to log in getBusDiagnosis.
   * @return true if all fine = all slaves in EC_STATE_OP
   */
  bool doBusMonitoring(bool logErrorCounterForDiagnosis = false);

  /*!
   * @param if returns true busDiagnosisLogOut gets updated with the newest data.
   * @return Return true if the busDiagnosisLog got updated.
   * Note: needs to be called within the same thread as doBusMonitoring, not threadsafe!!
   */

  bool getBusDiagnosisLog(BusDiagnosisLog& busDiagnosisLogOut);

  /*!
   * Generate and return the state string.
   * @param state EtherCAT.
   * @return The state string for logging.
   */
  static std::string getStateString(uint16_t state);

  /*!
   * Synchronize the distributed clocks.
   *
   * @param      slave     Address of the slave.
   * @param      activate  True to activate the distr. clock, false to
   *                       deactivate.
   * @param[in]  timeStep  The time step
   */
  void syncDistributedClock0(const uint16_t slave, const bool activate, const double cycleTime, const double cycleShift);

  /*!
   * Returns a map of the actually requested PDO sizes (Rx & Tx) This is useful
   * for slaves where the PDO size at startup is unknown This method shall be
   * used after adding the slaves and after executing the "startup" method
   *
   * @return     std::unordered_map with the addresses and the corresponding Pdo
   *             sizes
   */
  PdoSizeMap getHardwarePdoSizes();
  PdoSizePair getHardwarePdoSizes(const uint16_t slave);

  /*!
   * Send a writing SDO.
   * @param slave          Address of the slave.
   * @param index          Index of the SDO.
   * @param subindex       Sub-index of the SDO.
   * @param completeAccess Access all sub-indices at once.
   * @param value          Value to write.
   * @return True if successful.
   */
  template <typename Value>
  bool sendSdoWrite(const uint16_t slave, const uint16_t index, const uint8_t subindex, const bool completeAccess, const Value value) {
    const int size = sizeof(Value);
    Value valueCopy = value;  // copy value to make it modifiable
    return sdoWriteForward(slave, index, subindex, completeAccess, size, &valueCopy);
  }

  /*!
   * Send a reading SDO.
   * @param slave          Address of the slave.
   * @param index          Index of the SDO.
   * @param subindex       Sub-index of the SDO.
   * @param completeAccess Access all sub-indices at once.
   * @param value          Return argument, will contain the value which was read.
   * @return True if successful.
   */
  template <typename Value>
  bool sendSdoRead(const uint16_t slave, const uint16_t index, const uint8_t subindex, const bool completeAccess, Value& value) {
    int size = sizeof(Value);
    return sdoReadForward(slave, index, subindex, completeAccess, size, &value);
  }

  /**
   * Send a special reading SDO to read SDOs of type visible string.
   * @param slave          Address of the slave.
   * @param index          Index of the SDO.
   * @param subindex       Sub-index of the SDO.
   * @param value          Return argument, will contain the value which was read.
   * @return True if successful.
   */
  bool sendSdoReadVisibleString(const uint16_t slave, const uint16_t index, const uint8_t subindex, std::string& value);

  /*!
   * Check if the bus is ok.
   * @return True if bus is ok.
   */
  [[nodiscard]] bool busIsOk() const;

  /*!
   * Read a TxPDO from the buffer.
   * @param slave Address of the slave.
   * @param txPdo Return argument, TxPDO container.
   */
  template <typename TxPdo>
  void readTxPdo(const uint16_t slave, TxPdo& txPdo) const {
    std::byte buffer[sizeof(TxPdo)];
    readTxPdoForward(slave, sizeof(TxPdo), buffer);
    memcpy(&txPdo, buffer, sizeof(TxPdo));
  }

  /*!
   * Whether every byte of a slave's TxPDO buffer is zero.
   * @param slave Address of the slave.
   */
  [[nodiscard]] bool inputsAllZero(uint16_t slave) const;

  /*!
   * Write an RxPDO to the buffer.
   * @param slave Address of the slave.
   * @param rxPdo RxPDO container.
   */
  template <typename RxPdo>
  void writeRxPdo(const uint16_t slave, const RxPdo& rxPdo) {
    std::byte buffer[sizeof(RxPdo)];
    memcpy(buffer, &rxPdo, sizeof(RxPdo));
    writeRxPdoForward(slave, sizeof(RxPdo), buffer);
  }
};

using EthercatBusBasePtr = std::shared_ptr<EthercatBusBase>;

/*!
 * Send a reading SDO - specialization for strings
 * @param slave          Address of the slave.
 * @param index          Index of the SDO.
 * @param subindex       Sub-index of the SDO.
 * @param completeAccess Access all sub-indices at once.
 * @param value          Return argument, will contain the value which was read. The string needs to be preallocated to the correct size!
 * @return True if successful.
 */
template <>
bool EthercatBusBase::sendSdoRead<std::string>(const uint16_t slave, const uint16_t index, const uint8_t subindex,
                                               const bool completeAccess, std::string& value);

/*!
 * Send a writing SDO - specialization for strings
 * @param slave          Address of the slave.
 * @param index          Index of the SDO.
 * @param subindex       Sub-index of the SDO.
 * @param completeAccess Access all sub-indices at once.
 * @param value          Value to write.
 * @return True if successful.
 */
template <>
bool EthercatBusBase::sendSdoWrite<std::string>(const uint16_t slave, const uint16_t index, const uint8_t subindex,
                                                const bool completeAccess, const std::string value);
}  // namespace soem_interface_rsl
