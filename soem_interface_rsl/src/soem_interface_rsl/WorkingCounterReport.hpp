#pragma once
// Which working-counter shortfalls the cyclic loop reports. The bus going not ok and coming
// back each report once, a bus that stays not ok is reminded at most once per reminder
// period, and short shortfalls are summed over that period: a bus that stays down otherwise
// logs every cycle, or every throttle period, for as long as it is down.
#include <chrono>

namespace soem_interface_rsl {

class WorkingCounterReport {
 public:
  using Clock = std::chrono::steady_clock;
  enum class Event { None, Shortfalls, BusLost, StillLost, BusRecovered };

  // notOkAfter matches EthercatBusBase::busIsOk(): the bus is not ok from that many
  // consecutive too-low cycles on.
  WorkingCounterReport(unsigned int notOkAfter, Clock::duration reminder) : notOkAfter_(notOkAfter), reminder_(reminder) {}

  // One call per cycle with the consecutive too-low count, 0 for a complete working counter.
  Event update(unsigned int tooLowInARow, Clock::time_point now) {
    if (tooLowInARow == 0) {
      if (!lost_) return Event::None;
      lost_ = false;
      return Event::BusRecovered;
    }
    lostCycles_ = tooLowInARow;
    if (tooLowInARow >= notOkAfter_) {
      if (!lost_) {
        lost_ = true;
        lastLostReport_ = now;
        return Event::BusLost;
      }
      if (now - lastLostReport_ < reminder_) return Event::None;
      lastLostReport_ = now;
      return Event::StillLost;
    }
    if (tooLowInARow != 1) return Event::None;
    ++unreported_;
    if (shortfallsReported_ && now - lastShortfallReport_ < reminder_) return Event::None;
    shortfallsReported_ = true;
    lastShortfallReport_ = now;
    reported_ = unreported_;
    unreported_ = 0;
    return Event::Shortfalls;
  }

  // Shortfalls: how many began since the previous Shortfalls report, this one included.
  unsigned long shortfalls() const { return reported_; }
  // The consecutive too-low cycles of the outage under way or, after BusRecovered, just ended.
  unsigned int lostCycles() const { return lostCycles_; }

 private:
  unsigned int notOkAfter_;
  Clock::duration reminder_;
  bool lost_{false};
  bool shortfallsReported_{false};
  unsigned int lostCycles_{0};
  unsigned long unreported_{0}, reported_{0};
  Clock::time_point lastLostReport_{}, lastShortfallReport_{};
};

}  // namespace soem_interface_rsl
