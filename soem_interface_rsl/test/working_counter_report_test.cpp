// The working-counter report: one line per state change, a bounded reminder while the bus
// stays not ok, short shortfalls summed over the reminder period.
#include <gtest/gtest.h>

#include "WorkingCounterReport.hpp"

using namespace soem_interface_rsl;
using Event = WorkingCounterReport::Event;
using namespace std::chrono_literals;

namespace {

constexpr unsigned int kNotOkAfter = 100;
const WorkingCounterReport::Clock::time_point kStart{};

}  // namespace

TEST(WorkingCounterReport, ABusThatStaysDownReportsOnceThenOnlyReminders) {
  WorkingCounterReport report(kNotOkAfter, 30s);
  EXPECT_EQ(report.update(1, kStart), Event::Shortfalls);
  for (unsigned int cycle = 2; cycle < kNotOkAfter; ++cycle) EXPECT_EQ(report.update(cycle, kStart), Event::None);
  EXPECT_EQ(report.update(kNotOkAfter, kStart), Event::BusLost);
  EXPECT_EQ(report.lostCycles(), kNotOkAfter);
  // One cycle per millisecond for just under the reminder period: silent.
  unsigned int cycle = kNotOkAfter;
  for (auto at = kStart + 1ms; at < kStart + 30s; at += 1ms) ASSERT_EQ(report.update(++cycle, at), Event::None);
  EXPECT_EQ(report.update(++cycle, kStart + 30s), Event::StillLost);
  EXPECT_EQ(report.update(++cycle, kStart + 31s), Event::None);
  EXPECT_EQ(report.update(0, kStart + 32s), Event::BusRecovered);
  EXPECT_EQ(report.lostCycles(), cycle);
  EXPECT_EQ(report.update(0, kStart + 33s), Event::None);
}

TEST(WorkingCounterReport, ShortShortfallsAreSummedOverTheReminderPeriod) {
  WorkingCounterReport report(kNotOkAfter, 30s);
  EXPECT_EQ(report.update(1, kStart), Event::Shortfalls);
  EXPECT_EQ(report.shortfalls(), 1u);
  for (int i = 1; i <= 5; ++i) {
    EXPECT_EQ(report.update(0, kStart + i * 1s), Event::None) << "a short shortfall is no outage";
    EXPECT_EQ(report.update(1, kStart + i * 1s + 1ms), Event::None);
  }
  EXPECT_EQ(report.update(0, kStart + 31s), Event::None);
  EXPECT_EQ(report.update(1, kStart + 31s), Event::Shortfalls);
  EXPECT_EQ(report.shortfalls(), 6u);
}

TEST(WorkingCounterReport, AnotherOutageAfterRecoveryIsReportedAgain) {
  WorkingCounterReport report(kNotOkAfter, 30s);
  EXPECT_EQ(report.update(kNotOkAfter, kStart), Event::BusLost);
  EXPECT_EQ(report.update(0, kStart + 1s), Event::BusRecovered);
  EXPECT_EQ(report.update(kNotOkAfter, kStart + 2s), Event::BusLost);
}
