// The mailbox pump on SOEM's port over a socket pair: which reply a datagram takes for its own.
#include <gtest/gtest.h>

#include "SoemMailboxTransport.hpp"

#include <sys/socket.h>
#include <unistd.h>

#include <memory>
#include <set>
#include <thread>
#include <vector>

using namespace soem_interface_rsl;

namespace {

struct Port {
  ecx_portt port{};
  std::vector<ec_slavet> slaves = std::vector<ec_slavet>(3);
  ecx_contextt context{};
  int wire{-1};
  std::unique_ptr<SoemMailboxTransport> mailbox;

  Port() {
    int fds[2];
    EXPECT_EQ(socketpair(AF_UNIX, SOCK_DGRAM, 0, fds), 0);
    port.sockhandle = fds[0];
    wire = fds[1];
    pthread_mutex_init(&port.getindex_mutex, nullptr);
    pthread_mutex_init(&port.tx_mutex, nullptr);
    pthread_mutex_init(&port.rx_mutex, nullptr);
    port.stack.sock = &port.sockhandle;
    port.stack.txbuf = &port.txbuf;
    port.stack.txbuflength = &port.txbuflength;
    port.stack.tempbuf = &port.tempinbuf;
    port.stack.rxbuf = &port.rxbuf;
    port.stack.rxbufstat = &port.rxbufstat;
    port.stack.rxsa = &port.rxsa;
    for (int i = 0; i < EC_MAXBUF; ++i) {
      ec_setupheader(&port.txbuf[i]);
      port.rxbufstat[i] = EC_BUF_EMPTY;
    }
    context.port = &port;
    context.slavelist = slaves.data();
    mailbox = std::make_unique<SoemMailboxTransport>(context);
  }
  ~Port() {
    close(port.sockhandle);
    close(wire);
  }

  using Frame = std::vector<uint8_t>;
  bool read() {
    const uint8_t nothing[2] = {};
    return mailbox->start(1, 0x0130, false, nothing, sizeof(nothing));
  }
  Frame sent() {
    Frame frame(EC_MAXECATFRAME);
    const auto size = recv(wire, frame.data(), frame.size(), MSG_DONTWAIT);
    frame.resize(size > 0 ? size : 0);
    return frame;
  }
  static int index(const Frame& frame) {
    return reinterpret_cast<const ec_comt*>(&frame[ETH_HEADERSIZE])->index;
  }
  void answer(Frame frame, uint8_t value) {
    const size_t length = etohs(reinterpret_cast<ec_comt*>(&frame[ETH_HEADERSIZE])->elength) & 0xfff;
    frame[ETH_HEADERSIZE + EC_HEADERSIZE] = value;
    frame[ETH_HEADERSIZE + length] = 1;
    ASSERT_EQ(send(wire, frame.data(), frame.size(), 0), ssize_t(frame.size()));
  }
  // One process frame, as ecx_send_processdata and its receive take and free an index.
  int processFrame() {
    const int index = ecx_getindex(&port);
    ecx_setbufstat(&port, index, EC_BUF_EMPTY);
    return index;
  }
};

TEST(SoemMailboxTransport, ALateReplyIsNotTakenForALaterDatagrams) {
  Port p;
  ASSERT_TRUE(p.read());
  const auto givenUp = p.sent();
  uint8_t data[2] = {};
  ASSERT_EQ(p.mailbox->poll(data), -1);
  ASSERT_TRUE(p.mailbox->abandon());
  // More datagrams than SOEM has indices, none on the one whose reply is out.
  for (int i = 0; i < 2 * EC_MAXBUF; ++i) {
    const int process = p.processFrame();
    ASSERT_TRUE(p.read());
    const auto frame = p.sent();
    if (i <= EC_MAXBUF) {
      ASSERT_NE(process, Port::index(givenUp));
      ASSERT_NE(Port::index(frame), Port::index(givenUp));
    }
    if (i == EC_MAXBUF)
      p.answer(givenUp, 0xEE);
    p.answer(frame, static_cast<uint8_t>(i));
    int wkc = -1;
    for (int polls = 0; wkc < 0 && polls < 3; ++polls)
      wkc = p.mailbox->poll(data);
    ASSERT_EQ(wkc, 1);
    ASSERT_EQ(data[0], i);
  }
  // Its reply came: the index is free again.
  std::set<int> used;
  for (int i = 0; i < EC_MAXBUF; ++i)
    used.insert(p.processFrame());
  EXPECT_EQ(used.count(Port::index(givenUp)), 1u);
}

TEST(SoemMailboxTransport, GivingUpNeverTakesTheProcessDatasIndices) {
  Port p;
  uint8_t data[2] = {};
  std::set<int> held;
  bool given_up = true;
  while (given_up && held.size() < EC_MAXBUF) {
    ASSERT_TRUE(p.read());
    const auto frame = p.sent();
    ASSERT_EQ(p.mailbox->poll(data), -1);
    given_up = p.mailbox->abandon();
    if (given_up)
      held.insert(Port::index(frame));
    else {
      // Kept instead: its own reply still counts.
      p.answer(frame, 0x08);
      EXPECT_EQ(p.mailbox->poll(data), 1);
      EXPECT_EQ(data[0], 0x08);
    }
  }
  EXPECT_FALSE(given_up);
  EXPECT_LE(held.size(), size_t(EC_MAXBUF) / 2);
  std::set<int> used;
  for (int i = 0; i < 2 * EC_MAXBUF; ++i)
    used.insert(p.processFrame());
  EXPECT_EQ(used.size(), EC_MAXBUF - held.size());
  // A reply that has not come within the mailbox timeout never will.
  std::this_thread::sleep_for(AsyncMailbox::kTimeout);
  ASSERT_TRUE(p.read());
  EXPECT_TRUE(p.mailbox->abandon());
}

TEST(SoemMailboxTransport, AFailedSendHoldsNoIndex) {
  Port p;
  close(p.wire);
  for (int i = 0; i < 2 * EC_MAXBUF; ++i)
    EXPECT_FALSE(p.read());
  for (int i = 0; i < EC_MAXBUF; ++i)
    EXPECT_EQ(p.port.rxbufstat[i], EC_BUF_EMPTY);
  p.wire = -1;
}

} // namespace
