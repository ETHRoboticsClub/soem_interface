#include <soem_interface_rsl/AsyncMailbox.hpp>
#include <cassert>
#include <cstring>
#include <deque>
#include <map>
#include <optional>
#include <random>
using namespace soem_interface_rsl;
struct Wire : MailboxTransport {
  bool flight=false, frozen=false, pending=false, unrelated=false, badSize=false, abort=false, badWkc=false, counting=false;
  int answering=0;
  int refuseAt=-1;       // the send with this number fails
  bool holdsReplies=true; // a datagram can be given up
  int abandoned=0;
  // The datagram with this number is lost, before or after it reached the slave: its working
  // counter comes back 0, or nothing does.
  int loseAt=-1; bool reached=false, vanishes=false, gone=false;
  bool mute=false;       // the slave takes requests and answers none
  uint16_t reg=0, size=0, object=0; uint8_t sub=0, count=0;
  bool write=false, upload=false;
  int polls=0, submissions=0;
  uint32_t value=0;
  uint16_t alControl=0, n2=0;
  std::array<uint8_t,1486> tx{};
  std::map<std::pair<uint16_t,uint8_t>,uint32_t> objects;
  MailboxEndpoint endpoint(uint16_t) const override {return {0x1000,128,0x1100,128};}
  uint8_t nextCounter(uint16_t) override {count=count%7+1;return count;}
  bool start(uint16_t, uint16_t r, bool w, const uint8_t* data,uint16_t n) override {
    if(submissions==refuseAt){refuseAt=-1;return false;}
    assert(!flight);flight=true;reg=r;write=w;size=n;std::copy_n(data,n,tx.begin());n2=n;++submissions;return true;
  }
  bool startCount(uint16_t r) override {
    if(submissions==refuseAt){refuseAt=-1;return false;}
    assert(!flight);flight=true;counting=true;reg=r;++submissions;return true;
  }
  int poll(uint8_t* data) override {
    ++polls;
    assert(flight);
    if(frozen||gone)return -1;
    if(submissions-1==loseAt){
      loseAt=-1;
      if(reached){std::array<uint8_t,1486> unseen{};poll(unseen.data());--polls;}
      if(!vanishes){flight=false;return 0;}
      flight=gone=true;return -1;
    }
    flight=false;
    if(counting){counting=false;return answering;}
    if(badWkc)return 0;
    std::fill_n(data,size,0);
    if(reg==0x080d)data[0]=pending?8:0;
    else if(reg==0x1000){
      assert(!pending && "a full read mailbox takes no reply");
      assert(write && tx[0]==10 && tx[5]==(3|(count<<4)) && tx[7]==0x20);
      object=tx[9]|(uint16_t(tx[10])<<8);sub=tx[11];upload=tx[8]==0x40;
      if(!upload){
        assert((tx[8]&0xf3)==0x23);
        unsigned n=4-((tx[8]>>2)&3);value=0;
        for(unsigned i=0;i<n;++i)value|=uint32_t(tx[12+i])<<(8*i);
        if(!abort)objects[{object,sub}]=value;
      }
      pending=!mute;
    }else if(reg==0x1100){
      assert(pending);pending=false;
      data[0]=10;data[5]=3|(count<<4);data[7]=0x30;
      data[8]=abort?0x80:(upload?(object==0x603f?0x4b:0x43):0x60);
      if(badSize)data[8]=0x4f;
      data[9]=object;data[10]=object>>8;data[11]=sub;
      value=abort?0x06020000:objects[{object,sub}];
      for(unsigned i=0;i<4;++i)data[12+i]=value>>(8*i);
      if(unrelated){data[11]++;unrelated=false;pending=true;}
    }else if(reg==0x0130){data[0]=0x14;data[4]=0x1b;}
    else if(reg==0x0120){assert(write && n2==2);alControl=tx[0]|(uint16_t(tx[1])<<8);}
    else assert(reg==0x0805);
    return 1;
  }
  void cancel() override {flight=counting=gone=false;}
  bool abandon() override {if(holdsReplies){++abandoned;cancel();}return holdsReplies;}
};
// The first request of a slave after enable() reads its identity first; the tests that count
// datagrams start after it.
void drive(AsyncMailbox& box, Wire& wire, MailboxRequest::Ptr request);
void settle(AsyncMailbox& box, Wire& wire, uint16_t slave){
  auto first=box.submit(MailboxRequest::Kind::Read,slave,0x603f,0,2);
  drive(box,wire,first);assert(first->status==MailboxStatus::Success);
}
void drive(AsyncMailbox& box, Wire& wire, MailboxRequest::Ptr request){
  for(int i=0;i<200 && request->status==MailboxStatus::Pending;++i){
    int polls=wire.polls,submissions=wire.submissions;box.tick();
    assert(wire.polls-polls<=1 && wire.submissions-submissions<=1);
  }
  assert(request->status!=MailboxStatus::Pending);
}
#ifndef MAILBOX_TEST_NO_MAIN
void lifecycle();
void replies();
void losses();
void silence();
void queueing();
void drives();
void saving();
void leftovers();
int main(){lifecycle();replies();losses();silence();queueing();drives();saving();leftovers();}
void lifecycle(){
  Wire wire;AsyncMailbox box(wire);box.enable(2);
  auto write=box.submit(MailboxRequest::Kind::Write,1,0x34c6,1,4,0x12345678);
  drive(box,wire,write);assert(write->status==MailboxStatus::Success);
  auto read=box.submit(MailboxRequest::Kind::Read,1,0x34c6,1,4);
  wire.unrelated=true;drive(box,wire,read);assert(read->status==MailboxStatus::Success && read->value==0x12345678);
  // An expedited SDO is five datagrams (SM1 drain check, SM0 check, request,
  // SM1 reply check, reply); a slave that answers at once costs one cyclic
  // update per datagram, and a queued transaction starts in the update the
  // previous one completes.
  settle(box,wire,2);
  {
    const int polls=wire.polls,submissions=wire.submissions;
    auto first=box.submit(MailboxRequest::Kind::Read,1,0x34c6,1,4);
    auto second=box.submit(MailboxRequest::Kind::Read,2,0x34c6,1,4);
    for(int i=0;i<5;++i){box.tick();assert(first->status==MailboxStatus::Pending);}
    box.tick();
    assert(first->status==MailboxStatus::Success && first->value==0x12345678);
    assert(wire.polls-polls==5 && wire.submissions-submissions==6 && wire.flight);
    for(int i=0;i<4;++i){box.tick();assert(second->status==MailboxStatus::Pending);}
    box.tick();
    assert(second->status==MailboxStatus::Success && !wire.flight);
  }
  // A request submitted after the update's tick goes out in the same update, and only one.
  {
    const int submissions=wire.submissions;box.tick();
    auto late=box.submit(MailboxRequest::Kind::Register,1,0x0130,0,6);
    auto next=box.submit(MailboxRequest::Kind::Register,1,0x0130,0,6);
    box.startIfIdle();assert(wire.submissions-submissions==1 && wire.flight);
    box.startIfIdle();assert(wire.submissions-submissions==1);
    box.tick();assert(late->status==MailboxStatus::Success);
    box.startIfIdle();assert(wire.submissions-submissions==2);
    box.tick();assert(next->status==MailboxStatus::Success);
  }
  wire.objects[{0x603f,0}]=0x8611;
  auto fault=box.submit(MailboxRequest::Kind::Read,2,0x603f,0,2);
  drive(box,wire,fault);assert(fault->status==MailboxStatus::Success && fault->value==0x8611);
  auto al=box.submit(MailboxRequest::Kind::Register,1,0x0130,0,6);
  drive(box,wire,al);assert(al->registers[0]==0x14 && al->registers[4]==0x1b);
  // An ESC register write sends its bytes, little endian, and copies nothing back.
  auto ack=box.submit(MailboxRequest::Kind::RegisterWrite,1,0x0120,0,2,0x0014);
  drive(box,wire,ack);assert(ack->status==MailboxStatus::Success && wire.alControl==0x0014 && ack->registers[0]==0);
  assert(box.submit(MailboxRequest::Kind::RegisterWrite,1,0x0120,0,8,0)->status==MailboxStatus::Invalid);
  wire.abort=true;auto aborted=box.submit(MailboxRequest::Kind::Write,1,0x34c6,1,4,4);
  drive(box,wire,aborted);assert(aborted->status==MailboxStatus::Abort && aborted->abortCode==0x06020000);
  wire.abort=false;wire.badSize=true;
  auto malformed=box.submit(MailboxRequest::Kind::Read,1,0x603f,0,2);
  drive(box,wire,malformed);assert(malformed->status==MailboxStatus::Invalid);wire.badSize=false;
  // Missing mailbox response never blocks PDO ownership; hundreds of ticks remain available.
  wire.mute=true;
  for(int n=0;n<AsyncMailbox::kUnansweredUntilDead;++n){
    auto missing=box.submit(MailboxRequest::Kind::Write,1,0x34c6,1,4,99);
    for(int i=0;i<200;++i){box.tick();assert(missing->status==MailboxStatus::Pending);}
    box.tick(AsyncMailbox::Clock::now()+std::chrono::seconds(1));
    assert(missing->status==MailboxStatus::Timeout && !wire.flight);
  }
  wire.mute=false;
  assert(box.submit(MailboxRequest::Kind::Write,1,0x34c6,1,4,100)->status==MailboxStatus::Unavailable);
  auto other=box.submit(MailboxRequest::Kind::Read,2,0x603f,0,2);
  drive(box,wire,other);assert(other->status==MailboxStatus::Success);
  box.disable();assert(box.submit(MailboxRequest::Kind::Read,2,0x603f,0,2)->status==MailboxStatus::Unavailable);
  box.enable(2);auto cancelled=box.submit(MailboxRequest::Kind::Read,2,0x603f,0,2);box.tick();box.disable();
  assert(cancelled->status==MailboxStatus::Cancelled && !wire.flight);
  box.enable(2);assert(box.submit(MailboxRequest::Kind::Read,1,0x603f,0,2)->status==MailboxStatus::Unavailable);
  assert(box.submit(MailboxRequest::Kind::Read,2,0x603f,0,8)->status==MailboxStatus::Invalid);
  for(size_t i=0;i<AsyncMailbox::kQueueCapacity;++i)assert(box.submit(MailboxRequest::Kind::Read,2,0x603f,0,2)->status==MailboxStatus::Pending);
  assert(box.submit(MailboxRequest::Kind::Read,2,0x603f,0,2)->status==MailboxStatus::Unavailable);
  box.disable();
  // A broadcast count's working counter is its value, zero answering included.
  box.enable(2);
  for(int n : {3, 0}){
    wire.answering=n;auto count=box.submit(MailboxRequest::Kind::Count,0,0x0000,0,2);
    drive(box,wire,count);assert(count->status==MailboxStatus::Success && count->value==uint32_t(n));
  }
  assert(box.submit(MailboxRequest::Kind::Count,1,0x0000,0,2)->status==MailboxStatus::Unavailable);
  assert(box.submit(MailboxRequest::Kind::Read,0,0x603f,0,2)->status==MailboxStatus::Unavailable);
}
void replies(){
  Wire wire;AsyncMailbox box(wire);box.enable(2);
  // A read of a register or a count whose reply is missing is given up after kReplyCycles, and the
  // next datagram goes out in that update; a register write waits for kTimeout. An SDO's first
  // status read is sent again.
  using Kind=MailboxRequest::Kind;
  for(auto kind : {Kind::Register, Kind::Count, Kind::RegisterWrite, Kind::Read, Kind::Write}){
    wire.frozen=true;
    const bool repeatable=kind==Kind::Register || kind==Kind::Count;
    const bool sdo=kind==Kind::Read || kind==Kind::Write;
    const int abandoned=wire.abandoned;
    auto lost=box.submit(kind,kind==Kind::Count?0:1,0x0130,0,2);
    assert(lost->status==MailboxStatus::Pending);
    box.tick();
    for(int i=1;i<AsyncMailbox::kReplyCycles;++i){box.tick();assert(lost->status==MailboxStatus::Pending);}
    auto next=box.submit(Kind::Register,2,0x0130,0,6);
    const int submissions=wire.submissions;box.tick();
    assert(lost->status==(repeatable?MailboxStatus::Timeout:MailboxStatus::Pending));
    assert(wire.submissions-submissions==(repeatable||sdo?1:0) && wire.abandoned-abandoned==(repeatable||sdo?1:0));
    for(int i=0;i<200 && !repeatable && !sdo;++i){box.tick();assert(lost->status==MailboxStatus::Pending);}
    box.tick(AsyncMailbox::Clock::now()+std::chrono::seconds(1));
    assert(lost->status==(sdo?MailboxStatus::TransportError:MailboxStatus::Timeout));
    drive(box,wire,next);
    box.disable();wire.frozen=false;box.enable(2);
  }
  // One that cannot be given up now is waited for, and its own reply still counts.
  wire.frozen=true;wire.holdsReplies=false;
  auto kept=box.submit(Kind::Register,2,0x0130,0,6);
  for(int i=0;i<100;++i){box.tick();assert(kept->status==MailboxStatus::Pending && wire.flight);}
  wire.frozen=false;box.tick();assert(kept->status==MailboxStatus::Success);
  wire.holdsReplies=true;
  // A send that fails says so, and leaves the slave's mailbox usable. Once an SDO's request is
  // out, its outcome is unknown.
  for(auto kind : {Kind::Register, Kind::Count, Kind::RegisterWrite, Kind::Read}){
    wire.refuseAt=wire.submissions;
    auto unsent=box.submit(kind,kind==Kind::Count?0:2,0x0130,0,2);box.tick();
    assert(unsent->status==MailboxStatus::NotSent && !wire.flight);
  }
  settle(box,wire,2);
  auto usable=box.submit(Kind::Read,2,0x603f,0,2);
  wire.refuseAt=wire.submissions+3; // SM1 check, SM0 check, request, SM1 check
  drive(box,wire,usable);assert(usable->status==MailboxStatus::TransportError);
  auto again=box.submit(Kind::Read,2,0x603f,0,2);
  drive(box,wire,again);assert(again->status==MailboxStatus::Success);
  box.disable();
}
// An SDO is five datagrams: SM1 check, SM0 check, request, SM1 check, reply.
void losses(){
  using Kind=MailboxRequest::Kind;
  constexpr int kRequest=2, kReply=4;
  for(bool vanishes : {false, true})for(bool reached : {false, true})for(int datagram=0;datagram<5;++datagram){
    Wire wire;AsyncMailbox box(wire);box.enable(1);
    settle(box,wire,1);wire.vanishes=vanishes;wire.reached=reached;
    for(int round=0;round<4;++round){ // any number of them
      wire.loseAt=wire.submissions+datagram;
      auto write=box.submit(Kind::Write,1,0x34c6,1,4,round);
      drive(box,wire,write);
      const bool ends=datagram==kRequest || datagram==kReply;
      assert(write->status==(ends?MailboxStatus::TransportError:MailboxStatus::Success));
      auto retry=box.submit(Kind::Write,1,0x34c6,1,4,round);
      drive(box,wire,retry);assert(retry->status==MailboxStatus::Success);
      auto read=box.submit(Kind::Read,1,0x34c6,1,4);
      drive(box,wire,read);assert(read->status==MailboxStatus::Success && read->value==uint32_t(round));
    }
  }
  // A slave that answers no status read is given up fast, and is used again.
  {
    Wire wire;AsyncMailbox box(wire);box.enable(1);
    for(int round=0;round<4;++round){
      wire.badWkc=true;
      auto gone=box.submit(Kind::Write,1,0x34c6,1,4,1);
      for(int i=0;i<=AsyncMailbox::kGoneReplies;++i){assert(gone->status==MailboxStatus::Pending);box.tick();}
      assert(gone->status==MailboxStatus::TransportError);
      wire.badWkc=false;wire.frozen=true;
      auto noFrames=box.submit(Kind::Write,1,0x34c6,1,4,1);box.tick();
      for(int i=0;i<AsyncMailbox::kLostCycles;++i){assert(noFrames->status==MailboxStatus::Pending);box.tick();}
      assert(noFrames->status==MailboxStatus::TransportError);
      wire.frozen=false;
      auto back=box.submit(Kind::Write,1,0x34c6,1,4,1);
      drive(box,wire,back);assert(back->status==MailboxStatus::Success);
    }
  }
}
// Runs the box until the request ends, a millisecond a tick.
AsyncMailbox::Clock::duration age(AsyncMailbox& box, MailboxRequest::Ptr request, std::chrono::milliseconds queued={}){
  const auto start=AsyncMailbox::Clock::now()+queued;
  auto now=start;
  for(int i=0;i<2000 && request->status==MailboxStatus::Pending;++i){now+=std::chrono::milliseconds(1);box.tick(now);}
  assert(request->status!=MailboxStatus::Pending);
  return now-start;
}
// Only requests in a row that the slave took and did not answer end its mailbox.
void silence(){
  using Kind=MailboxRequest::Kind;
  Wire wire;AsyncMailbox box(wire);box.enable(2);
  for(int round=0;round<3;++round){
    wire.mute=true;
    auto unanswered=box.submit(Kind::Write,1,0x34c6,1,4,1);
    age(box,unanswered);assert(unanswered->status==MailboxStatus::Timeout);
    wire.mute=false;
    auto answered=box.submit(Kind::Write,1,0x34c6,1,4,1);
    age(box,answered);assert(answered->status==MailboxStatus::Success);
  }
  // The wire goes dead for good while it waits, and the datagram cannot be given up.
  wire.holdsReplies=false;
  for(int round=0;round<3;++round){
    wire.mute=true;
    auto unanswered=box.submit(Kind::Write,1,0x34c6,1,4,1);
    for(int i=0;i<20;++i)box.tick();
    wire.frozen=true;
    age(box,unanswered);assert(unanswered->status==MailboxStatus::TransportError);
    wire.frozen=wire.mute=false;
  }
  auto usable=box.submit(Kind::Read,1,0x34c6,1,4);
  age(box,usable);assert(usable->status==MailboxStatus::Success);
}
// The timeout counts from the first datagram, and a request does not wait for its turn for ever.
void queueing(){
  using Kind=MailboxRequest::Kind;
  Wire wire;AsyncMailbox box(wire);box.enable(2);
  wire.mute=true;
  auto first=box.submit(Kind::Write,1,0x34c6,1,4,1);
  auto second=box.submit(Kind::Write,2,0x34c6,1,4,1);
  assert(age(box,first)>=AsyncMailbox::kTimeout);
  // Behind the first for its 700 ms: not sent at all.
  age(box,second,std::chrono::milliseconds(701));assert(second->status==MailboxStatus::NotSent);
  // Behind another for 600 ms: all of its own time is left.
  auto third=box.submit(Kind::Write,2,0x34c6,1,4,1);
  assert(age(box,third,std::chrono::milliseconds(600))>=AsyncMailbox::kTimeout && third->status==MailboxStatus::Timeout);
}

// A drive's mailbox server: one request at a time, in order, each answered `latency` cycles after
// it was taken. ETG.1000.4 leaves the numbering of the replies to the slave.
struct Drive : MailboxTransport {
  enum class Counter { Copied, Own };
  Counter counter=Counter::Copied;
  bool emergencies=false;  // one before every reply
  int latency=0, saveCycles=0;
  bool mute=false;
  std::map<std::pair<uint16_t,uint8_t>,uint32_t> objects{{{0x1018,1},0xfb},{{0x1018,2},1},{{0x1018,3},2}};
  int executed=0;
  using Message=std::array<uint8_t,16>;
  std::optional<Message> request, working; // SM0, and the one being executed
  int left=0;
  std::deque<Message> replies;
  std::optional<Message> full;             // SM1
  uint8_t master=0, own=0;
  // The datagram under way, and what becomes of it.
  bool flight=false, write=false; uint16_t reg=0, size=0; Message tx{};
  enum class Loss { None, Request, Reply, Vanishes }; // before the slave, after it, without a frame
  Loss loss=Loss::None;
  MailboxEndpoint endpoint(uint16_t) const override {return {0x1000,128,0x1100,128};}
  uint8_t nextCounter(uint16_t) override {return master=master%7+1;}
  bool start(uint16_t,uint16_t r,bool w,const uint8_t* data,uint16_t n) override {
    assert(!flight);flight=true;reg=r;write=w;size=n;
    if(w)std::copy_n(data,16,tx.begin());
    return true;
  }
  bool startCount(uint16_t) override {return false;}
  void cancel() override {flight=false;}
  bool abandon() override {cancel();return true;}
  int poll(uint8_t* data) override {
    assert(flight);
    if(loss==Loss::Vanishes)return -1;
    flight=false;
    if(loss==Loss::Request)return 0;
    std::fill_n(data,size,0);int wkc=1;
    if(reg==0x080d)data[0]=full?8:0;
    else if(reg==0x0805)data[0]=request?8:0;
    else if(reg==0x1000){if(request)wkc=0;else request=tx;}
    else if(reg==0x1100){if(!full)wkc=0;else{std::copy(full->begin(),full->end(),data);full.reset();}}
    return loss==Loss::Reply?0:wkc;
  }
  void queue(Message m,uint8_t copied){
    own=own%7+1;m[5]=3|((counter==Counter::Own?own:copied)<<4);replies.push_back(m);
  }
  void execute(const Message& r){
    const std::pair<uint16_t,uint8_t> object{uint16_t(r[9]|(r[10]<<8)),r[11]};
    Message m{};m[0]=10;m[7]=0x30;m[9]=r[9];m[10]=r[10];m[11]=r[11];
    ++executed;
    if(r[8]==0x40){
      m[8]=0x43;const uint32_t v=objects[object];
      for(int i=0;i<4;++i)m[12+i]=v>>(8*i);
    }else{
      m[8]=0x60;objects[object]=r[12]|(r[13]<<8)|(r[14]<<16)|(uint32_t(r[15])<<24);
    }
    if(emergencies){Message e{};e[0]=10;e[7]=0x10;e[8]=0x50;e[9]=0x82;queue(e,0);}
    if(!mute)queue(m,r[5]>>4);
  }
  void cycle(){
    if(working && --left<=0){execute(*working);working.reset();}
    if(!working && request){
      working=request;request.reset();
      left=(*working)[9]==0x10 && (*working)[10]==0x10?saveCycles:latency;
    }
    if(!full && !replies.empty()){full=replies.front();replies.pop_front();}
  }
};
// A success tells what the drive holds, whatever it was late with, and no loss ends its mailbox.
void drives(){
  using Kind=MailboxRequest::Kind;using Loss=Drive::Loss;
  constexpr auto kCycle=std::chrono::milliseconds(2);
  constexpr uint16_t kP=0x34c6;
  for(auto counter : {Drive::Counter::Copied, Drive::Counter::Own})
  for(bool emergencies : {false, true})
  for(int latency : {0, 3, 45, 200, 360, 800})  // 340 cycles are the 700 ms, about
  for(int percent : {0, 2, 10, 40}){
    Drive wire;wire.counter=counter;wire.emergencies=emergencies;wire.latency=latency;
    AsyncMailbox box(wire);box.enable(1);
    std::mt19937 rng(latency*100+percent);
    const auto chance=[&](int of100){return int(rng()%100)<of100;};
    auto now=AsyncMailbox::Clock::now()-std::chrono::hours(9); // no request is stale to it
    int answered=0;
    const auto run=[&](MailboxRequest::Ptr r){
      for(int i=0;i<2000 && r->status==MailboxStatus::Pending;++i){
        wire.loss=chance(percent)?Loss(1+rng()%3):Loss::None;
        now+=kCycle;box.tick(now);wire.cycle();
      }
      assert(r->status!=MailboxStatus::Pending);
      answered+=r->status==MailboxStatus::Success;
      return r->status.load();
    };
    constexpr int kRequests=600;
    for(int i=0;i<kRequests;++i){
      const uint32_t value=1+rng()%5;const uint8_t sub=1+rng()%2;
      const int before=wire.executed;
      const bool write=chance(60);
      auto r=box.submit(write?Kind::Write:Kind::Read,1,kP,sub,4,value);
      if(latency<=3)assert(r->status==MailboxStatus::Pending); // its mailbox has not ended
      if(run(r)!=MailboxStatus::Success)continue;
      const uint32_t held=wire.objects[std::pair(kP,sub)];
      if(write)assert(wire.executed>before && held==value);
      else assert(r->value==held);
    }
    if(percent==0)assert(latency<=200?answered>=kRequests-1:answered==0); // the first may end NotSent
    if(latency<=3 && percent==10)assert(answered>kRequests/4);
  }
}
// The drive answers a save once it is done, and nothing before.
void saving(){
  using Kind=MailboxRequest::Kind;
  constexpr auto kCycle=std::chrono::milliseconds(2);
  for(int cycles : {500, 1000, 1000000}){ // 1 s, 2 s, for ever
    Drive wire;AsyncMailbox box(wire);box.enable(1);wire.saveCycles=cycles;
    auto now=AsyncMailbox::Clock::now()-std::chrono::hours(9);const auto start=now;
    const auto run=[&](MailboxRequest::Ptr r){
      for(int i=0;i<2000 && r->status==MailboxStatus::Pending;++i){now+=kCycle;box.tick(now);wire.cycle();}
      return r->status.load();
    };
    assert(run(box.submit(Kind::Write,1,0x1010,1,4,0x65766173))==MailboxStatus::Busy);
    MailboxStatus status;
    // NotSent: the save was over, with too little time left for the write itself.
    do status=run(box.submit(Kind::Write,1,0x34c6,1,4,0));
    while((status==MailboxStatus::Busy || status==MailboxStatus::NotSent) && now-start<std::chrono::seconds(5));
    if(cycles<1000000){
      assert(status==MailboxStatus::Success && now-start>=cycles*kCycle);
      wire.mute=true; // the save is over: this silence is the drive's own
      assert(run(box.submit(Kind::Write,1,0x34c6,1,4,0))==MailboxStatus::Timeout && now-start<AsyncMailbox::kLongestSave);
      continue;
    }
    assert(status==MailboxStatus::Timeout && now-start>=AsyncMailbox::kLongestSave);
  }
}
// A write from before OP that the drive still works on, and a reply of the other kind.
void leftovers(){
  using Kind=MailboxRequest::Kind;
  const auto message=[](uint8_t service,uint8_t command,uint8_t value){
    return Drive::Message{10,0,0,0,0,3,0,service,command,0xc6,0x34,1,value,0,0,0};
  };
  Drive wire;AsyncMailbox box(wire);
  auto now=AsyncMailbox::Clock::now()-std::chrono::hours(9);
  const auto cycle=[&]{now+=std::chrono::milliseconds(2);box.tick(now);wire.cycle();};
  wire.working=message(0x20,0x23,5);wire.left=8;wire.latency=5;
  box.enable(1);
  auto write=box.submit(Kind::Write,1,0x34c6,1,4,6);
  while(write->status==MailboxStatus::Pending)cycle();
  assert(write->status==MailboxStatus::Success && wire.objects[std::pair(0x34c6,1)]==6);
  auto read=box.submit(Kind::Read,1,0x34c6,1,4);
  while(!wire.working)cycle();
  wire.replies.push_back(message(0x30,0x60,0));
  while(read->status==MailboxStatus::Pending)cycle();
  assert(read->status==MailboxStatus::Success && read->value==6);
}

#endif
