#include <soem_interface_rsl/AsyncMailbox.hpp>
#include <cassert>
#include <cstring>
#include <map>
using namespace soem_interface_rsl;
// What becomes of a datagram: the slave refuses it (WKC 0), or its frame is lost before or after
// the slave.
enum class Fate { Answered, Refused, LostBefore, LostAfter };
struct Wire : MailboxTransport {
  bool flight=false, frozen=false, pending=false, unrelated=false, badSize=false, abort=false, badWkc=false, counting=false;
  int answering=0;
  uint16_t reg=0, size=0, object=0; uint8_t sub=0, count=0;
  bool write=false, upload=false;
  int polls=0, submissions=0;
  uint32_t value=0;
  uint16_t alControl=0, n2=0;
  std::array<uint8_t,1486> tx{};
  std::map<std::pair<uint16_t,uint8_t>,uint32_t> objects;
  // The fate of the datagram to `failReg` after `failAfter` more of them.
  Fate fate=Fate::Answered;uint16_t failReg=0;int failAfter=0;
  bool gone=false,refuseStart=false,repeats=true,replied=false;
  int requests=0;               // mailbox requests the slave took
  uint8_t activation=1,pdi=0;   // SM1's: bit 1 is the repeat request, and its acknowledge
  MailboxEndpoint endpoint(uint16_t) const override {return {0x1000,128,0x1100,128};}
  uint8_t nextCounter(uint16_t) override {count=count%7+1;return count;}
  bool start(uint16_t, uint16_t r, bool w, const uint8_t* data,uint16_t n) override {
    assert(!flight);if(refuseStart){refuseStart=false;return false;}
    flight=true;reg=r;write=w;size=n;std::copy_n(data,n,tx.begin());n2=n;++submissions;return true;
  }
  bool startCount(uint16_t r) override {
    assert(!flight);flight=true;counting=true;reg=r;++submissions;return true;
  }
  int poll(uint8_t* data) override {
    ++polls;
    assert(flight);
    if(frozen||gone)return -1;
    if(fate!=Fate::Answered && reg==failReg && failAfter--==0){
      const Fate now=fate;fate=Fate::Answered;
      if(now==Fate::Refused){flight=false;return 0;}
      std::array<uint8_t,1486> unseen;
      if(now==Fate::LostAfter)serve(unseen.data());
      gone=true;return -1;
    }
    flight=false;
    if(counting){counting=false;return answering;}
    if(badWkc)return 0;
    return serve(data);
  }
  int serve(uint8_t* data) {
    std::fill_n(data,size,0);
    if(reg==0x080d && write){
      assert(size==2 && (tx[1]&1)); // the mailbox stays enabled
      if(repeats && ((tx[1]^activation)&2)){pdi^=2;pending=pending||replied;}
      activation=tx[1];
    }else if(reg==0x080d){data[0]=pending?8:0;if(size>1)data[1]=activation;}
    else if(reg==0x080f)data[0]=pdi;
    else if(reg==0x1000){
      if(pending)return 0;
      ++requests;replied=false;
      assert(write && tx[0]==10 && tx[5]==(3|(count<<4)) && tx[7]==0x20);
      object=tx[9]|(uint16_t(tx[10])<<8);sub=tx[11];upload=tx[8]==0x40;
      if(!upload){
        assert((tx[8]&0xf3)==0x23);
        unsigned n=4-((tx[8]>>2)&3);value=0;
        for(unsigned i=0;i<n;++i)value|=uint32_t(tx[12+i])<<(8*i);
        if(!abort)objects[{object,sub}]=value;
      }
      pending=true;
    }else if(reg==0x1100){
      if(!pending)return 0;
      pending=false;replied=true;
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
  void cancel() override {flight=gone=false;}
};
void drive(AsyncMailbox& box, Wire& wire, MailboxRequest::Ptr request){
  for(int i=0;i<200 && request->status==MailboxStatus::Pending;++i){
    int polls=wire.polls,submissions=wire.submissions;box.tick();
    assert(wire.polls-polls<=1 && wire.submissions-submissions<=1);
  }
  assert(request->status!=MailboxStatus::Pending);
}
#ifndef MAILBOX_TEST_NO_MAIN
// A mailbox ticked every 2 ms of its own clock.
struct Cycles {
  Wire wire;AsyncMailbox box{wire};AsyncMailbox::Clock::time_point now{std::chrono::hours(1)};
  Cycles(){box.enable(2);}
  int run(const MailboxRequest::Ptr& request){
    int ticks=0;
    for(;request->status==MailboxStatus::Pending;++ticks){
      assert(ticks<500);
      const int polls=wire.polls,submissions=wire.submissions;
      box.tick(now);now+=std::chrono::milliseconds(2);
      assert(wire.polls-polls<=1 && wire.submissions-submissions<=1);
    }
    return ticks;
  }
  MailboxStatus set(uint32_t value,uint16_t slave=1){
    auto request=box.submit(MailboxRequest::Kind::Write,slave,0x34c6,1,4,value);run(request);return request->status;
  }
  MailboxRequest::Ptr get(uint16_t slave=1){
    auto request=box.submit(MailboxRequest::Kind::Read,slave,0x34c6,1,4);run(request);return request;
  }
  uint32_t object(){return wire.objects[{0x34c6,1}];}
};
void aLostDatagramEndsNoTransfer(){
  constexpr uint16_t kSm0Status=0x0805,kSm1Status=0x080d,kRequest=0x1000,kReply=0x1100;
  struct Case{uint16_t reg;int after;};
  for(const Case c : {Case{kSm1Status,0},Case{kSm0Status,0},Case{kSm1Status,1},Case{kReply,0}})
    for(const Fate fate : {Fate::Refused,Fate::LostBefore,Fate::LostAfter}){
      Cycles bus;bus.wire.failReg=c.reg;bus.wire.failAfter=c.after;bus.wire.fate=fate;
      assert(bus.set(5)==MailboxStatus::Success && bus.object()==5 && bus.wire.requests==1);
      assert(bus.wire.fate==Fate::Answered);
      assert(bus.set(6)==MailboxStatus::Success && bus.object()==6);
    }
  // The repeat request is lost as well as the reply.
  {
    Cycles bus;bus.wire.failReg=kReply;bus.wire.fate=Fate::LostAfter;
    auto write=bus.box.submit(MailboxRequest::Kind::Write,1,0x34c6,1,4,5);
    while(bus.wire.fate!=Fate::Answered){bus.box.tick(bus.now);bus.now+=std::chrono::milliseconds(2);}
    bus.wire.failReg=kSm1Status;bus.wire.failAfter=1;bus.wire.fate=Fate::LostAfter;
    bus.run(write);assert(write->status==MailboxStatus::Success && bus.wire.requests==1);
    assert(bus.wire.fate==Fate::Answered);
  }
  // The request is sent again only when the slave refused it, and with the same counter.
  for(const Fate fate : {Fate::Refused,Fate::LostAfter}){
    Cycles bus;bus.wire.failReg=kRequest;bus.wire.fate=fate;
    assert(bus.set(5)==MailboxStatus::Success && bus.object()==5);
    assert(bus.wire.requests==1 && bus.wire.count==1);
  }
  // A frame the network stack did not take was never sent.
  {
    Cycles bus;bus.wire.refuseStart=true;
    assert(bus.set(5)==MailboxStatus::Success && bus.wire.requests==1);
  }
  // Register reads and counts too.
  {
    Cycles bus;bus.wire.failReg=0x0130;bus.wire.fate=Fate::LostBefore;
    auto al=bus.box.submit(MailboxRequest::Kind::Register,1,0x0130,0,6);
    bus.run(al);assert(al->status==MailboxStatus::Success && al->registers[0]==0x14);
    bus.wire.answering=2;bus.wire.failReg=0;bus.wire.fate=Fate::LostBefore;
    auto count=bus.box.submit(MailboxRequest::Kind::Count,0,0x0000,0,2);
    bus.run(count);assert(count->status==MailboxStatus::Success && count->value==2);
  }
}
void anUnknownOutcomeHoldsWritesUntilAReadIsAnswered(){
  // The request is lost before the slave, or its reply is and the slave cannot repeat it.
  for(const uint16_t reg : {0x1000,0x1100}){
    Cycles bus;bus.wire.repeats=false;bus.wire.failReg=reg;
    bus.wire.fate=reg==0x1000?Fate::LostBefore:Fate::LostAfter;
    assert(bus.set(5)==MailboxStatus::Timeout && bus.wire.requests==(reg==0x1000?0:1));
    assert(bus.set(6)==MailboxStatus::Unavailable && bus.set(6,2)==MailboxStatus::Success);
    // A read without a valid answer proves nothing.
    bus.wire.badWkc=true;assert(bus.get()->status==MailboxStatus::TransportError);bus.wire.badWkc=false;
    bus.wire.badSize=true;assert(bus.get()->status==MailboxStatus::Invalid);bus.wire.badSize=false;
    assert(bus.set(7)==MailboxStatus::Unavailable);
    assert(bus.get()->status==MailboxStatus::Success);
    assert(bus.set(8)==MailboxStatus::Success && bus.object()==8);
  }
}
void aSlaveOffTheBusDoesNotHoldTheQueue(){
  Cycles bus;bus.wire.badWkc=true;
  // For an ESC register no answer is the answer.
  auto al=bus.box.submit(MailboxRequest::Kind::Register,1,0x0130,0,6);
  assert(bus.run(al)==2 && al->status==MailboxStatus::TransportError);
  const auto begin=bus.now;
  assert(bus.set(5)==MailboxStatus::TransportError && bus.now-begin<AsyncMailbox::kTimeout/10);
  // Nothing was sent, so its outcome is known.
  bus.wire.badWkc=false;assert(bus.set(5)==MailboxStatus::Success);
  // Gone with the request, its outcome is not.
  auto write=bus.box.submit(MailboxRequest::Kind::Write,1,0x34c6,1,4,6);
  while(bus.wire.requests<2){bus.box.tick(bus.now);bus.now+=std::chrono::milliseconds(2);}
  bus.wire.badWkc=true;bus.run(write);assert(write->status==MailboxStatus::TransportError);
  bus.wire.badWkc=false;assert(bus.set(7)==MailboxStatus::Unavailable);
}
int main(){
  Wire wire;AsyncMailbox box(wire);box.enable(2);
  auto write=box.submit(MailboxRequest::Kind::Write,1,0x34c6,1,4,0x12345678);
  drive(box,wire,write);assert(write->status==MailboxStatus::Success);
  auto read=box.submit(MailboxRequest::Kind::Read,1,0x34c6,1,4);
  wire.unrelated=true;drive(box,wire,read);assert(read->status==MailboxStatus::Success && read->value==0x12345678);
  // An expedited SDO is five datagrams (SM1 drain check, SM0 check, request,
  // SM1 reply check, reply); a slave that answers at once costs one cyclic
  // update per datagram, and a queued transaction starts in the update the
  // previous one completes.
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
  auto missing=box.submit(MailboxRequest::Kind::Write,1,0x34c6,1,4,99);
  while(!wire.pending)box.tick();
  wire.frozen=true;
  int pdoCycles=0;for(int i=0;i<200;++i){box.tick();++pdoCycles;}
  assert(pdoCycles==200 && missing->status==MailboxStatus::Pending);
  box.tick(AsyncMailbox::Clock::now()+std::chrono::seconds(1));
  assert(missing->status==MailboxStatus::Timeout && !wire.flight);
  // Only writes are held back.
  auto unsafeRetry=box.submit(MailboxRequest::Kind::Write,1,0x34c6,1,4,100);
  assert(unsafeRetry->status==MailboxStatus::Unavailable);
  wire.frozen=false;wire.pending=false;
  auto other=box.submit(MailboxRequest::Kind::Read,2,0x603f,0,2);
  drive(box,wire,other);assert(other->status==MailboxStatus::Success);
  // A transaction's timeout is its own: a slave that never answers costs the ones queued
  // behind it the wait, not their transfer.
  {
    Wire shared;AsyncMailbox chain(shared);chain.enable(2);
    const auto begin=AsyncMailbox::Clock::now();
    auto silent=chain.submit(MailboxRequest::Kind::Write,1,0x34c6,1,4,7);
    auto waiting=chain.submit(MailboxRequest::Kind::Write,2,0x34c6,1,4,8);
    while(!shared.pending)chain.tick(begin);
    shared.pending=false;
    const auto later=AsyncMailbox::Clock::now()+AsyncMailbox::kTimeout;
    chain.tick(later);
    assert(silent->status==MailboxStatus::Timeout);
    for(int i=0;i<200 && waiting->status==MailboxStatus::Pending;++i)chain.tick(later);
    assert(waiting->status==MailboxStatus::Success);
    // One whose submitter gave up while it was queued is not sent late.
    const auto taken=shared.objects;
    auto left=chain.submit(MailboxRequest::Kind::Write,2,0x34c6,1,4,9);
    left->abandoned=true;
    for(int i=0;i<200 && left->status==MailboxStatus::Pending;++i)chain.tick(later);
    assert(left->status==MailboxStatus::Cancelled && shared.objects==taken);
  }
  box.disable();assert(box.submit(MailboxRequest::Kind::Read,2,0x603f,0,2)->status==MailboxStatus::Unavailable);
  box.enable(2);auto cancelled=box.submit(MailboxRequest::Kind::Read,2,0x603f,0,2);box.tick();box.disable();
  assert(cancelled->status==MailboxStatus::Cancelled && !wire.flight);
  box.enable(2);assert(box.submit(MailboxRequest::Kind::Write,1,0x603f,0,2)->status==MailboxStatus::Unavailable);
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
  box.disable();
  aLostDatagramEndsNoTransfer();
  anUnknownOutcomeHoldsWritesUntilAReadIsAnswered();
  aSlaveOffTheBusDoesNotHoldTheQueue();
}

#endif
