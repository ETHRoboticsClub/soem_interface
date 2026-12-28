#include <soem_interface_rsl/AsyncMailbox.hpp>
#include <cassert>
#include <cstring>
#include <map>
using namespace soem_interface_rsl;
struct Wire : MailboxTransport {
  bool flight=false, frozen=false, pending=false, unrelated=false, badSize=false, abort=false, badWkc=false, counting=false;
  int answering=0;
  int refuseAt=-1;       // the send with this number fails
  bool holdsReplies=true; // a datagram can be given up
  int abandoned=0;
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
    if(frozen)return -1;
    flight=false;
    if(counting){counting=false;return answering;}
    if(badWkc)return 0;
    std::fill_n(data,size,0);
    if(reg==0x080d)data[0]=pending?8:0;
    else if(reg==0x1000){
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
  void cancel() override {flight=counting=false;}
  bool abandon() override {if(holdsReplies){++abandoned;cancel();}return holdsReplies;}
};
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
int main(){lifecycle();replies();}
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
  auto missing=box.submit(MailboxRequest::Kind::Write,1,0x34c6,1,4,99);
  while(!wire.pending)box.tick();
  wire.frozen=true;
  int pdoCycles=0;for(int i=0;i<200;++i){box.tick();++pdoCycles;}
  assert(pdoCycles==200 && missing->status==MailboxStatus::Pending);
  box.tick(AsyncMailbox::Clock::now()+std::chrono::seconds(1));
  assert(missing->status==MailboxStatus::Timeout && !wire.flight);
  auto unsafeRetry=box.submit(MailboxRequest::Kind::Write,1,0x34c6,1,4,100);
  assert(unsafeRetry->status==MailboxStatus::Unavailable);
  wire.frozen=false;wire.pending=false;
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
  // next datagram goes out in that update; what changes the slave waits for kTimeout.
  using Kind=MailboxRequest::Kind;
  for(auto kind : {Kind::Register, Kind::Count, Kind::RegisterWrite, Kind::Read, Kind::Write}){
    wire.frozen=true;
    const bool repeatable=kind==Kind::Register || kind==Kind::Count;
    const int abandoned=wire.abandoned;
    auto lost=box.submit(kind,kind==Kind::Count?0:1,0x0130,0,2);
    assert(lost->status==MailboxStatus::Pending);
    box.tick();
    for(int i=1;i<AsyncMailbox::kReplyCycles;++i){box.tick();assert(lost->status==MailboxStatus::Pending);}
    auto next=box.submit(Kind::Register,2,0x0130,0,6);
    const int submissions=wire.submissions;box.tick();
    assert(lost->status==(repeatable?MailboxStatus::Timeout:MailboxStatus::Pending));
    assert(wire.submissions-submissions==(repeatable?1:0) && wire.abandoned-abandoned==(repeatable?1:0));
    for(int i=0;i<200 && !repeatable;++i){box.tick();assert(lost->status==MailboxStatus::Pending);}
    box.tick(AsyncMailbox::Clock::now()+std::chrono::seconds(1));
    assert(lost->status==MailboxStatus::Timeout);
    box.disable();wire.frozen=false;box.enable(2);
  }
  // One that cannot be given up now is waited for, and its own reply still counts.
  wire.frozen=true;wire.holdsReplies=false;
  auto kept=box.submit(Kind::Register,2,0x0130,0,6);
  for(int i=0;i<100;++i){box.tick();assert(kept->status==MailboxStatus::Pending && wire.flight);}
  wire.frozen=false;box.tick();assert(kept->status==MailboxStatus::Success);
  wire.holdsReplies=true;
  // A send that fails says so, and leaves the slave's mailbox usable. Once an SDO's request is
  // out, its outcome is unknown and the mailbox is not.
  for(auto kind : {Kind::Register, Kind::Count, Kind::RegisterWrite, Kind::Read}){
    wire.refuseAt=wire.submissions;
    auto unsent=box.submit(kind,kind==Kind::Count?0:2,0x0130,0,2);box.tick();
    assert(unsent->status==MailboxStatus::NotSent && !wire.flight);
  }
  auto usable=box.submit(Kind::Read,2,0x603f,0,2);
  wire.refuseAt=wire.submissions+3; // SM1 check, SM0 check, request, SM1 check
  drive(box,wire,usable);assert(usable->status==MailboxStatus::TransportError);
  assert(box.submit(Kind::Read,2,0x603f,0,2)->status==MailboxStatus::Unavailable);
  box.disable();
}

#endif
