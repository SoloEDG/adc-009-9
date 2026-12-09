#include "scheduler.hpp"
#include <cassert>
#include <chrono>
#include <iostream>
#include <thread>

using namespace std::chrono_literals;
void submitEventually(TaskScheduler& scheduler,int id){
 auto deadline=std::chrono::steady_clock::now()+30s;
 for(;;){
  auto result=scheduler.submit(id);
  if(result==SubmitResult::accepted||result==SubmitResult::terminal)return;
  assert(result==SubmitResult::backpressure||result==SubmitResult::dependencyPending);
  assert(std::chrono::steady_clock::now()<deadline);
  std::this_thread::yield();
 }
}
void checkValues(const std::vector<TaskSpec>& specs,const std::vector<TaskResult>& actual){
 assert(specs.size()==actual.size());std::vector<uint64_t> reference(specs.size());
 for(size_t i=0;i<specs.size();++i){
  if(actual[i].state!=TaskState::completed)continue;
  uint64_t input=i;
  for(auto parent:specs[i].parents){assert(actual[parent].state==TaskState::completed);input^=reference[parent];}
  reference[i]=taskPayload(input,specs[i].work);
  assert(actual[i].value==reference[i]);
 }
}
int main(){
 {
  std::vector<TaskSpec> graph={{{},8},{{},8},{{0,1},8},{{2},8}};
  TaskScheduler s(graph,4,4);
  assert(s.submit(2)==SubmitResult::dependencyPending);
  assert(s.submit(0)==SubmitResult::accepted);
  assert(s.submit(1)==SubmitResult::accepted);
  assert(s.submit(2)==SubmitResult::accepted);
  assert(s.submit(3)==SubmitResult::accepted);
  s.start();s.close();s.join();auto result=s.results();
  for(auto& task:result)assert(task.state==TaskState::completed);
  checkValues(graph,result);
 }
 {
  std::vector<TaskSpec> graph={{{},0},{{},0},{{0,1},0}};
  TaskScheduler s(graph,2,3);
  assert(s.submit(0)==SubmitResult::accepted);
  assert(s.submit(1)==SubmitResult::accepted);
  assert(s.submit(2)==SubmitResult::accepted);
  s.cancel(0);s.start();s.close();s.join();auto r=s.results();
  assert(r[0].state==TaskState::cancelled);
  assert(r[1].state==TaskState::completed);
  assert(r[2].state==TaskState::cancelled);
  checkValues(graph,r);
 }
 {
  std::vector<TaskSpec> graph={{{},0},{{},0}};
  TaskScheduler s(graph,2,1);
  assert(s.submit(0)==SubmitResult::accepted);
  assert(s.submit(1)==SubmitResult::backpressure);
  s.start();s.close();s.join();auto r=s.results();
  assert(r[0].state==TaskState::completed&&r[1].state==TaskState::rejected);
  assert(s.submit(1)==SubmitResult::closed);
 }
 {
  TaskScheduler s({},4,8);s.start();s.close();s.join();assert(s.results().empty());
 }
 {
  TaskSpec root{{},5000000};TaskSpec child{{0},1};
  std::vector<TaskSpec> graph={root,child};
  TaskScheduler s(graph,2,2);assert(s.submit(0)==SubmitResult::accepted);
  assert(s.submit(1)==SubmitResult::accepted);s.start();
  auto deadline=std::chrono::steady_clock::now()+30s;
  while(s.results()[0].state!=TaskState::running){assert(std::chrono::steady_clock::now()<deadline);std::this_thread::yield();}
  s.cancel(0);s.close();s.join();auto r=s.results();
  assert(r[0].state==TaskState::completed&&r[1].state==TaskState::cancelled);
  checkValues(graph,r);
 }
 for(int shape=0;shape<2;++shape){
  constexpr int n=10000;
  std::vector<TaskSpec> graph(n);
  for(int i=0;i<n;++i){graph[i].work=7;if(shape&&i)graph[i].parents.push_back((i-1)/2);}
  TaskScheduler s(graph,4,128);s.start();std::vector<std::thread> producers;
  for(int p=0;p<4;++p)producers.emplace_back([&,p]{for(int id=p;id<n;id+=4)submitEventually(s,id);});
  for(auto& t:producers)t.join();
  s.close();s.join();auto result=s.results();
  for(auto& task:result)assert(task.state==TaskState::completed);
  checkValues(graph,result);
  std::cout<<"shape="<<(shape?"tree":"independent")<<" tasks="<<n<<" workers=4 capacity=128 steals="<<s.stealCount()<<" PASS\n";
 }
 bool bad=false;try{TaskScheduler s({{{1},0},{{},0}},2,4);}catch(const std::invalid_argument&){bad=true;}assert(bad);

 // --- Reference-counted result lifetime protocol ---
 constexpr size_t BODY=512;
 {
  // Chain: each result has exactly one consumer, so the live set stays flat
  // regardless of total task count; each body is retired once the next task ends.
  constexpr int n=2000;
  std::vector<TaskSpec> graph(n);
  for(int i=0;i<n;++i){graph[i].work=1;if(i)graph[i].parents.push_back(i-1);}
  TaskScheduler release(graph,4,64,BODY,false);
  TaskScheduler retain(graph,4,64,BODY,true);
  for(auto* s:{&release,&retain}){
   s->start();
   for(int id=0;id<n;++id)submitEventually(*s,id);
   s->close();s->join();
   auto r=s->results();checkValues(graph,r);
   uint64_t failures=0;
   s->verifyResidentPayloads(failures);
   assert(failures==0&&s->payloadIntegrityFailures()==0);
  }
  assert(release.peakLivePayloads()<size_t(n));
  assert(release.peakLivePayloadBytes()<=release.peakLivePayloads()*BODY);
  assert(retain.peakLivePayloads()==size_t(n));
  assert(release.poolSlotCount()<size_t(n));
  assert(retain.poolSlotCount()==size_t(n));
  assert(release.residentPayloadCount()<=1);
  assert(retain.residentPayloadCount()==size_t(n));
  assert(release.retiredPayloadCount()==size_t(n)-release.residentPayloadCount());
  assert(retain.retiredPayloadCount()==0&&retain.releasedByteCount()==0);
  std::cout<<"chain lifetime: peakLive="<<release.peakLivePayloads()
   <<" retainPeak="<<retain.peakLivePayloads()<<" retired="<<release.retiredPayloadCount()<<" PASS\n";
 }
 {
  // High fan-out: the root body must survive until ALL parallel successors end;
  // leaf bodies (no consumers) retire immediately on completion. Long leaves make
  // the overlap window deterministic instead of racing a short running state.
  constexpr int leaves=256;
  std::vector<TaskSpec> graph;
  graph.push_back({{},1});
  for(int i=0;i<leaves;++i)graph.push_back({{0},3000000});
  int n=int(graph.size());
  TaskScheduler s(graph,8,128,BODY,false);
  s.start();
  // A separate producer keeps draining backpressure while the main thread
  // observes the root's survival boundary.
  std::thread producer([&]{
   submitEventually(s,0);
   for(int i=1;i<n;++i)submitEventually(s,i);
  });
  auto deadline=std::chrono::steady_clock::now()+30s;
  // The root finishes far earlier than its long leaves; once completed it must
  // stay resident because 256 successors still owe a consumer reference.
  while(s.results()[0].state!=TaskState::completed){assert(std::chrono::steady_clock::now()<deadline);std::this_thread::yield();}
  int liveSuccessors=0;
  for(int i=1;i<n;++i){auto st=s.results()[i].state;if(st==TaskState::blocked||st==TaskState::ready||st==TaskState::running)++liveSuccessors;}
  assert(liveSuccessors>0);
  assert(!s.payloadRetired(0));
  producer.join();
  s.close();s.join();
  assert(s.payloadRetired(0));
  auto r=s.results();checkValues(graph,r);
  assert(s.peakLivePayloads()>=1);
  assert(s.peakLivePayloads()<=size_t(n));
  assert(s.retiredPayloadCount()==size_t(n)-s.residentPayloadCount());
  uint64_t failures=0;s.verifyResidentPayloads(failures);assert(failures==0);
  std::cout<<"fanout lifetime: root survived "<<leaves<<" parallel consumers, peakLive="
   <<s.peakLivePayloads()<<" PASS\n";
 }
 {
  // Cancelling a successor must release its parent reference: with every
  // successor pre-cancelled, the completed root body retires even though the
  // successors never ran and never read the body.
  std::vector<TaskSpec> graph={{{},1000000},{{0},0},{{0},0},{{0},0}};
  TaskScheduler s(graph,4,8,BODY,false);
  s.start();
  s.cancel(1);s.cancel(2);s.cancel(3);
  submitEventually(s,0);
  s.close();s.join();
  auto r=s.results();
  assert(r[0].state==TaskState::completed);
  for(int i=1;i<4;++i)assert(r[i].state==TaskState::cancelled);
  // Every successor was cancelled before it could run: their references were
  // released at cancellation time, so the root body retires immediately even
  // though no successor ever read it.
  assert(s.payloadRetired(0));
  assert(s.residentPayloadCount()==0);
  assert(s.payloadIntegrityFailures()==0);
  std::cout<<"cancel survival boundary: root retired after successors cancelled PASS\n";
 }
 {
  // Partial fan-out cancellation: body survives while any consumer is alive and
  // retires exactly when the last running successor completes.
  std::vector<TaskSpec> graph={{{},1000000},{{0},500000},{{0},500000},{{0},500000},{{0},500000}};
  TaskScheduler s(graph,4,8,BODY,false);
  s.start();
  submitEventually(s,0);
  for(int i=1;i<5;++i)submitEventually(s,i);
  s.cancel(2);s.cancel(4);
  auto deadline=std::chrono::steady_clock::now()+30s;
  while(s.results()[0].state!=TaskState::completed){assert(std::chrono::steady_clock::now()<deadline);std::this_thread::yield();}
  // Tasks 1 and 3 are still live consumers (blocked/ready/running), so the
  // root body cannot have been retired yet.
  int liveConsumers=0;
  for(int i: {1,3}){auto st=s.results()[i].state;if(st==TaskState::blocked||st==TaskState::ready||st==TaskState::running)++liveConsumers;}
  assert(liveConsumers>0);
  assert(!s.payloadRetired(0));
  s.close();s.join();
  assert(s.payloadRetired(0));
  auto r=s.results();
  assert(r[0].state==TaskState::completed&&r[1].state==TaskState::completed&&r[3].state==TaskState::completed);
  assert(r[2].state==TaskState::cancelled&&r[4].state==TaskState::cancelled);
  checkValues(graph,r);
  std::cout<<"partial cancel boundary: two cancellations still leave live consumers PASS\n";
 }
 {
  // Reused slots must not corrupt results: retired bodies recycle, and every
  // per-task digest still matches the serial reference under tight capacity.
  constexpr int n=3000;
  std::vector<TaskSpec> graph(n);
  for(int i=0;i<n;++i){graph[i].work=3;if(i)graph[i].parents.push_back(i-1);}
  TaskScheduler s(graph,4,16,256,false);s.start();
  std::vector<std::thread> producers;
  for(int p=0;p<4;++p)producers.emplace_back([&,p]{for(int id=p;id<n;id+=4)submitEventually(s,id);});
  for(auto& t:producers)t.join();
  s.close();s.join();
  checkValues(graph,s.results());
  assert(s.poolSlotCount()<size_t(n)&&s.retiredPayloadCount()>0);
  assert(s.payloadIntegrityFailures()==0);
  uint64_t failures=0;s.verifyResidentPayloads(failures);assert(failures==0);
  std::cout<<"slot reuse under tight capacity: slots="<<s.poolSlotCount()
   <<" retired="<<s.retiredPayloadCount()<<" PASS\n";
 }
 {
  // Zero-width results keep the legacy accounting: nothing can be retired.
  constexpr int n=500;
  std::vector<TaskSpec> graph(n);
  for(int i=0;i<n;++i){graph[i].work=1;if(i)graph[i].parents.push_back(i-1);}
  TaskScheduler s(graph,2,32);s.start();
  for(int id=0;id<n;++id)submitEventually(s,id);
  s.close();s.join();
  checkValues(graph,s.results());
  assert(s.peakLivePayloads()==0&&s.retiredPayloadCount()==0&&s.poolSlotCount()==0);
  for(auto& r:s.results())assert(!r.retired);
  std::cout<<"zero-width result compatibility PASS\n";
 }
 std::cout<<"dependency/cancel/capacity/close/contention/lifetime/reference: PASS\n";
}
