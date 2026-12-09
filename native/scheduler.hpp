#pragma once
#include "queue.hpp"
#include <algorithm>
#include <bit>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstring>
#include <deque>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <vector>

struct TaskSpec {
 std::vector<int> parents;
 unsigned work=0;
};
enum class TaskState { pending, blocked, ready, running, completed, cancelled, rejected };
enum class SubmitResult { accepted, backpressure, dependencyPending, terminal, closed };
struct TaskResult {
 TaskState state=TaskState::pending;
 uint64_t value=0;
 uint64_t readyToClaimNs=0;
 int worker=-1;
 bool retired=false;
};
inline const char* stateName(TaskState s){
 switch(s){case TaskState::pending:return "pending";case TaskState::blocked:return "blocked";
 case TaskState::ready:return "ready";case TaskState::running:return "running";
 case TaskState::completed:return "completed";case TaskState::cancelled:return "cancelled";
 case TaskState::rejected:return "rejected";}return "invalid";
}
inline uint64_t taskPayload(uint64_t x,unsigned work){
 for(unsigned i=0;i<work;++i)x=(x^(x>>13))*0x9e3779b97f4a7c15ULL+17;
 return x;
}
// Deterministic, reproducible wide result body derived from the compact digest.
// The body never carries new information: foldPayload(fillPayload(v)) == v,
// so a released/reused buffer can be integrity-checked against the retained
// digest. The digest seeds the word stream but is not mixed into the fold,
// which makes the self-consistency identity exact including tail bytes.
inline uint64_t payloadStep(uint64_t x){x+=0x9e3779b97f4a7c15ULL;x=(x^(x>>30))*0xbf58476d1ce4e5b9ULL;x=(x^(x>>27))*0x94d049bb133111ebULL;return x^(x>>31);}
inline void fillPayload(unsigned char* p,size_t bytes,uint64_t value){
 uint64_t x=value;
 size_t full=bytes/8;
 for(size_t i=0;i<full;++i){x=payloadStep(x);std::memcpy(p+i*8,&x,8);}
 unsigned char* tail=p+full*8;
 for(size_t i=full*8;i<bytes;++i){x=payloadStep(x);tail[i-full*8]=static_cast<unsigned char>(x>>24);}
}
inline uint64_t foldPayload(const unsigned char* p,size_t bytes){
 uint64_t h=0;
 size_t full=bytes/8;
 for(size_t i=0;i<full;++i){
  uint64_t w;std::memcpy(&w,p+i*8,8);
  // Rotation is position-sensitive, so reordering or reusing a word changes
  // the digest; addition is non-involutive unlike xor.
  h=std::rotl(h,17)+w+0x9e3779b97f4a7c15ULL;
 }
 const unsigned char* tail=p+full*8;
 uint64_t tw=0;
 for(size_t i=0,off=full*8;off<bytes;++off,++i){tw|=uint64_t(tail[i])<<(i*8);}
 return std::rotl(h,13)+tw;
}
// Static DAG executor with reference-counted result lifetimes.
//
// A completed task's wide result body stays resident only while at least one
// actual successor consumer is still alive. The compact digest (value, state,
// worker, latency) is retained for every task until the graph is destroyed, so
// final per-task reports and serial-reference checks remain available after the
// body is retired. Parallel successors each hold one reference; the body is
// reused only after the last consumer reaches a terminal state. Cancelling a
// successor releases its reference and therefore moves the parent's survival
// boundary earlier.
class TaskScheduler {
 using Clock=std::chrono::steady_clock;
 static constexpr uint32_t NO_SLOT=UINT32_MAX;
 struct Entry {
  TaskResult result;
  int remaining=0;          // uncompleted parents at submit time
  int consumers=0;          // live successor consumers of this task's body
  bool accounted=false;     // terminal parent-reference commit, exactly once
  bool retired=false;       // wide body has left the active working set
  uint32_t slot=NO_SLOT;    // resident wide body slot (NO_SLOT when retired/zero-width)
  Clock::time_point readyAt{};
 };
 const std::vector<TaskSpec> specs;
 const size_t limit;
 const size_t resultBytes;
 const bool retainAll;
 std::vector<std::vector<int>> successors;
 std::vector<Entry> entries;
 std::vector<std::unique_ptr<WorkDeque>> local;
 std::vector<std::thread> workers;
 std::vector<size_t> completedByWorker;
 std::deque<int> ingress;
 mutable std::mutex mutex;
 std::condition_variable cv;
 size_t active=0,readyPhysical=0,running=0,steals=0;
 bool started=false,closed=false;
 // Reusable wide-body pool. All access is under mutex; the buffer itself is
 // filled by its owning worker before publication and folded before reuse.
 std::vector<std::vector<unsigned char>> pool;
 std::vector<unsigned char> slotUsed;
 std::vector<int32_t> nextFree;
 std::vector<int> slotOwner;
 int32_t freeHead=-1;
 size_t livePayloads=0,peakLivePayloadCount=0,peakLivePayloadByteTotal=0;
 size_t retiredPayloads=0,releasedBytes=0;
 uint64_t integrityFailures=0;
 double releaseChecksumSeconds=0;
 std::vector<int> retireQueue;
 // Reusable reference buffer for retirement folds; touched only while the
 // scheduler mutex is held, so no per-retirement heap allocation is needed.
 std::vector<unsigned char> foldScratch;
 // Reusable buffer for the post-join resident verification (const API).
 mutable std::vector<unsigned char> verifyScratch;

 void queueRetireLocked(int id){
  auto& e=entries[id];
  if(retainAll||e.retired||e.slot==NO_SLOT||e.result.state!=TaskState::completed)return;
  e.retired=true;
  retireQueue.push_back(id);
 }
 // A task reaches a terminal state exactly once; each of its parents loses one
 // live consumer. A completed parent with no consumers left retires its body.
 void markTerminalLocked(int id){
  auto& e=entries[id];
  if(e.accounted)return;
  e.accounted=true;
  for(int parent:specs[id].parents){
   auto& pe=entries[parent];
   if(--pe.consumers<0)throw std::logic_error("consumer count underflow");
   if(pe.result.state==TaskState::completed&&pe.consumers==0)queueRetireLocked(parent);
  }
 }
 uint32_t acquireSlotLocked(){
  if(resultBytes==0)return NO_SLOT;
  uint32_t slot;
  if(freeHead>=0){slot=static_cast<uint32_t>(freeHead);freeHead=nextFree[slot];}
  else{
   slot=static_cast<uint32_t>(pool.size());
   pool.emplace_back(resultBytes);
   slotUsed.push_back(1);
   nextFree.push_back(-1);
   slotOwner.push_back(-1);
  }
  slotUsed[slot]=1;
  slotOwner[slot]=-1;
  ++livePayloads;
  peakLivePayloadCount=std::max(peakLivePayloadCount,livePayloads);
  peakLivePayloadByteTotal=std::max(peakLivePayloadByteTotal,livePayloads*resultBytes);
  return slot;
 }
 void drainRetirements(){
  for(;;){
   int id;uint32_t slot;uint64_t want=0;
   {
    std::lock_guard lock(mutex);
    if(retireQueue.empty())return;
    id=retireQueue.back();retireQueue.pop_back();
    slot=entries[id].slot;entries[id].slot=NO_SLOT;
    if(slot!=NO_SLOT)slotOwner[slot]=-1;
    if(slot!=NO_SLOT&&resultBytes){
     if(foldScratch.size()!=resultBytes)foldScratch.assign(resultBytes,0);
     // Reference fold is fully computed under the lock into a scalar so the
     // shared scratch can be reused by the next retirement immediately.
     fillPayload(foldScratch.data(),resultBytes,entries[id].result.value);
     want=foldPayload(foldScratch.data(),resultBytes);
    }
   }
   // Expensive fold of the live buffer runs outside the global lock; the slot
   // stays marked used until recycling, so no other task observes this buffer.
   if(slot==NO_SLOT)continue;
   if(resultBytes){
    auto t0=Clock::now();
    uint64_t got=foldPayload(pool[slot].data(),resultBytes);
    releaseChecksumSeconds+=std::chrono::duration<double>(Clock::now()-t0).count();
    if(got!=want)++integrityFailures;
   }
   std::lock_guard lock(mutex);
   slotUsed[slot]=0;
   nextFree[slot]=freeHead;
   freeHead=static_cast<int32_t>(slot);
   --livePayloads;
   ++retiredPayloads;
   releasedBytes+=resultBytes;
  }
 }
 void cancelTreeLocked(int root){
  std::deque<int> visit{root};
  std::vector<unsigned char> seen(entries.size());
  while(!visit.empty()){
   int id=visit.front();visit.pop_front();
   if(seen[id]++)continue;
   auto& e=entries[id];
   if(e.result.state==TaskState::pending || e.result.state==TaskState::blocked){
    if(e.result.state==TaskState::blocked)--active;
    e.result.state=TaskState::cancelled;
    markTerminalLocked(id);
   }else if(e.result.state==TaskState::ready){
    // Physical queue entry remains until a worker drains the tombstone.
    e.result.state=TaskState::cancelled;
    markTerminalLocked(id);
   }
   for(int child:successors[id])visit.push_back(child);
  }
 }
 bool takeLocal(size_t worker,int& id,bool& stolen){
  uint64_t value=0;
  if(local[worker]->pop(value)){id=int(value);stolen=false;return true;}
  for(size_t step=1;step<local.size();++step){
   size_t other=(worker+step)%local.size();
   if(local[other]->steal(value)){id=int(value);stolen=true;return true;}
  }
  return false;
 }
 void work(size_t worker){
  for(;;){
   int id=-1;bool stolen=false;
   if(!takeLocal(worker,id,stolen)){
    std::unique_lock lock(mutex);
    if(!ingress.empty()){
     for(int i=0;i<16&&!ingress.empty();++i){
      int next=ingress.front();
      if(!local[worker]->push(uint64_t(next)))break;
      ingress.pop_front();
     }
     lock.unlock();cv.notify_all();continue;
    }
    if(closed&&readyPhysical==0&&running==0)break;
    cv.wait(lock,[&]{return !ingress.empty()||readyPhysical>0||(closed&&running==0);});
    continue;
   }
   bool execute=false;
   {
    std::lock_guard lock(mutex);
    --readyPhysical;
    if(stolen)++steals;
    auto& e=entries[id];
    if(e.result.state==TaskState::ready){
     e.result.state=TaskState::running;
     e.result.worker=int(worker);
     e.result.readyToClaimNs=std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now()-e.readyAt).count();
     e.slot=acquireSlotLocked();
     if(e.slot!=NO_SLOT)slotOwner[e.slot]=id;
     ++running;execute=true;
    }else if(e.result.state==TaskState::cancelled){
     --active;
     markTerminalLocked(id);
    }else throw std::logic_error("claimed task in invalid state");
   }
   cv.notify_all();
   drainRetirements();
   if(!execute)continue;
   // Parent digests are immutable once completed; bodies may already be retired,
   // which is safe because successors depend only on the compact digest.
   uint64_t input=uint64_t(id);
   for(int parent:specs[id].parents)input^=entries[parent].result.value;
   uint64_t value=taskPayload(input,specs[id].work);
   if(resultBytes){
    uint32_t slot;
    {std::lock_guard lock(mutex);slot=entries[id].slot;}
    if(slot!=NO_SLOT)fillPayload(pool[slot].data(),resultBytes,value);
   }
   {
    std::lock_guard lock(mutex);
    auto& e=entries[id];
    e.result.state=TaskState::completed;e.result.value=value;
    --running;--active;++completedByWorker[worker];
    markTerminalLocked(id);
    for(int child:successors[id]){
     auto& c=entries[child];
     if(--c.remaining==0&&c.result.state==TaskState::blocked){
      c.result.state=TaskState::ready;c.readyAt=Clock::now();
      ingress.push_back(child);++readyPhysical;
     }
    }
    if(e.consumers==0)queueRetireLocked(id);
   }
   cv.notify_all();
   drainRetirements();
  }
 }
public:
 TaskScheduler(std::vector<TaskSpec> input,size_t workerCount,size_t capacity,size_t wideResultBytes=0,bool keepEveryResult=false)
  :specs(std::move(input)),limit(capacity),resultBytes(wideResultBytes),retainAll(keepEveryResult),successors(specs.size()),entries(specs.size()),completedByWorker(workerCount){
  if(!workerCount||!capacity||capacity>1000000)throw std::invalid_argument("workers/capacity");
  if(resultBytes>16*1024*1024)throw std::invalid_argument("result body too large");
  for(size_t id=0;id<specs.size();++id){
   auto parents=specs[id].parents;
   std::sort(parents.begin(),parents.end());
   if(std::adjacent_find(parents.begin(),parents.end())!=parents.end())throw std::invalid_argument("duplicate dependency");
   for(int parent:parents){if(parent<0||size_t(parent)>=id)throw std::invalid_argument("dependencies must precede task");successors[parent].push_back(int(id));}
   entries[id].remaining=int(parents.size());
  }
  for(size_t id=0;id<specs.size();++id)entries[id].consumers=int(successors[id].size());
  for(size_t i=0;i<workerCount;++i)local.push_back(std::make_unique<WorkDeque>(capacity));
 }
 ~TaskScheduler(){close();join();}
 TaskScheduler(const TaskScheduler&)=delete;
 TaskScheduler& operator=(const TaskScheduler&)=delete;
 void start(){
  std::lock_guard lock(mutex);if(started)throw std::logic_error("already started");started=true;
  for(size_t i=0;i<local.size();++i)workers.emplace_back([this,i]{work(i);});
 }
 SubmitResult submit(int id){
  std::unique_lock lock(mutex);
  if(closed)return SubmitResult::closed;
  if(id<0||size_t(id)>=specs.size())throw std::out_of_range("task id");
  auto& e=entries[id];if(e.result.state!=TaskState::pending)return SubmitResult::terminal;
  for(int parent:specs[id].parents){
   auto s=entries[parent].result.state;
   if(s==TaskState::pending)return SubmitResult::dependencyPending;
   if(s==TaskState::cancelled||s==TaskState::rejected){cancelTreeLocked(id);lock.unlock();drainRetirements();return SubmitResult::terminal;}
  }
  if(active>=limit)return SubmitResult::backpressure;
  ++active;
  if(e.remaining==0){e.result.state=TaskState::ready;e.readyAt=Clock::now();ingress.push_back(id);++readyPhysical;cv.notify_all();}
  else e.result.state=TaskState::blocked;
  lock.unlock();drainRetirements();
  return SubmitResult::accepted;
 }
 void cancel(int id){
  {std::lock_guard lock(mutex);
   if(id<0||size_t(id)>=specs.size())throw std::out_of_range("task id");
   cancelTreeLocked(id);cv.notify_all();
  }
  drainRetirements();
 }
 void close(){
  {std::lock_guard lock(mutex);
   if(closed)return;
   closed=true;
   for(size_t i=0;i<entries.size();++i)if(entries[i].result.state==TaskState::pending){
    auto& e=entries[i];
    e.result.state=TaskState::rejected;
    markTerminalLocked(int(i));
    for(int child:successors[i])cancelTreeLocked(child);
   }
   cv.notify_all();
  }
  drainRetirements();
 }
 void join(){close();for(auto& t:workers)if(t.joinable())t.join();drainRetirements();}
 std::vector<TaskResult> results()const{
  std::lock_guard lock(mutex);std::vector<TaskResult> out;out.reserve(entries.size());
  for(auto& e:entries){TaskResult r=e.result;r.retired=e.retired;out.push_back(r);}
  return out;
 }
 std::vector<size_t> workerCounts()const{std::lock_guard lock(mutex);return completedByWorker;}
 size_t stealCount()const{std::lock_guard lock(mutex);return steals;}
 size_t peakLivePayloads()const{std::lock_guard lock(mutex);return peakLivePayloadCount;}
 size_t peakLivePayloadBytes()const{std::lock_guard lock(mutex);return peakLivePayloadByteTotal;}
 size_t retiredPayloadCount()const{std::lock_guard lock(mutex);return retiredPayloads;}
 size_t releasedByteCount()const{std::lock_guard lock(mutex);return releasedBytes;}
 size_t residentPayloadCount()const{std::lock_guard lock(mutex);return livePayloads;}
 size_t poolSlotCount()const{std::lock_guard lock(mutex);return pool.size();}
 uint64_t payloadIntegrityFailures()const{std::lock_guard lock(mutex);return integrityFailures;}
 double releaseChecksumSecondsTotal()const{std::lock_guard lock(mutex);return releaseChecksumSeconds;}
 bool payloadRetired(int id)const{std::lock_guard lock(mutex);return entries[id].retired;}
 // Fold every body still resident against its compact digest. In retain mode
 // this touches all N bodies (the retained-result recheck cost); in release
 // mode only bodies still within their consumer lifetime remain.
 double verifyResidentPayloads(uint64_t& failures)const{
  std::lock_guard lock(mutex);
  auto t0=Clock::now();failures=0;
  if(resultBytes==0)return 0.0;
  if(verifyScratch.size()!=resultBytes)verifyScratch.assign(resultBytes,0);
  for(size_t s=0;s<pool.size();++s){
   if(!slotUsed[s])continue;
   int id=slotOwner[s];
   if(id<0){++failures;continue;}
   const auto& e=entries[id];
   fillPayload(verifyScratch.data(),resultBytes,e.result.value);
   if(foldPayload(pool[s].data(),resultBytes)!=foldPayload(verifyScratch.data(),resultBytes))++failures;
  }
  return std::chrono::duration<double>(Clock::now()-t0).count();
 }
};
