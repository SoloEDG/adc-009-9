#include "queue.hpp"
#include <chrono>
#include <iostream>
#include <thread>
#include <vector>
#include <latch>
#include <sys/resource.h>
#include <numeric>
using Clock=std::chrono::steady_clock;
uint64_t payload(uint64_t x,unsigned work){for(unsigned i=0;i<work;++i)x=(x^(x>>13))*0x9e3779b97f4a7c15ULL+17;return x;}
void aba(){
 std::atomic<uint64_t> address{1}, tagged{1};std::latch observed(1),reused(1); bool stale=false,versioned=true;
 std::thread reader([&]{auto a=address.load(),g=tagged.load();observed.count_down();reused.wait();stale=address.compare_exchange_strong(a,3);versioned=tagged.compare_exchange_strong(g,3);});
 std::thread recycler([&]{observed.wait();address.store(2);tagged.store((1ULL<<32)|2);address.store(1);tagged.store((2ULL<<32)|1);reused.count_down();});reader.join();recycler.join();
 if(!stale||versioned)throw std::runtime_error("ABA fixture failed");
 std::cout<<"{\"fixture\":\"atomic slot-token A-B-A; no dereference or freeing\",\"staleCasAccepted\":true,\"versionedCasAccepted\":false,\"hazardPointers\":false,\"epochReclamation\":false}\n";
}
template<class Q> void run(const std::string& mode,size_t count,unsigned thieves,size_t capacity,unsigned work){
 Q q(capacity);std::vector<std::vector<uint64_t>> completed(thieves+1);std::vector<uint64_t> sums(thieves+1);
 // Reserve worst case per worker so measured loop does not allocate; included in RSS.
 for(auto& v:completed)v.reserve(count);
 std::atomic<bool> published{false},abort{false};std::atomic<size_t> total{0};std::latch ready(thieves),go(1);
 std::vector<std::thread> threads;auto deadline=Clock::now()+std::chrono::seconds(30);
 auto consume=[&](unsigned id,uint64_t x){completed[id].push_back(x);sums[id]+=payload(x,work);total.fetch_add(1);};
 for(unsigned i=0;i<thieves;++i)threads.emplace_back([&,i]{ready.count_down();go.wait();uint64_t x;size_t spins=0;while(!abort.load()){
  if(q.steal(x))consume(i+1,x);else {if(published.load()&&total.load()==count)break;std::this_thread::yield();}
  if((++spins%4096)==0&&Clock::now()>deadline){abort=true;break;}
 }});
 ready.wait();auto start=Clock::now();go.count_down();size_t next=0,spins=0;uint64_t x;
 while(next<count&&!abort.load()){
  if(q.push(next))++next;else if(q.pop(x))consume(0,x);
  if(next%8==0&&q.pop(x))consume(0,x);
  if((++spins%4096)==0&&Clock::now()>deadline)abort=true;
 }
 published=true;
 while(!abort.load()&&total.load()<count){if(q.pop(x))consume(0,x);else std::this_thread::yield();if(Clock::now()>deadline)abort=true;}
 for(auto& t:threads)t.join();
 auto seconds=std::chrono::duration<double>(Clock::now()-start).count();
 std::vector<unsigned char> seen(count);size_t duplicates=0,invalid=0;for(auto& v:completed)for(auto task:v){if(task>=count)++invalid;else if(seen[task]++)++duplicates;}
 size_t missing=0;for(auto s:seen)if(!s)++missing;
 uint64_t reference=0;for(size_t i=0;i<count;++i)reference+=payload(i,work);
 auto checksum=std::accumulate(sums.begin(),sums.end(),uint64_t(0));bool ok=!abort&&!duplicates&&!invalid&&!missing&&checksum==reference;
 struct rusage usage{};getrusage(RUSAGE_SELF,&usage);
 #ifdef __APPLE__
 auto rss=usage.ru_maxrss;
 #else
 auto rss=usage.ru_maxrss*1024;
 #endif
 std::cout<<"{\"mode\":\""<<mode<<"\",\"tasks\":"<<count<<",\"thieves\":"<<thieves<<",\"capacity\":"<<capacity<<",\"work\":"<<work<<",\"seconds\":"<<seconds<<",\"tasksPerSecond\":"<<(count/seconds)<<",\"peakRssBytes\":"<<rss<<",\"duplicates\":"<<duplicates<<",\"missing\":"<<missing<<",\"invalid\":"<<invalid<<",\"checksum\":\""<<checksum<<"\",\"exactOnce\":"<<(ok?"true":"false")<<",\"atomicsLockFree\":"<<(WorkDeque::lockFree()?"true":"false")<<",\"completedByWorker\":[";
 for(size_t i=0;i<completed.size();++i)std::cout<<(i?",":"")<<completed[i].size();
 std::cout<<"]}\n";
 if(!ok)throw std::runtime_error("exact-once/checksum/deadline failure");
}
// Benchmark parameters are decimal integers, never a parsed numeric prefix.
unsigned long long parseUnsigned(const char* input) {
 std::string text(input);
 if(text.empty()||text.find_first_not_of("0123456789")!=std::string::npos)
  throw std::runtime_error("numeric parameters must contain decimal digits only");
 return std::stoull(text);
}
int main(int argc,char** argv){try{
 if(argc==2&&std::string(argv[1])=="aba"){aba();return 0;}
 if(argc!=6)throw std::runtime_error("usage: runner atomic|mutex|serial TASKS THIEVES CAPACITY WORK (or aba)");
 auto n=parseUnsigned(argv[2]),t=parseUnsigned(argv[3]),c=parseUnsigned(argv[4]),w=parseUnsigned(argv[5]);
 if(n>10000000||t>64||!c||c>1000000||w>10000)throw std::runtime_error("input outside bounded benchmark limits");
 std::string mode=argv[1];if(mode=="atomic")run<WorkDeque>(mode,n,t,c,w);else if(mode=="mutex")run<LockedDeque>(mode,n,t,c,w);else if(mode=="serial"&&t==0)run<SerialDeque>(mode,n,0,c,w);else throw std::runtime_error("unsupported mode or serial thieves");
 }catch(const std::exception& e){std::cerr<<e.what()<<'\n';return 1;}}
