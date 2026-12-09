#include "scheduler.hpp"
#include <atomic>
#include <chrono>
#include <iostream>
#include <numeric>
#include <sys/resource.h>

using Clock=std::chrono::steady_clock;
double cpuSeconds(const rusage& u){return u.ru_utime.tv_sec+u.ru_utime.tv_usec*1e-6+u.ru_stime.tv_sec+u.ru_stime.tv_usec*1e-6;}
unsigned long long parse(const char* arg){
 std::string text(arg);if(text.empty()||text.find_first_not_of("0123456789")!=std::string::npos)throw std::invalid_argument("decimal parameters only");
 return std::stoull(text);
}
int main(int argc,char**argv){try{
 if(argc!=10)throw std::invalid_argument("usage: scheduler-runner independent|tree|layered TASKS WORKERS CAPACITY PRODUCERS SHORT_WORK LONG_WORK CANCEL_MOD SEED");
 std::string shape=argv[1];auto rawN=parse(argv[2]),rawWorkers=parse(argv[3]),rawCapacity=parse(argv[4]),rawProducers=parse(argv[5]);
 auto rawShort=parse(argv[6]),rawLong=parse(argv[7]),rawCancel=parse(argv[8]),rawSeed=parse(argv[9]);
 if((shape!="independent"&&shape!="tree"&&shape!="layered")||rawN<1||rawN>100000||rawWorkers<1||rawWorkers>32||rawCapacity<1||rawCapacity>rawN||rawProducers<1||rawProducers>32||rawShort>10000||rawLong>10000||rawCancel>100000||rawSeed>1000000)throw std::invalid_argument("input outside bounded workload");
 int n=int(rawN),workerCount=int(rawWorkers),capacity=int(rawCapacity),producerCount=int(rawProducers),cancelMod=int(rawCancel);
 unsigned shortWork=unsigned(rawShort),longWork=unsigned(rawLong),seed=unsigned(rawSeed);
 if(shape=="layered"&&n%32)throw std::invalid_argument("layered task count must be multiple of 32");
 std::vector<TaskSpec> specs(n);
 for(int i=0;i<n;++i){
  specs[i].work=((i+seed)%8==0)?longWork:shortWork;
  if(shape=="tree"&&i)specs[i].parents.push_back((i-1)/2);
  if(shape=="layered"&&i>=32){specs[i].parents.push_back(i-32);specs[i].parents.push_back((i/32-1)*32+(i+1)%32);}
 }
 std::vector<uint64_t> reference(n);
 for(int i=0;i<n;++i){uint64_t input=i;for(int parent:specs[i].parents)input^=reference[parent];reference[i]=taskPayload(input,specs[i].work);}
 TaskScheduler scheduler(specs,workerCount,capacity);
 for(int i=0;i<n;++i)if(cancelMod&&i%cancelMod==cancelMod-1)scheduler.cancel(i);
 rusage before{},after{};getrusage(RUSAGE_SELF,&before);auto start=Clock::now();scheduler.start();
 std::atomic<bool> timedOut{false};std::vector<std::thread> producers;
 auto deadline=start+std::chrono::seconds(30);
 for(int p=0;p<producerCount;++p)producers.emplace_back([&,p]{
  for(int id=p;id<n;id+=producerCount){
   while(true){
    auto result=scheduler.submit(id);
    if(result==SubmitResult::accepted||result==SubmitResult::terminal)break;
    if(Clock::now()>deadline){timedOut=true;return;}
    std::this_thread::yield();
   }
  }
 });
 for(auto& t:producers)t.join();scheduler.close();scheduler.join();
 auto wall=std::chrono::duration<double>(Clock::now()-start).count();getrusage(RUSAGE_SELF,&after);
 auto results=scheduler.results();int completed=0,cancelled=0,rejected=0,mismatches=0;
 std::vector<uint64_t> waits;waits.reserve(n);uint64_t checksum=0,expected=0;
 for(int i=0;i<n;++i){
  auto& r=results[i];
  if(r.state==TaskState::completed){++completed;checksum+=r.value;expected+=reference[i];waits.push_back(r.readyToClaimNs);if(r.value!=reference[i])++mismatches;}
  else if(r.state==TaskState::cancelled)++cancelled;
  else if(r.state==TaskState::rejected)++rejected;
  else ++mismatches;
 }
 std::sort(waits.begin(),waits.end());double p99=waits.empty()?0:waits[std::min(waits.size()-1,waits.size()*99/100)]/1000.0;
 bool exact=!timedOut&&completed+cancelled+rejected==n&&mismatches==0&&checksum==expected;
 std::cout<<"{\"shape\":\""<<shape<<"\",\"tasks\":"<<n<<",\"workers\":"<<workerCount
  <<",\"capacity\":"<<capacity<<",\"producers\":"<<producerCount<<",\"shortWork\":"<<shortWork
  <<",\"longWork\":"<<longWork<<",\"cancelMod\":"<<cancelMod<<",\"seed\":"<<seed
  <<",\"wallSeconds\":"<<wall<<",\"cpuSeconds\":"<<(cpuSeconds(after)-cpuSeconds(before))
  <<",\"tasksPerSecond\":"<<(completed/wall)<<",\"p99ReadyToClaimUs\":"<<p99
  <<",\"peakRssBytes\":"<<after.ru_maxrss<<",\"completed\":"<<completed<<",\"cancelled\":"<<cancelled
  <<",\"rejected\":"<<rejected<<",\"mismatches\":"<<mismatches<<",\"steals\":"<<scheduler.stealCount()
  <<",\"checksum\":\""<<checksum<<"\",\"expectedChecksum\":\""<<expected<<"\",\"exactOnce\":"<<(exact?"true":"false")
  <<",\"completedByWorker\":[";
 auto counts=scheduler.workerCounts();for(size_t i=0;i<counts.size();++i)std::cout<<(i?",":"")<<counts[i];std::cout<<"]";
 if(n<=128){std::cout<<",\"taskResults\":[";for(int i=0;i<n;++i){auto&r=results[i];
   std::cout<<(i?",":"")<<"{\"id\":"<<i<<",\"state\":\""<<stateName(r.state)<<"\",\"value\":\""<<r.value<<"\",\"worker\":"<<r.worker<<",\"readyToClaimNs\":"<<r.readyToClaimNs<<"}";
  }std::cout<<"]";}
 std::cout<<"}\n";
 return exact?0:1;
 }catch(const std::exception&e){std::cerr<<e.what()<<'\n';return 1;}}
