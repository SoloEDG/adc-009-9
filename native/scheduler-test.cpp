#include "scheduler.hpp"
#include <cassert>
#include <chrono>
#include <iostream>
#include <thread>

using namespace std::chrono_literals;
void submitEventually(TaskScheduler& scheduler,int id){
 auto deadline=std::chrono::steady_clock::now()+10s;
 for(;;){
  auto result=scheduler.submit(id);
  if(result==SubmitResult::accepted)return;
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
  std::vector<TaskSpec> graph={{{},5000000},{{0},1}};
  TaskScheduler s(graph,2,2);assert(s.submit(0)==SubmitResult::accepted);
  assert(s.submit(1)==SubmitResult::accepted);s.start();
  auto deadline=std::chrono::steady_clock::now()+5s;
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
  for(auto& t:producers)t.join();s.close();s.join();auto result=s.results();
  for(auto& task:result)assert(task.state==TaskState::completed);
  checkValues(graph,result);
  std::cout<<"shape="<<(shape?"tree":"independent")<<" tasks="<<n<<" workers=4 capacity=128 steals="<<s.stealCount()<<" PASS\n";
 }
 bool bad=false;try{TaskScheduler s({{{1},0},{{},0}},2,4);}catch(const std::invalid_argument&){bad=true;}assert(bad);
 std::cout<<"dependency/cancel/capacity/close/contention/reference: PASS\n";
}
