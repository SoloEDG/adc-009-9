#include "queue.hpp"
#include <cassert>
#include <iostream>
#include <thread>
#include <vector>
int main() {
 for(size_t capacity : {1,2,64}) {
  WorkDeque q(capacity); uint64_t x;
  assert(!q.pop(x)); assert(!q.steal(x));
  for(size_t i=0;i<capacity;++i) assert(q.push(i));
  assert(!q.push(999));
  for(size_t i=capacity;i>0;--i){assert(q.pop(x));assert(x==i-1);}
  for(size_t i=0;i<capacity;++i) assert(q.push(i));
  for(size_t i=0;i<capacity;++i){assert(q.steal(x));assert(x==i);}
  for(int round=0;round<1000;++round) {
   assert(q.push(round)); std::atomic<int> wins{0};
   std::vector<std::thread> ts;
   for(int t=0;t<4;++t) ts.emplace_back([&]{uint64_t v;if(q.steal(v)){assert(v==uint64_t(round));++wins;}});
   if(q.pop(x)){assert(x==uint64_t(round));++wins;}
   for(auto& t:ts)t.join();
   assert(wins==1);
  }
 }
 std::cout << "empty/full/wraparound/single-task owner vs 4 thieves: PASS\n";
}
