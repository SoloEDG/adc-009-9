#pragma once
#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <deque>
#include <stdexcept>
// Bounded Chase-Lev deque: exactly one owner calls push/pop; any number of
// thieves call steal. Conservative seq_cst baseline, no dynamic reclamation.
// Atomic slots avoid a C++ data race when an unsuccessful thief is delayed
// across slot reuse. Signed monotonic indices must not exceed INT64_MAX-1.
class WorkDeque {
 const int64_t capacity;
 std::unique_ptr<std::atomic<uint64_t>[]> slots;
 alignas(64) std::atomic<int64_t> top{0};
 alignas(64) std::atomic<int64_t> bottom{0};
public:
 explicit WorkDeque(size_t n):capacity(n),slots(new std::atomic<uint64_t>[n]) {if(!n)throw std::invalid_argument("capacity");}
 bool push(uint64_t v){auto b=bottom.load();if(b-top.load()>=capacity)return false;slots[b%capacity].store(v);bottom.store(b+1);return true;}
 bool pop(uint64_t& v){auto b=bottom.load()-1;bottom.store(b);auto t=top.load();if(t<=b){v=slots[b%capacity].load();if(t==b){bool won=top.compare_exchange_strong(t,t+1);bottom.store(b+1);return won;}return true;}bottom.store(b+1);return false;}
 bool steal(uint64_t& v){auto t=top.load();auto b=bottom.load();if(t>=b)return false;v=slots[t%capacity].load();return top.compare_exchange_strong(t,t+1);}
 static bool lockFree(){return std::atomic<int64_t>{}.is_lock_free()&&std::atomic<uint64_t>{}.is_lock_free();}
};
class LockedDeque {
 size_t capacity; std::deque<uint64_t> items;std::mutex mutex;
public:
 explicit LockedDeque(size_t n):capacity(n){}
 bool push(uint64_t v){std::lock_guard lock(mutex);if(items.size()==capacity)return false;items.push_back(v);return true;}
 bool pop(uint64_t& v){std::lock_guard lock(mutex);if(items.empty())return false;v=items.back();items.pop_back();return true;}
 bool steal(uint64_t& v){std::lock_guard lock(mutex);if(items.empty())return false;v=items.front();items.pop_front();return true;}
};
// Single-thread correctness/performance reference without synchronization.
class SerialDeque {
 size_t capacity;std::deque<uint64_t> items;
public:
 explicit SerialDeque(size_t n):capacity(n){}
 bool push(uint64_t v){if(items.size()==capacity)return false;items.push_back(v);return true;}
 bool pop(uint64_t& v){if(items.empty())return false;v=items.back();items.pop_back();return true;}
 bool steal(uint64_t& v){if(items.empty())return false;v=items.front();items.pop_front();return true;}
};
