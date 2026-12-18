#pragma once

// Boost.Lockfree 자동 감지 (강제 비활성화 시 -DSHM_IPC_NO_BOOST)
#if !defined(SHM_IPC_NO_BOOST) && defined(__has_include)
  #if __has_include(<boost/lockfree/queue.hpp>) && __has_include(<boost/lockfree/stack.hpp>)
    #define SHM_IPC_HAS_BOOST_LOCKFREE 1
  #endif
#endif

#if defined(SHM_IPC_HAS_BOOST_LOCKFREE)
  #include <boost/lockfree/queue.hpp>
  #include <boost/lockfree/stack.hpp>
#endif

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstring>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#ifdef _MSC_VER
#pragma warning(push)
#pragma warning(disable: 4324)
#endif

namespace shm_ipc {

#if !defined(SHM_IPC_HAS_BOOST_LOCKFREE)
// Boost 미설치 환경용 C++17 Vyukov Bounded MPMC Lock-Free Queue 폴백
template <typename T>
class BoundedMpmcQueue {
public:
    explicit BoundedMpmcQueue(std::size_t requested_capacity) {
        std::size_t cap = 2;
        while (cap < requested_capacity) cap <<= 1;
        mask_ = cap - 1;
        cells_.reset(new Cell[cap]);
        for (std::size_t i = 0; i < cap; ++i) {
            cells_[i].seq.store(i, std::memory_order_relaxed);
        }
    }

    bool bounded_push(const T& val) noexcept {
        Cell* cell = nullptr;
        std::size_t pos = enq_pos_.load(std::memory_order_relaxed);
        for (;;) {
            cell = &cells_[pos & mask_];
            const std::size_t seq = cell->seq.load(std::memory_order_acquire);
            const auto diff = static_cast<std::ptrdiff_t>(seq) - static_cast<std::ptrdiff_t>(pos);
            if (diff == 0) {
                if (enq_pos_.compare_exchange_weak(pos, pos + 1, std::memory_order_relaxed)) break;
            } else if (diff < 0) {
                return false;
            } else {
                pos = enq_pos_.load(std::memory_order_relaxed);
            }
        }
        cell->data = val;
        cell->seq.store(pos + 1, std::memory_order_release);
        return true;
    }

    bool pop(T& out) noexcept {
        Cell* cell = nullptr;
        std::size_t pos = deq_pos_.load(std::memory_order_relaxed);
        for (;;) {
            cell = &cells_[pos & mask_];
            const std::size_t seq = cell->seq.load(std::memory_order_acquire);
            const auto diff = static_cast<std::ptrdiff_t>(seq) - static_cast<std::ptrdiff_t>(pos + 1);
            if (diff == 0) {
                if (deq_pos_.compare_exchange_weak(pos, pos + 1, std::memory_order_relaxed)) break;
            } else if (diff < 0) {
                return false;
            } else {
                pos = deq_pos_.load(std::memory_order_relaxed);
            }
        }
        out = cell->data;
        cell->seq.store(pos + mask_ + 1, std::memory_order_release);
        return true;
    }

    bool empty() const noexcept {
        const std::size_t pos = deq_pos_.load(std::memory_order_acquire);
        const std::size_t seq = cells_[pos & mask_].seq.load(std::memory_order_acquire);
        return (static_cast<std::ptrdiff_t>(seq) - static_cast<std::ptrdiff_t>(pos + 1)) < 0;
    }

private:
    struct alignas(64) Cell {
        std::atomic<std::size_t> seq{0};
        T data{};
    };
    std::unique_ptr<Cell[]> cells_;
    std::size_t             mask_ = 0;
    alignas(64) std::atomic<std::size_t> enq_pos_{0};
    alignas(64) std::atomic<std::size_t> deq_pos_{0};
};
#endif

} // namespace shm_ipc

// 외부 수신 콜백과 로컬 SHM 저장/IPC 팬아웃을 분리하는 Lock-Free 비동기 디스패치 큐.
// - 기본 4,096 슬롯 (~9.2 MB)으로 메모리 절감 (최대 65,534 지정 가능)
// - 유휴 시 cv_.wait() 무한 수면 + 기본 스핀 0us -> 유휴 CPU 0.0%
// - False Sharing 방지용 64B 캐시라인 분리 + 락 컨보이 없는 Lost-Wakeup 방지 통지
class AsyncDispatchQueue final {
public:
    static constexpr std::size_t kMaxInlineTopicBytes = 128;
    static constexpr std::size_t kMaxInlineDataBytes  = 2048;
    static constexpr std::size_t kMaxQueueCapacity    = 65534;

    struct Sample {
        char        topic_inline[kMaxInlineTopicBytes]{};
        std::size_t topic_len = 0;
        std::string topic_overflow;
        std::size_t length   = 0;
        bool        critical = false;
        std::uint8_t small[kMaxInlineDataBytes]{};
        std::unique_ptr<std::uint8_t[]> large;

        std::string_view topic() const noexcept {
            return topic_overflow.empty()
                ? std::string_view(topic_inline, topic_len)
                : std::string_view(topic_overflow);
        }

        const std::uint8_t* data() const noexcept {
            return large ? large.get() : small;
        }
    };

    using Handler = std::function<bool(const Sample&)>;

    AsyncDispatchQueue(Handler save,
                       Handler send,
                       std::size_t count = 4096,
                       std::size_t maxExtraBytes = (std::numeric_limits<std::size_t>::max)())
        : save_(std::move(save)),
          send_(std::move(send)),
          limit_(maxExtraBytes),
          pool_(checked(count)),
          free_(count),
          ready_(count) {
        if (!save_ || !send_) throw std::invalid_argument("IPC dispatch handlers required");
        for (std::size_t i = 0; i < count; ++i) {
            if (!free_.bounded_push(i)) throw std::runtime_error("IPC queue pool initialization failed");
        }
        worker_ = std::thread(&AsyncDispatchQueue::run, this);
    }

    ~AsyncDispatchQueue() { Stop(); }
    AsyncDispatchQueue(const AsyncDispatchQueue&) = delete;
    AsyncDispatchQueue& operator=(const AsyncDispatchQueue&) = delete;

    // 다중 생산자 스레드 안전 인큐 (2KB 미만 페이로드 및 128B 미만 토픽명 기준 힙 할당 0회)
    bool Enqueue(std::string_view topic,
                 const void* bytes,
                 std::size_t len,
                 bool critical = false) noexcept {
        if ((!bytes && len) || topic.empty() || stopped_.load(std::memory_order_acquire)) {
            return false;
        }

        std::size_t i = 0;
        if (!free_.pop(i)) {
            full_.fetch_add(1, std::memory_order_relaxed);
            return false;
        }

        auto& s = pool_[i];
        const std::size_t extra = (len > sizeof(s.small)) ? len : 0;
        if (extra > 0) {
            std::size_t used = used_.load(std::memory_order_relaxed);
            do {
                if (extra > limit_ - used) {
                    resourceDrops_.fetch_add(1, std::memory_order_relaxed);
                    recycle(i, 0);
                    return false;
                }
            } while (!used_.compare_exchange_weak(used, used + extra, std::memory_order_relaxed));
        }

        try {
            if (topic.size() < kMaxInlineTopicBytes) {
                std::memcpy(s.topic_inline, topic.data(), topic.size());
                s.topic_inline[topic.size()] = '\0';
                s.topic_len = topic.size();
                s.topic_overflow.clear();
            } else {
                s.topic_len = 0;
                s.topic_overflow.assign(topic.data(), topic.size());
            }
            s.length   = len;
            s.critical = critical;
            if (extra > 0) {
                s.large.reset(new std::uint8_t[len]);
            }
            if (len > 0) {
                std::memcpy(s.large ? s.large.get() : s.small, bytes, len);
            }
        } catch (...) {
            resourceDrops_.fetch_add(1, std::memory_order_relaxed);
            recycle(i, extra);
            return false;
        }

        if (!ready_.bounded_push(i)) {
            full_.fetch_add(1, std::memory_order_relaxed);
            recycle(i, extra);
            return false;
        }

        // 고부하(waiting_ == false) 시 mutex 0회, 유휴 시 락 컨보이 없이 Lost Wakeup 차단
        std::atomic_thread_fence(std::memory_order_seq_cst);
        if (waiting_.load(std::memory_order_relaxed)) {
            {
                std::lock_guard<std::mutex> lock(waitMutex_);
            }
            cv_.notify_one();
        }
        return true;
    }

    // 소유 스레드에서 호출. 이미 큐에 인수한 샘플은 끝까지 처리 후 종료한다.
    void Stop() {
        stopped_.store(true, std::memory_order_release);
        {
            std::lock_guard<std::mutex> lock(waitMutex_);
        }
        cv_.notify_all();
        if (worker_.joinable()) worker_.join();
    }

    std::uint64_t GetProcessedCount()    const noexcept { return processed_.load(std::memory_order_relaxed); }
    std::uint64_t GetCompletedCount()    const noexcept {
        return processed_.load(std::memory_order_relaxed) +
               saveErrors_.load(std::memory_order_relaxed) +
               sendErrors_.load(std::memory_order_relaxed);
    }
    std::uint64_t GetQueueDropCount()    const noexcept { return full_.load(std::memory_order_relaxed); }
    std::uint64_t GetResourceDropCount() const noexcept { return resourceDrops_.load(std::memory_order_relaxed); }
    std::uint64_t GetSaveFailureCount()  const noexcept { return saveErrors_.load(std::memory_order_relaxed); }
    std::uint64_t GetSendFailureCount()  const noexcept { return sendErrors_.load(std::memory_order_relaxed); }

private:
    static std::size_t checked(std::size_t n) {
        if (n == 0 || n > kMaxQueueCapacity) {
            throw std::invalid_argument("IPC queue size must be in range 1..65534");
        }
        return n;
    }

    void recycle(std::size_t i, std::size_t extra) noexcept {
        pool_[i].large.reset();
        pool_[i].topic_overflow.clear();
        if (extra > 0) used_.fetch_sub(extra, std::memory_order_relaxed);
        if (!free_.bounded_push(i)) resourceDrops_.fetch_add(1, std::memory_order_relaxed);
    }

    static bool invoke(const Handler& f, const Sample& s) noexcept {
        try { return f(s); } catch (...) { return false; }
    }

    void run() {
        for (;;) {
            // 큐에 적체된 모든 항목을 수면 없이 연속 배치 소비
            std::size_t i = 0;
            bool drained = false;
            while (ready_.pop(i)) {
                drained = true;
                const auto& s = pool_[i];
                if (!invoke(save_, s)) {
                    saveErrors_.fetch_add(1, std::memory_order_relaxed);
                } else if (!invoke(send_, s)) {
                    sendErrors_.fetch_add(1, std::memory_order_relaxed);
                } else {
                    processed_.fetch_add(1, std::memory_order_relaxed);
                }
                recycle(i, s.large ? s.length : 0);
            }
            if (drained) continue;

            if (stopped_.load(std::memory_order_acquire)) {
                if (ready_.empty()) break;
                continue;
            }

            // 유휴 시 주기 타임아웃 없는 무한 커널 수면 (유휴 CPU 0.0%)
            std::unique_lock<std::mutex> lock(waitMutex_);
            waiting_.store(true, std::memory_order_seq_cst);
            cv_.wait(lock, [this] {
                return stopped_.load(std::memory_order_acquire) || !ready_.empty();
            });
            waiting_.store(false, std::memory_order_relaxed);
        }
    }

    Handler             save_;
    Handler             send_;
    const std::size_t   limit_;
    std::vector<Sample> pool_;

#if defined(SHM_IPC_HAS_BOOST_LOCKFREE)
    boost::lockfree::stack<std::size_t> free_;
    boost::lockfree::queue<std::size_t> ready_;
#else
    shm_ipc::BoundedMpmcQueue<std::size_t> free_;
    shm_ipc::BoundedMpmcQueue<std::size_t> ready_;
#endif

    // False Sharing 방지: 생산자 / 소비자 / 대기 제어 원자 변수를 64B 캐시라인 분리
    alignas(64) std::atomic<std::size_t>   used_{0};
    alignas(64) std::atomic<std::uint64_t> full_{0};
    std::atomic<std::uint64_t>             resourceDrops_{0};
    alignas(64) std::atomic<std::uint64_t> processed_{0};
    std::atomic<std::uint64_t>             saveErrors_{0};
    std::atomic<std::uint64_t>             sendErrors_{0};
    alignas(64) std::atomic<bool>          stopped_{false};
    alignas(64) std::atomic<bool>          waiting_{false};
    std::mutex                             waitMutex_;
    std::condition_variable                cv_;
    std::thread                            worker_;
};

#ifdef _MSC_VER
#pragma warning(pop)
#endif
