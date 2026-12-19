#pragma once

#include "ShmRingV4.hpp"
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstring>
#include <mutex>

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <winsock2.h>
#include <ws2tcpip.h>
#include <mswsock.h>
#else
#include <arpa/inet.h>
#include <cerrno>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>
#endif

namespace shm_ipc_v4 {

constexpr uint16_t DOORBELL_V4_WIRE_LEN  = 40u;
constexpr uint8_t  DOORBELL_V4_VERSION   = 4u;
constexpr uint8_t  DOORBELL_V4_TYPE_WAKE = 1u;
constexpr uint8_t  DOORBELL_V4_MAGIC[4]  = {'S', 'H', 'D', 'B'};

struct DoorbellFrameV4 {
    uint32_t ring_id            = 0u;
    uint64_t host_epoch         = 0ULL;
    uint64_t target_instance_id = 0ULL;
    uint32_t slot_gen           = 0u;
    uint64_t sleep_ticket       = 0ULL; // 61-bit monotonic ticket
};

// Explicit Little-Endian serialization helpers (no raw struct memcpy)
inline void write_u16_le(uint8_t* dst, uint16_t v) noexcept {
    dst[0] = static_cast<uint8_t>(v & 0xFFu);
    dst[1] = static_cast<uint8_t>((v >> 8) & 0xFFu);
}

inline void write_u32_le(uint8_t* dst, uint32_t v) noexcept {
    dst[0] = static_cast<uint8_t>(v & 0xFFu);
    dst[1] = static_cast<uint8_t>((v >> 8) & 0xFFu);
    dst[2] = static_cast<uint8_t>((v >> 16) & 0xFFu);
    dst[3] = static_cast<uint8_t>((v >> 24) & 0xFFu);
}

inline void write_u64_le(uint8_t* dst, uint64_t v) noexcept {
    for (int i = 0; i < 8; ++i) {
        dst[i] = static_cast<uint8_t>((v >> (i * 8)) & 0xFFULL);
    }
}

inline uint16_t read_u16_le(const uint8_t* src) noexcept {
    return static_cast<uint16_t>(src[0]) |
           (static_cast<uint16_t>(src[1]) << 8);
}

inline uint32_t read_u32_le(const uint8_t* src) noexcept {
    return static_cast<uint32_t>(src[0]) |
           (static_cast<uint32_t>(src[1]) << 8) |
           (static_cast<uint32_t>(src[2]) << 16) |
           (static_cast<uint32_t>(src[3]) << 24);
}

inline uint64_t read_u64_le(const uint8_t* src) noexcept {
    uint64_t v = 0ULL;
    for (int i = 0; i < 8; ++i) {
        v |= static_cast<uint64_t>(src[i]) << (i * 8);
    }
    return v;
}

// Encode 40-byte Doorbell wire frame (H4-1)
inline bool encode_doorbell_v4(const DoorbellFrameV4& frame, uint8_t out_buf[DOORBELL_V4_WIRE_LEN]) noexcept {
    if (!out_buf || frame.ring_id == 0u || frame.host_epoch == 0ULL || frame.target_instance_id == 0ULL) {
        return false;
    }
    if ((frame.sleep_ticket >> 61) != 0ULL) {
        return false;
    }
    out_buf[0] = DOORBELL_V4_MAGIC[0];
    out_buf[1] = DOORBELL_V4_MAGIC[1];
    out_buf[2] = DOORBELL_V4_MAGIC[2];
    out_buf[3] = DOORBELL_V4_MAGIC[3];
    out_buf[4] = DOORBELL_V4_VERSION;
    out_buf[5] = DOORBELL_V4_TYPE_WAKE;
    write_u16_le(out_buf + 6, DOORBELL_V4_WIRE_LEN);
    write_u32_le(out_buf + 8, frame.ring_id);
    write_u64_le(out_buf + 12, frame.host_epoch);
    write_u64_le(out_buf + 20, frame.target_instance_id);
    write_u32_le(out_buf + 28, frame.slot_gen);
    write_u64_le(out_buf + 32, frame.sleep_ticket);
    return true;
}

// Decode & strictly validate 40-byte Doorbell wire frame (rejects != 40B, bad magic/version/ticket)
inline bool decode_doorbell_v4(const uint8_t* buf, size_t len, DoorbellFrameV4& out_frame) noexcept {
    if (!buf || len != DOORBELL_V4_WIRE_LEN) return false;
    if (buf[0] != DOORBELL_V4_MAGIC[0] ||
        buf[1] != DOORBELL_V4_MAGIC[1] ||
        buf[2] != DOORBELL_V4_MAGIC[2] ||
        buf[3] != DOORBELL_V4_MAGIC[3]) {
        return false;
    }
    if (buf[4] != DOORBELL_V4_VERSION || buf[5] != DOORBELL_V4_TYPE_WAKE) {
        return false;
    }
    if (read_u16_le(buf + 6) != DOORBELL_V4_WIRE_LEN) {
        return false;
    }

    DoorbellFrameV4 f {};
    f.ring_id            = read_u32_le(buf + 8);
    f.host_epoch         = read_u64_le(buf + 12);
    f.target_instance_id = read_u64_le(buf + 20);
    f.slot_gen           = read_u32_le(buf + 28);
    f.sleep_ticket       = read_u64_le(buf + 32);

    if (f.ring_id == 0u || f.host_epoch == 0ULL || f.target_instance_id == 0ULL) {
        return false;
    }
    if ((f.sleep_ticket >> 61) != 0ULL) {
        return false;
    }
    out_frame = f;
    return true;
}

// ============================================================================
// LoopbackDoorbellSocketV4: Dedicated 127.0.0.1 UDP Doorbell Socket (H4-1, P0-2)
// - Atomic relaxed counters + by-value snapshot stats() (zero data race across
//   concurrent publisher threads and stats readers).
// - open()/close() must be called only at startup/shutdown boundaries.
// ============================================================================

struct DoorbellSocketStatsV4 {
    uint64_t sent_ok            = 0ULL;
    uint64_t send_failed        = 0ULL;
    uint64_t recv_ok            = 0ULL;
    uint64_t recv_malformed     = 0ULL;
    uint64_t recv_errors        = 0ULL;
    bool     connreset_disabled = false;
};

class LoopbackDoorbellSocketV4 final {
public:
    LoopbackDoorbellSocketV4() noexcept = default;
    ~LoopbackDoorbellSocketV4() { close(); }

    LoopbackDoorbellSocketV4(const LoopbackDoorbellSocketV4&) = delete;
    LoopbackDoorbellSocketV4& operator=(const LoopbackDoorbellSocketV4&) = delete;

    // Bind ephemeral (or specified) UDP port on 127.0.0.1 only (startup boundary only)
    bool open(uint16_t bind_port = 0u) noexcept {
        close();
        sent_ok_.store(0ULL, std::memory_order_relaxed);
        send_failed_.store(0ULL, std::memory_order_relaxed);
        recv_ok_.store(0ULL, std::memory_order_relaxed);
        recv_malformed_.store(0ULL, std::memory_order_relaxed);
        recv_errors_.store(0ULL, std::memory_order_relaxed);
        connreset_disabled_.store(false, std::memory_order_release);

#ifdef _WIN32
        WSADATA wsa {};
        if (::WSAStartup(MAKEWORD(2, 2), &wsa) != 0) return false;
        wsa_started_ = true;

        sock_ = ::socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP);
        if (sock_ == INVALID_SOCKET) { close(); return false; }

        BOOL new_behavior = FALSE;
        DWORD bytes_returned = 0;
        const int io_rc = ::WSAIoctl(sock_, SIO_UDP_CONNRESET,
                                     &new_behavior, sizeof(new_behavior),
                                     nullptr, 0, &bytes_returned, nullptr, nullptr);
        connreset_disabled_.store(io_rc == 0, std::memory_order_release);

        u_long nb = 1;
        if (::ioctlsocket(sock_, FIONBIO, &nb) != 0) { close(); return false; }

        sockaddr_in addr {};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = ::htonl(INADDR_LOOPBACK);
        addr.sin_port = ::htons(bind_port);
        if (::bind(sock_, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr)) != 0) {
            close();
            return false;
        }
        sockaddr_in bound {};
        int blen = sizeof(bound);
        if (::getsockname(sock_, reinterpret_cast<sockaddr*>(&bound), &blen) != 0) {
            close();
            return false;
        }
        local_port_.store(::ntohs(bound.sin_port), std::memory_order_release);
        return local_port() != 0u;
#else
        sock_ = ::socket(AF_INET, SOCK_DGRAM, 0);
        if (sock_ < 0) return false;

        const int flags = ::fcntl(sock_, F_GETFL, 0);
        if (flags < 0 || ::fcntl(sock_, F_SETFL, flags | O_NONBLOCK) != 0) {
            close();
            return false;
        }

        sockaddr_in addr {};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        addr.sin_port = htons(bind_port);
        if (::bind(sock_, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr)) != 0) {
            close();
            return false;
        }
        sockaddr_in bound {};
        socklen_t blen = sizeof(bound);
        if (::getsockname(sock_, reinterpret_cast<sockaddr*>(&bound), &blen) != 0) {
            close();
            return false;
        }
        local_port_.store(ntohs(bound.sin_port), std::memory_order_release);
        connreset_disabled_.store(true, std::memory_order_release);
        return local_port() != 0u;
#endif
    }

    // Shutdown boundary only (after all concurrent senders/receivers have stopped)
    void close() noexcept {
        local_port_.store(0u, std::memory_order_release);
#ifdef _WIN32
        if (sock_ != INVALID_SOCKET) {
            ::closesocket(sock_);
            sock_ = INVALID_SOCKET;
        }
        if (wsa_started_) {
            ::WSACleanup();
            wsa_started_ = false;
        }
#else
        if (sock_ >= 0) {
            ::close(sock_);
            sock_ = -1;
        }
#endif
    }

    bool is_open() const noexcept {
        return local_port_.load(std::memory_order_acquire) != 0u;
    }

    uint16_t local_port() const noexcept {
        return local_port_.load(std::memory_order_acquire);
    }

    // Thread-safe non-blocking send of 40-byte Doorbell frame to 127.0.0.1:target_port
    bool send_wake(uint16_t target_port, const DoorbellFrameV4& frame) noexcept {
        if (!is_open() || target_port == 0u) {
            send_failed_.fetch_add(1ULL, std::memory_order_relaxed);
            return false;
        }
        uint8_t wire[DOORBELL_V4_WIRE_LEN] {};
        if (!encode_doorbell_v4(frame, wire)) {
            send_failed_.fetch_add(1ULL, std::memory_order_relaxed);
            return false;
        }

        sockaddr_in dst {};
        dst.sin_family = AF_INET;
        dst.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        dst.sin_port = htons(target_port);

#ifdef _WIN32
        const int sent = ::sendto(sock_, reinterpret_cast<const char*>(wire),
                                  static_cast<int>(DOORBELL_V4_WIRE_LEN), 0,
                                  reinterpret_cast<const sockaddr*>(&dst), sizeof(dst));
        if (sent == static_cast<int>(DOORBELL_V4_WIRE_LEN)) {
            sent_ok_.fetch_add(1ULL, std::memory_order_relaxed);
            return true;
        }
        send_failed_.fetch_add(1ULL, std::memory_order_relaxed);
        return false;
#else
        const ssize_t sent = ::sendto(sock_, wire, DOORBELL_V4_WIRE_LEN, MSG_DONTWAIT,
                                      reinterpret_cast<const sockaddr*>(&dst), sizeof(dst));
        if (sent == static_cast<ssize_t>(DOORBELL_V4_WIRE_LEN)) {
            sent_ok_.fetch_add(1ULL, std::memory_order_relaxed);
            return true;
        }
        send_failed_.fetch_add(1ULL, std::memory_order_relaxed);
        return false;
#endif
    }

    // Raw send helper for testing malformed/oversized frames (e.g. 39B / 41B)
    bool send_raw(uint16_t target_port, const uint8_t* data, size_t len) noexcept {
        if (!is_open() || target_port == 0u || !data || len == 0u) return false;
        sockaddr_in dst {};
        dst.sin_family = AF_INET;
        dst.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        dst.sin_port = htons(target_port);
#ifdef _WIN32
        const int sent = ::sendto(sock_, reinterpret_cast<const char*>(data),
                                  static_cast<int>(len), 0,
                                  reinterpret_cast<const sockaddr*>(&dst), sizeof(dst));
        return sent == static_cast<int>(len);
#else
        const ssize_t sent = ::sendto(sock_, data, len, MSG_DONTWAIT,
                                      reinterpret_cast<const sockaddr*>(&dst), sizeof(dst));
        return sent == static_cast<ssize_t>(len);
#endif
    }

    // Timed/non-blocking receive; rejects any datagram whose length != 40B (including >40B)
    bool recv_wake(DoorbellFrameV4& out_frame, uint32_t timeout_ms = 0u) noexcept {
        if (!is_open()) return false;

        if (timeout_ms > 0u) {
#ifdef _WIN32
            fd_set rfds;
            FD_ZERO(&rfds);
            FD_SET(sock_, &rfds);
            timeval tv {};
            tv.tv_sec  = static_cast<long>(timeout_ms / 1000u);
            tv.tv_usec = static_cast<long>((timeout_ms % 1000u) * 1000u);
            const int s_rc = ::select(0, &rfds, nullptr, nullptr, &tv);
            if (s_rc <= 0) return false;
#else
            struct pollfd pfd {};
            pfd.fd = sock_;
            pfd.events = POLLIN;
            const int p_rc = ::poll(&pfd, 1, static_cast<int>(timeout_ms));
            if (p_rc <= 0 || (pfd.revents & POLLIN) == 0) return false;
#endif
        }

        uint8_t buf[64] {};
#ifdef _WIN32
        const int n = ::recvfrom(sock_, reinterpret_cast<char*>(buf), static_cast<int>(sizeof(buf)),
                                 0, nullptr, nullptr);
        if (n < 0) {
            const int err = ::WSAGetLastError();
            if (err == WSAEMSGSIZE) {
                recv_malformed_.fetch_add(1ULL, std::memory_order_relaxed);
            } else if (err != WSAEWOULDBLOCK) {
                recv_errors_.fetch_add(1ULL, std::memory_order_relaxed);
            }
            return false;
        }
        if (decode_doorbell_v4(buf, static_cast<size_t>(n), out_frame)) {
            recv_ok_.fetch_add(1ULL, std::memory_order_relaxed);
            return true;
        }
        recv_malformed_.fetch_add(1ULL, std::memory_order_relaxed);
        return false;
#else
        const ssize_t n = ::recvfrom(sock_, buf, sizeof(buf), MSG_DONTWAIT | MSG_TRUNC, nullptr, nullptr);
        if (n < 0) {
            if (errno != EAGAIN && errno != EWOULDBLOCK) {
                recv_errors_.fetch_add(1ULL, std::memory_order_relaxed);
            }
            return false;
        }
        if (decode_doorbell_v4(buf, static_cast<size_t>(n), out_frame)) {
            recv_ok_.fetch_add(1ULL, std::memory_order_relaxed);
            return true;
        }
        recv_malformed_.fetch_add(1ULL, std::memory_order_relaxed);
        return false;
#endif
    }

    // P0-2: By-value atomic snapshot (zero data race)
    DoorbellSocketStatsV4 stats() const noexcept {
        DoorbellSocketStatsV4 snap {};
        snap.sent_ok            = sent_ok_.load(std::memory_order_relaxed);
        snap.send_failed        = send_failed_.load(std::memory_order_relaxed);
        snap.recv_ok            = recv_ok_.load(std::memory_order_relaxed);
        snap.recv_malformed     = recv_malformed_.load(std::memory_order_relaxed);
        snap.recv_errors        = recv_errors_.load(std::memory_order_relaxed);
        snap.connreset_disabled = connreset_disabled_.load(std::memory_order_acquire);
        return snap;
    }

private:
#ifdef _WIN32
    SOCKET sock_        = INVALID_SOCKET;
    bool   wsa_started_ = false;
#else
    int    sock_        = -1;
#endif
    std::atomic<uint16_t> local_port_         {0u};
    std::atomic<uint64_t> sent_ok_            {0ULL};
    std::atomic<uint64_t> send_failed_        {0ULL};
    std::atomic<uint64_t> recv_ok_            {0ULL};
    std::atomic<uint64_t> recv_malformed_     {0ULL};
    std::atomic<uint64_t> recv_errors_        {0ULL};
    std::atomic<bool>     connreset_disabled_ {false};
};

// ============================================================================
// RingWakeWaiterV4: Per-Ring CV wake_generation + sleep_ticket Validation (P0-3, P1-1)
// - Validates incoming Doorbell sleep_ticket against the exact active sleep cycle
//   recorded under mtx_ immediately after try_enter_sleep() succeeds (zero data race,
//   zero Phase 1a API modifications).
// - Tracks active_waiters_ so Manager shutdown can cleanly drain in-flight waiters.
// ============================================================================

class RingWakeWaiterV4 final {
public:
    RingWakeWaiterV4() noexcept = default;

    // P1-1: Wake only if consumer is currently sleeping on the exact matching sleep_ticket.
    // Delayed Doorbells from prior sleep cycles (ticket != current_sleep_ticket_) are rejected.
    bool notify_wake_if_ticket_matches(uint64_t sleep_ticket) noexcept {
        bool matched = false;
        {
            std::lock_guard<std::mutex> lk(mtx_);
            if (in_sleep_ && current_sleep_ticket_ == sleep_ticket) {
                ++wake_generation_;
                matched = true;
            }
        }
        if (matched) {
            cv_.notify_one();
        }
        return matched;
    }

    void notify_wake() noexcept {
        {
            std::lock_guard<std::mutex> lk(mtx_);
            ++wake_generation_;
        }
        cv_.notify_one();
    }

    void request_stop() noexcept {
        {
            std::lock_guard<std::mutex> lk(mtx_);
            stopping_ = true;
            ++wake_generation_;
        }
        cv_.notify_all();
    }

    // P0-3: Block until all in-flight wait_for_data() calls have exited completely
    void wait_until_idle() noexcept {
        std::unique_lock<std::mutex> lk(mtx_);
        idle_cv_.wait(lk, [this]() { return active_waiters_ == 0u; });
    }

    bool is_stopping() const noexcept {
        std::lock_guard<std::mutex> lk(mtx_);
        return stopping_;
    }

    void wait_for_data(ShmRingV4Bus& ring, uint32_t idle_timeout_ms) noexcept {
        std::unique_lock<std::mutex> lk(mtx_);
        if (stopping_) return;
        ++active_waiters_;

        const uint64_t obs = wake_generation_;
        const bool entered = ring.try_enter_sleep();
        if (entered) {
            in_sleep_ = true;
            current_sleep_ticket_ = ring.my_sleep_ticket();
            const uint32_t wait_ms = (idle_timeout_ms > 0u) ? idle_timeout_ms : 100u;
            cv_.wait_for(lk, std::chrono::milliseconds(wait_ms), [this, obs]() {
                return stopping_ || wake_generation_ != obs;
            });
            in_sleep_ = false;
            current_sleep_ticket_ = 0ULL;
        }
        lk.unlock();

        if (entered) {
            ring.leave_sleep();
        }

        lk.lock();
        --active_waiters_;
        if (active_waiters_ == 0u) {
            idle_cv_.notify_all();
        }
    }

private:
    mutable std::mutex      mtx_;
    std::condition_variable cv_;
    std::condition_variable idle_cv_;
    uint64_t                wake_generation_      = 0ULL;
    uint64_t                current_sleep_ticket_ = 0ULL;
    uint32_t                active_waiters_       = 0u;
    bool                    in_sleep_             = false;
    bool                    stopping_             = false;
};

} // namespace shm_ipc_v4
