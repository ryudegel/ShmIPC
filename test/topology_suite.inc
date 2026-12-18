// Test-only: one IPC endpoint per process, with multiple topic memberships.
// Supports continuous paced duplex mode and periodic multi-topic burst+rest mode
// where LF UDP traffic stays active during HF rest windows.
struct TopologyPlan {
    const Config& c;
    bool burstMode() const { return c.topo_burst_cycles > 0; }
    int active() const { return c.topology_duplex ? c.apps : c.apps - c.lf_subs - c.idle_subs; }
    int hfReceivers() const { return c.topology_duplex ? (c.topo_hf_receivers < 0 ? c.apps : c.topo_hf_receivers) : active(); }
    int lowTopics() const { return c.topology_duplex ? c.topo_lf_topics : 1; }
    int topics() const { return c.hf_topics + lowTopics(); }
    bool hfPublisher(int p) const { return p < c.pubs; }
    bool usesRing(int p) const { return hfPublisher(p) || (c.topology_duplex ? (p + c.apps - 1) % c.apps < hfReceivers() : p < active()); }
    bool publishes(int p) const { return c.topology_duplex || hfPublisher(p); }
    uint64_t perCycleTotal() const { return burstMode() ? static_cast<uint64_t>(c.count) : 0ULL; }
    uint64_t total() const {
        if (c.pubs == 0) return 0ULL;
        if (burstMode()) return perCycleTotal() * static_cast<uint64_t>(c.topo_burst_cycles);
        return static_cast<uint64_t>(c.rate) * static_cast<uint64_t>(c.duration_s);
    }
    uint64_t effectiveDurationSec() const {
        if (!burstMode()) return static_cast<uint64_t>(c.duration_s);
        const uint64_t rest_total_ms = static_cast<uint64_t>(std::max(1, c.topo_burst_cycles)) *
                                       static_cast<uint64_t>(std::max(200, c.rest_ms));
        return std::max<uint64_t>(1ULL, (rest_total_ms + 999ULL) / 1000ULL);
    }
    uint64_t countPerCycle(int p) const {
        if (!hfPublisher(p) || !burstMode()) return 0;
        const auto n = static_cast<uint64_t>(c.pubs);
        const auto cyc_tot = perCycleTotal();
        if (c.topology_duplex && c.topo_layout == "hotspot" && n > 1) {
            const auto first = cyc_tot / 2;
            if (p == 0) return first;
            const auto rest = cyc_tot - first;
            return rest / (n - 1) + (static_cast<uint64_t>(p - 1) < rest % (n - 1) ? 1 : 0);
        }
        return cyc_tot / n + (static_cast<uint64_t>(p) < cyc_tot % n ? 1 : 0);
    }
    uint64_t count(int p) const {
        if (!hfPublisher(p)) return 0;
        if (burstMode()) return countPerCycle(p) * static_cast<uint64_t>(c.topo_burst_cycles);
        const auto n = static_cast<uint64_t>(c.pubs);
        if (c.topology_duplex && c.topo_layout == "hotspot" && n > 1) {
            const auto first = total() / 2;
            if (p == 0) return first;
            const auto rest = total() - first;
            return rest / (n - 1) + (static_cast<uint64_t>(p - 1) < rest % (n - 1) ? 1 : 0);
        }
        return total() / n + (static_cast<uint64_t>(p) < total() % n ? 1 : 0);
    }
    uint64_t lowCount(int p) const {
        const uint64_t dsec = effectiveDurationSec();
        return c.topology_duplex
            ? static_cast<uint64_t>(c.topo_layout == "hotspot" ? std::max(1, c.topo_lf_rate / (1 + p % 4)) : c.topo_lf_rate) * dsec
            : (p == 0 && c.lf_subs > 0 ? 5ULL * dsec : 0);
    }
    int lowTopic(int p) const { return c.hf_topics + (c.topology_duplex ? p % lowTopics() : 0); }
    int hfTopic(uint64_t seq) const {
        if (c.topology_duplex && c.topo_layout == "hotspot") {
            if (seq % 2 == 0) return 0;
            seq /= 2;
        }
        return static_cast<int>(seq % static_cast<uint64_t>(c.hf_topics));
    }
    uint64_t topicCount(int p, int t) const {
        if (t >= c.hf_topics) return t == lowTopic(p) ? lowCount(p) : 0;
        const auto n = static_cast<uint64_t>(c.hf_topics);
        const auto k = count(p);
        const bool skew = c.topology_duplex && c.topo_layout == "hotspot";
        const auto other = skew ? k / 2 : k;
        return other / n + (static_cast<uint64_t>(t) < other % n ? 1 : 0) + (skew && t == 0 ? k - k / 2 : 0);
    }
    bool member(int app, int t) const {
        if (t >= c.hf_topics) {
            if (!c.topology_duplex) return c.lf_subs > 0 && ((app >= active() && app < active() + c.lf_subs) || app < 2);
            return t - c.hf_topics == (app + 1) % lowTopics();
        }
        const int rank = c.topology_duplex ? (app + c.apps - 1) % c.apps : app;
        if (rank >= hfReceivers()) return false;
        if (c.topo_layout == "same") {
            return t < c.overlap;
        }
        if (c.topo_layout == "disjoint") {
            return t == (rank % c.hf_topics);
        }
        const int start = c.topology_duplex && c.topo_layout == "hotspot" && rank >= c.hf_topics && rank % 4 != 0 ? 0 : rank % c.hf_topics;
        return (t + c.hf_topics - start) % c.hf_topics < c.overlap;
    }
    uint64_t expected(int app, int t) const {
        if (!member(app, t)) return 0;
        uint64_t n = 0;
        for (int p = 0; p < c.apps; ++p) if (p != app) n += topicCount(p, t);
        return n;
    }
};

bool valid_topology(const Config& c) {
    const TopologyPlan p{c};
    if (c.apps < 2 || c.apps > 100 || c.hf_topics < 1 || c.hf_topics > 32 || c.overlap < 1 || c.overlap > c.hf_topics ||
        c.duration_s <= 0 || c.duration_s > 60 || c.size < sizeof(TestPacketHeader) || c.size > MAX_INLINE_PAYLOAD ||
        c.rate > 60000 || c.topo_burst_cycles < 0 || c.topo_burst_cycles > 20) return false;
    const bool layout_ok = (c.topo_layout == "balanced" || c.topo_layout == "hotspot" ||
                            c.topo_layout == "same" || c.topo_layout == "disjoint");
    if (!layout_ok) return false;
    if (c.topology_duplex) {
        const bool burst_ok = !p.burstMode() || (c.pubs == 0 || c.count >= static_cast<uint32_t>(c.pubs));
        const bool rate_ok  = p.burstMode() || (c.pubs == 0 ? c.rate == 0 : c.rate >= static_cast<uint32_t>(c.pubs));
        return c.pubs >= 0 && c.pubs <= c.apps && c.topo_lf_topics >= 1 && c.topo_lf_topics <= 32 &&
               c.topo_lf_topics <= c.apps && p.topics() <= static_cast<int>(MAX_TOPICS_IN_REG) &&
               c.topo_lf_rate >= 1 && c.topo_lf_rate <= 100 && c.topo_hf_receivers >= -1 && p.hfReceivers() <= c.apps &&
               (c.pubs == 0 || p.hfReceivers() >= (c.topo_layout == "same" ? 1 : c.hf_topics)) &&
               burst_ok && rate_ok;
    }
    return c.lf_subs >= 0 && c.idle_subs >= 0 && c.hf_topics <= p.active() && c.pubs >= 1 && c.pubs <= p.active() &&
           (p.burstMode() || c.rate >= static_cast<uint32_t>(c.pubs));
}
uint64_t topology_hash(int t) { return hash_topic("TopologyTopic" + std::to_string(t)); }

struct TopologySocket {
    ShmNativeSocket fd = SHM_INVALID_NATIVE_SOCKET;
    uint16_t port = 0;
    ~TopologySocket() {
        if (fd == SHM_INVALID_NATIVE_SOCKET) return;
#ifdef _WIN32
        ::closesocket(fd);
#else
        ::close(fd);
#endif
    }
    bool open() {
        fd = ::socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP);
        if (fd == SHM_INVALID_NATIVE_SOCKET) return false;
        configure_udp_socket_for_doorbell(fd);
        sockaddr_in a{}; a.sin_family = AF_INET; a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        if (::bind(fd, reinterpret_cast<sockaddr*>(&a), sizeof(a)) != 0) return false;
#ifdef _WIN32
        int n = sizeof(a); u_long mode = 1;
        if (::ioctlsocket(fd, FIONBIO, &mode) != 0) return false;
#else
        socklen_t n = sizeof(a); const int flags = ::fcntl(fd, F_GETFL, 0);
        if (flags < 0 || ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) != 0) return false;
#endif
        if (::getsockname(fd, reinterpret_cast<sockaddr*>(&a), &n) != 0) return false;
        port = ntohs(a.sin_port); return port != 0;
    }
    template<class F> void poll(uint32_t ms, F&& recv) {
#ifdef _WIN32
        fd_set f; FD_ZERO(&f); FD_SET(fd, &f);
        timeval tv{static_cast<long>(ms / 1000), static_cast<long>((ms % 1000) * 1000)};
        if (::select(0, &f, nullptr, nullptr, &tv) <= 0) return;
#else
        pollfd f{fd, POLLIN, 0};
        if (::poll(&f, 1, static_cast<int>(ms)) <= 0) return;
#endif
        std::array<uint8_t, MAX_INLINE_PAYLOAD> b{};
        for (int j = 0; j < 64; ++j) {
            const int n = static_cast<int>(::recvfrom(fd, reinterpret_cast<char*>(b.data()), static_cast<int>(b.size()), 0, nullptr, nullptr));
            if (n <= 0) break;
            if (!IpcRingBridge::isDoorbell(b.data(), static_cast<size_t>(n))) recv(b.data(), static_cast<size_t>(n));
        }
    }
};

int run_topology_worker(const Config& c) {
    if (!valid_topology(c) || c.node_index < 0 || c.node_index >= c.apps) return 1;
    const TopologyPlan p{c}; const int id = c.node_index; const bool hf = p.usesRing(id), pub = p.publishes(id);
    TopologySocket sock; PeerRegistry reg; IpcRingBridge bridge;
    if (!sock.open() || !reg.open(c.domain_id, false)) return 1;
    if (hf && !bridge.start(c.domain_id, sock.port, false, 5000)) return 1;
    BackpressureConfig bp{}; bp.soft_watermark_pct = c.bp_soft_pct;
    bridge.setBackpressureConfig(bp); bridge.setIdlePollTimeoutMs(c.idle_poll_ms);
    auto udp = [&](uint16_t port, const void* data, size_t n) { return send_udp_loopback_raw(sock.fd, port, data, n); };
    if (p.hfPublisher(id)) bridge.enableDoorbellCoalescing(c.coalesce_us, c.coalesce_min_peers, [&](uint16_t port, uint8_t byte) { return udp(port, &byte, 1); });

    const SyncSendPolicy policy{c.writer_lock_wait_us};
    std::map<uint64_t, int> subs;
    std::vector<std::unique_ptr<SyncTopicRoute>> routes;
    for (int t = 0; t < p.topics(); ++t) {
        if (p.member(id, t)) subs.emplace(topology_hash(t), t);
        if (pub) routes.push_back(std::make_unique<SyncTopicRoute>(
            topology_hash(t), t >= c.hf_topics ? TopicTransport::Udp : TopicTransport::Ring, policy));
    }
    if (subs.empty()) subs.emplace(topology_hash(c.hf_topics + 1), c.hf_topics + 1);
    for (const auto& s : subs) reg.register_topic_and_get_peers(s.first, current_pid(), sock.port);
    reg.mark_sub_ready();
    auto wait = [&](auto predicate) {
        const auto deadline = steady_now_ns() + 45000000000ULL;
        while (!predicate()) {
            if (reg.is_stop_all_requested() || g_sig_stop.load() || steady_now_ns() >= deadline) return false;
            std::this_thread::sleep_for(std::chrono::milliseconds(2));
        }
        return true;
    };
    if (!wait([&] { return reg.ready_sub_count() >= static_cast<uint32_t>(c.apps); })) return 1;
    const size_t nt = static_cast<size_t>(p.topics());
    std::vector<uint64_t> targets(nt), sent(nt), received(nt);
    if (pub) for (size_t t = 0; t < nt; ++t) {
        if (c.topology_duplex && p.topicCount(id, static_cast<int>(t)) == 0) continue;
        const auto ports = reg.snapshot_active_peers(topology_hash(static_cast<int>(t)), sock.port);
        targets[t] = ports.size();
        for (auto port : ports) routes[t]->registerPeer(bridge, port, t < static_cast<size_t>(c.hf_topics));
    }
    std::vector<std::vector<uint8_t>> seen(static_cast<size_t>(c.pubs));
    if (hf) for (int i = 0; i < c.pubs; ++i) if (i != id) seen[static_cast<size_t>(i)].resize(static_cast<size_t>(p.count(i)));
    std::vector<std::vector<uint8_t>> low_seen(static_cast<size_t>(c.apps));
    for (int i = 0; i < c.apps; ++i) if (i != id && p.member(id, p.lowTopic(i))) low_seen[static_cast<size_t>(i)].resize(static_cast<size_t>(p.lowCount(i)));
    uint64_t dup = 0, bad = 0, wrong = 0;
    LatencyHistogram latency, api, hf_latency, lf_latency;
    auto recv = [&](const uint8_t* d, size_t n, bool ring) {
        if (n < sizeof(TestPacketHeader)) { ++bad; return; }
        TestPacketHeader h{}; std::memcpy(&h, d, sizeof(h));
        const auto it = subs.find(h.topic_hash);
        if (it == subs.end() || it->second >= p.topics() || h.sender_port == sock.port) { ++wrong; return; }
        if (h.magic != TEST_PKT_MAGIC || h.msg_type != static_cast<uint32_t>(TestMsgType::DATA) || h.msg_size != n || h.seq == 0 ||
            h.checksum != calc_payload_checksum(d + sizeof(h), n - sizeof(h), h.seq ^ (static_cast<uint64_t>(h.sender_pid) << 32) ^ h.run_id, VerifyMode::FAST64)) { ++bad; return; }
        const int t = it->second;
        if (t >= c.hf_topics) {
            if (ring || h.run_id == 0 || h.run_id > static_cast<uint32_t>(c.apps) || p.lowTopic(static_cast<int>(h.run_id - 1)) != t) { ++wrong; return; }
            auto& v = low_seen[static_cast<size_t>(h.run_id - 1)];
            if (h.seq > v.size()) { ++wrong; return; }
            auto& bit = v[static_cast<size_t>(h.seq - 1)]; if (bit) { ++dup; return; } bit = 1;
        } else {
            if (!ring || h.run_id == 0 || h.run_id > static_cast<uint32_t>(c.pubs) || p.hfTopic(h.seq - 1) != t) { ++wrong; return; }
            auto& v = seen[static_cast<size_t>(h.run_id - 1)];
            if (h.seq > v.size()) { ++wrong; return; }
            auto& bit = v[static_cast<size_t>(h.seq - 1)]; if (bit) { ++dup; return; } bit = 1;
        }
        ++received[static_cast<size_t>(t)]; const auto now = steady_now_ns();
        if (now >= h.send_ts_ns) { latency.record_ns(now - h.send_ts_ns); (ring ? hf_latency : lf_latency).record_ns(now - h.send_ts_ns); }
    };
    std::atomic<bool> running{true};
    std::thread reader([&] {
        auto filter = [&](uint64_t t) { const auto it = subs.find(t); return it != subs.end() && it->second < c.hf_topics; };
        auto ring = [&](const uint8_t* d, size_t n) { recv(d, n, true); };
        auto poll = [&](uint32_t ms) { sock.poll(ms, [&](const uint8_t* d, size_t n) { recv(d, n, false); }); };
        while (running.load(std::memory_order_acquire)) {
            if (hf) bridge.receiveOnce(filter, ring, []() {}, []() {}, poll); else poll(c.idle_poll_ms);
        }
    });
    const auto res0 = get_self_resource_usage();
    reg.mark_run_done();
    const bool ready = wait([&] { return reg.run_done_count() >= static_cast<uint64_t>(c.apps); });
    uint64_t failures = 0, retries = 0, retry_ok = 0, retry_fail = 0;
    uint64_t pub_ns = 0, writer_busy = 0, route_busy = 0, bp_rejected = 0, other_fail = 0;
    uint64_t lf_during_hf_rest = 0;

    auto send_with_policy = [&](size_t t, const std::vector<uint8_t>& pkt, bool is_low,
                                uint64_t& loc_fail, uint64_t& loc_ret, uint64_t& loc_ret_ok, uint64_t& loc_ret_fail,
                                uint64_t& loc_wb, uint64_t& loc_rb, uint64_t& loc_bp, uint64_t& loc_of) {
        const auto a = steady_now_ns();
        auto result = routes[t]->trySendStoredPacket(bridge, pkt.data(), pkt.size(), false, udp);
        bool did_retry = false;
        const uint64_t budget_ns = static_cast<uint64_t>(c.send_retry_budget_us) * 1000ULL;
        for (uint32_t attempt = 0;
             !result.complete() && result.retryable() && attempt < c.send_retry_limit &&
             steady_now_ns() - a < budget_ns;
             ++attempt) {
            did_retry = true;
            ++loc_ret;
            if (result.status == SendStatus::Backpressure) std::this_thread::sleep_for(std::chrono::microseconds(200));
            else std::this_thread::yield();
            result = routes[t]->trySendStoredPacket(bridge, pkt.data(), pkt.size(), false, udp);
        }
        if (!is_low) api.record_ns(steady_now_ns() - a);
        if (result.complete()) {
            if (did_retry) ++loc_ret_ok;
            return true;
        }
        ++loc_fail;
        if (did_retry) ++loc_ret_fail;
        switch (result.status) {
            case SendStatus::WriterBusy:   ++loc_wb; break;
            case SendStatus::RouteBusy:    ++loc_rb; break;
            case SendStatus::Backpressure: ++loc_bp; break;
            default:                       ++loc_of; break;
        }
        return false;
    };

    const uint64_t start = steady_now_ns();
    if (ready && pub) {
        if (p.burstMode()) {
            std::atomic<bool> hf_in_rest{false};
            uint64_t lf_fail = 0, lf_ret = 0, lf_ret_ok = 0, lf_ret_fail = 0;
            uint64_t lf_wb = 0, lf_rb = 0, lf_bp = 0, lf_of = 0;
            uint64_t lf_sent_cnt = 0;
            const uint64_t lc = p.lowCount(id);
            const size_t lt = static_cast<size_t>(p.lowTopic(id));
            const uint64_t lf_dur_ns = p.effectiveDurationSec() * 1000000000ULL;

            std::thread lf_thr([&] {
                std::vector<uint8_t> lpkt;
                for (uint64_t lseq = 0; lseq < lc; ++lseq) {
                    if (reg.is_stop_all_requested() || g_sig_stop.load()) break;
                    const uint64_t target_ns = start + (lseq * lf_dur_ns) / std::max<uint64_t>(1, lc);
                    pace_until_ns(target_ns, c.pace_quantum_us);
                    fill_data_packet(lpkt, static_cast<uint32_t>(id + 1), current_pid(), sock.port,
                                     topology_hash(static_cast<int>(lt)), lseq + 1, 256u, 0, VerifyMode::FAST64);
                    if (send_with_policy(lt, lpkt, true, lf_fail, lf_ret, lf_ret_ok, lf_ret_fail,
                                         lf_wb, lf_rb, lf_bp, lf_of)) {
                        ++lf_sent_cnt;
                        if (hf_in_rest.load(std::memory_order_acquire)) ++lf_during_hf_rest;
                    }
                }
            });

            const uint64_t per_cyc = p.countPerCycle(id);
            uint64_t seq = 0;
            std::vector<uint8_t> hpkt;
            if (per_cyc > 0) {
                for (int cyc = 0; cyc < c.topo_burst_cycles; ++cyc) {
                    if (reg.is_stop_all_requested() || g_sig_stop.load()) break;
                    hf_in_rest.store(false, std::memory_order_release);
                    for (uint64_t k = 0; k < per_cyc; ++k) {
                        if (reg.is_stop_all_requested() || g_sig_stop.load()) break;
                        const size_t t = static_cast<size_t>(p.hfTopic(seq));
                        const uint64_t n = ++seq;
                        fill_data_packet(hpkt, static_cast<uint32_t>(id + 1), current_pid(), sock.port,
                                         topology_hash(static_cast<int>(t)), n, c.size, 0, VerifyMode::FAST64);
                        if (send_with_policy(t, hpkt, false, failures, retries, retry_ok, retry_fail,
                                             writer_busy, route_busy, bp_rejected, other_fail)) {
                            ++sent[t];
                        }
                    }
                    if (cyc + 1 < c.topo_burst_cycles && c.rest_ms > 0) {
                        hf_in_rest.store(true, std::memory_order_release);
                        std::this_thread::sleep_for(std::chrono::milliseconds(c.rest_ms));
                        hf_in_rest.store(false, std::memory_order_release);
                    }
                }
            }
            lf_thr.join();
            sent[lt]     += lf_sent_cnt;
            failures     += lf_fail;
            retries      += lf_ret;
            retry_ok     += lf_ret_ok;
            retry_fail   += lf_ret_fail;
            writer_busy  += lf_wb;
            route_busy   += lf_rb;
            bp_rejected  += lf_bp;
            other_fail   += lf_of;
            pub_ns = steady_now_ns() - start;
        } else {
            const uint64_t duration = static_cast<uint64_t>(c.duration_s) * 1000000000ULL;
            const uint64_t count = p.count(id), lc = p.lowCount(id);
            uint64_t seq = 0, lseq = 0; std::vector<uint8_t> packet;
            while (seq < count || lseq < lc) {
                if (reg.is_stop_all_requested() || steady_now_ns() - start > duration + 2000000000ULL) break;
                const uint64_t hd = seq < count ? seq * duration / count : UINT64_MAX;
                const uint64_t ld = lseq < lc ? lseq * duration / lc : UINT64_MAX;
                const bool low = ld < hd; pace_until_ns(start + (low ? ld : hd), c.pace_quantum_us);
                const size_t t = static_cast<size_t>(low ? p.lowTopic(id) : p.hfTopic(seq));
                const uint64_t n = low ? ++lseq : ++seq;
                fill_data_packet(packet, static_cast<uint32_t>(id + 1), current_pid(), sock.port,
                                 topology_hash(static_cast<int>(t)), n, low ? 256u : c.size, 0, VerifyMode::FAST64);
                if (send_with_policy(t, packet, low, failures, retries, retry_ok, retry_fail,
                                     writer_busy, route_busy, bp_rejected, other_fail)) {
                    ++sent[t];
                }
            }
            pub_ns = steady_now_ns() - start;
        }
    }
    reg.mark_run_done();
    const bool finished = wait([&] { return reg.run_done_count() >= static_cast<uint64_t>(2 * c.apps); });
    std::this_thread::sleep_for(std::chrono::milliseconds(750));
    running.store(false, std::memory_order_release); const uint8_t b = DOORBELL_BYTE; udp(sock.port, &b, 1); reader.join();
    const auto res = get_self_resource_usage();
    const auto ov = bridge.overrunCount(), sk = bridge.overrunSkippedMsgs();
    const auto db = bridge.doorbellSentCount(), nf = bridge.failedNotifications(), rec_db = bridge.recoveredNotifications();
    const double db_avg = bridge.doorbellDelayAvgUs(), db_p99 = bridge.doorbellDelayP99Us(), db_max = bridge.doorbellDelayMaxUs();
    bridge.stop();
    std::ofstream out(c.stats_file); if (!out) return 1;
    out << "NODE " << id << ' ' << (ready && finished) << ' ' << failures << ' ' << dup << ' ' << bad << ' ' << wrong << ' '
        << ov << ' ' << sk << ' ' << (res.cpu_us >= res0.cpu_us ? res.cpu_us - res0.cpu_us : 0) << ' ' << res.pss_kb << ' '
        << pub_ns << ' ' << db << ' ' << nf << ' ' << writer_busy << ' ' << route_busy << ' ' << bp_rejected << ' ' << other_fail << ' '
        << retries << ' ' << retry_ok << ' ' << retry_fail << ' ' << rec_db << ' ' << lf_during_hf_rest << ' '
        << std::fixed << std::setprecision(2) << db_avg << ' ' << db_p99 << ' ' << db_max << '\n';
    for (size_t t = 0; t < nt; ++t) out << "TOPIC " << t << ' ' << sent[t] << ' ' << received[t] << ' ' << targets[t] << '\n';
    out << "API "; api.write_compact(out); out << '\n';
    out << "LAT "; latency.write_compact(out); out << '\n';
    out << "HFLAT "; hf_latency.write_compact(out); out << '\n';
    out << "LFLAT "; lf_latency.write_compact(out); out << '\n';
    for (const auto& s : subs) reg.unregister_port(s.first, sock.port);
    return 0;
}

int run_topology(const Config& c) {
    if (!valid_topology(c)) { std::cerr << "Invalid topology configuration\n"; return 1; }
    const TopologyPlan p{c};
    ShmMapping::unlink_posix_if_needed(c.domain_id); PeerRegistry::unlink_posix(c.domain_id);
    TopologySocket sock; PeerRegistry reg; IpcRingBridge host;
    if (!sock.open() || !reg.open(c.domain_id, true) || !host.start(c.domain_id, sock.port, true)) return 1;
    std::vector<ChildProc> children;
#ifdef _WIN32
    const std::string prefix = "shm_topology_";
#else
    const std::string prefix = stats_tmp_prefix("shm_topology_");
#endif
    const auto number = [](auto x) { return std::to_string(x); };
    for (int i = 0; i < c.apps; ++i) {
        const auto sf = prefix + number(c.domain_id) + "_" + number(i) + ".txt"; std::remove(sf.c_str());
        std::vector<std::string> args = {
            "--role", "topology-worker", "--domain", number(c.domain_id),
            "--apps", number(c.apps), "--hf-topics", number(c.hf_topics), "--overlap", number(c.overlap),
            "--pubs", number(c.pubs), "--lf-subs", number(c.lf_subs), "--idle-subs", number(c.idle_subs),
            "--node-index", number(i), "--rate", number(c.rate), "--count", number(c.count),
            "--duration", number(c.duration_s), "--size", number(c.size),
            "--coalesce-us", number(c.coalesce_us), "--coalesce-min-peers", number(c.coalesce_min_peers),
            "--bp-soft-pct", number(c.bp_soft_pct), "--pace-quantum-us", number(c.pace_quantum_us),
            "--writer-lock-wait-us", number(c.writer_lock_wait_us),
            "--send-retry-limit", number(c.send_retry_limit),
            "--send-retry-budget-us", number(c.send_retry_budget_us),
            "--topo-burst-cycles", number(c.topo_burst_cycles),
            "--rest-ms", number(c.rest_ms),
            "--stats-file", sf
        };
        if (c.topology_duplex) {
            args.insert(args.end(), {
                "--duplex", "--topo-hf-receivers", number(c.topo_hf_receivers),
                "--lf-topics", number(c.topo_lf_topics), "--lf-rate", number(c.topo_lf_rate),
                "--topology-layout", c.topo_layout
            });
        }
        children.push_back(spawn_self(c.exe_path, args, "topology", sf));
    }
    const uint64_t wait_s = p.effectiveDurationSec() + 90ULL;
    wait_children_parallel(children, static_cast<uint32_t>(wait_s * 1000ULL));
    bool pass = true;
    reg.request_stop_all();
    for (auto& child : children) if (child.alive) { pass = false; kill_child_hard(child); }
    const size_t nt = static_cast<size_t>(p.topics());
    std::vector<uint64_t> expected(nt), received(nt), sent(nt), planned(nt), members(nt);
    uint64_t duplex_nodes = 0;
    uint64_t fails = 0, retries = 0, retry_ok = 0, retry_fail = 0, rec_db = 0, lf_rest = 0;
    uint64_t dup = 0, bad = 0, wrong = 0, ov = 0, sk = 0, cpu = 0, pss = 0, idle_cpu = 0;
    uint64_t db = 0, nf = 0, max_pub = 0, missing = 0, route_mismatch = 0;
    uint64_t writer_busy = 0, route_busy = 0, bp_rejected = 0, other_fail = 0;
    double max_db_avg = 0.0, max_db_p99 = 0.0, max_db_max = 0.0;
    LatencyHistogram api, lat, hflat, lflat;
    for (int i = 0; i < c.apps; ++i) {
        for (size_t t = 0; t < nt; ++t) {
            expected[t] += p.expected(i, static_cast<int>(t));
            if (p.member(i, static_cast<int>(t))) ++members[t];
            planned[t] += p.topicCount(i, static_cast<int>(t));
        }
        const auto& child = children[static_cast<size_t>(i)];
        std::ifstream in(child.stats_file); std::string line, tag;
        bool header = false, got_api = false, got_lat = false, got_hf = false, got_lf = false;
        uint64_t node_sent = 0, node_recv = 0; std::vector<bool> got(nt, false);
        while (std::getline(in, line)) {
            std::istringstream row(line); row >> tag;
            if (tag == "NODE") {
                int id = 0, ready = 0;
                uint64_t f = 0, d = 0, b = 0, w = 0, o = 0, s = 0, u = 0, m = 0, tm = 0, door = 0, notify = 0;
                uint64_t wb = 0, rb = 0, bp = 0, of = 0, rt = 0, rok = 0, rfl = 0, rdb = 0, lfr = 0;
                double davg = 0.0, dp99 = 0.0, dmax = 0.0;
                if (header || !(row >> id >> ready >> f >> d >> b >> w >> o >> s >> u >> m >> tm >> door >> notify
                                >> wb >> rb >> bp >> of >> rt >> rok >> rfl >> rdb >> lfr >> davg >> dp99 >> dmax) || id != i) {
                    pass = false; continue;
                }
                header = true; pass = pass && ready != 0;
                fails += f; retries += rt; retry_ok += rok; retry_fail += rfl; rec_db += rdb; lf_rest += lfr;
                dup += d; bad += b; wrong += w; ov += o; sk += s; cpu += u; pss += m;
                db += door; nf += notify; writer_busy += wb; route_busy += rb; bp_rejected += bp; other_fail += of;
                max_pub = std::max(max_pub, tm);
                if (davg > max_db_avg) max_db_avg = davg;
                if (dp99 > max_db_p99) max_db_p99 = dp99;
                if (dmax > max_db_max) max_db_max = dmax;
                if (!c.topology_duplex && i >= c.apps - c.idle_subs) idle_cpu += u;
            } else if (tag == "TOPIC") {
                size_t t = 0; uint64_t send = 0, recv = 0, targets = 0;
                if (!(row >> t >> send >> recv >> targets) || t >= nt || got[t]) { pass = false; continue; }
                got[t] = true; sent[t] += send; received[t] += recv; node_sent += send; node_recv += recv;
                if (recv != p.expected(i, static_cast<int>(t)) || send != p.topicCount(i, static_cast<int>(t))) pass = false;
                if (p.publishes(i) && (!c.topology_duplex || p.topicCount(i, static_cast<int>(t)) > 0)) {
                    uint64_t want = 0;
                    for (int other = 0; other < c.apps; ++other) if (other != i && p.member(other, static_cast<int>(t))) ++want;
                    if (targets != want) ++route_mismatch;
                }
            } else if (tag == "API" || tag == "LAT" || tag == "HFLAT" || tag == "LFLAT") {
                LatencyHistogram h; h.read_compact(row);
                if (tag == "API") { api.merge(h); got_api = true; }
                else if (tag == "LAT") { lat.merge(h); got_lat = true; }
                else if (tag == "HFLAT") { hflat.merge(h); got_hf = true; }
                else { lflat.merge(h); got_lf = true; }
            }
        }
        if (!header || !got_api || !got_lat || !got_hf || !got_lf || std::find(got.begin(), got.end(), false) != got.end()) { ++missing; pass = false; }
        if (node_sent > 0 && node_recv > 0) ++duplex_nodes;
        in.close(); std::remove(child.stats_file.c_str());
    }
    pass = pass && missing == 0 && fails == 0 && dup == 0 && bad == 0 && wrong == 0 && ov == 0 && sk == 0 && route_mismatch == 0;
    const uint64_t hp = std::accumulate(sent.begin(), sent.begin() + c.hf_topics, 0ULL);
    const bool rate_met = p.burstMode()
        ? (hp == p.total())
        : (hp * 100 >= p.total() * 99 && max_pub <= static_cast<uint64_t>(c.duration_s) * 1010000000ULL);
    const bool lf_rest_ok = (!p.burstMode() || c.topo_burst_cycles < 2 || c.pubs == 0 || c.rest_ms < 200 || lf_rest > 0);
    pass = pass && rate_met && lf_rest_ok && hp == p.total() && (!c.topology_duplex || duplex_nodes == static_cast<uint64_t>(c.apps));
    for (size_t t = 0; t < nt; ++t) {
        const bool ok = expected[t] == received[t] && planned[t] == sent[t];
        pass = pass && ok;
        std::cout << "PERF_JSON {\"test\":\"topology_topic\",\"apps\":" << c.apps << ",\"pubs\":" << c.pubs
          << ",\"duplex\":" << (c.topology_duplex ? "true" : "false") << ",\"layout\":\"" << c.topo_layout << "\""
          << ",\"hf_receivers\":" << p.hfReceivers() << ",\"lf_topics\":" << p.lowTopics()
          << ",\"lf_rate_max_per_app\":" << (c.topology_duplex ? c.topo_lf_rate : 0)
          << ",\"topics\":" << c.hf_topics << ",\"overlap\":" << c.overlap << ",\"rate\":" << c.rate
          << ",\"burst_cycles\":" << c.topo_burst_cycles << ",\"rest_ms\":" << c.rest_ms
          << ",\"duration_s\":" << p.effectiveDurationSec() << ",\"coalesce_min_peers\":" << c.coalesce_min_peers
          << ",\"topic\":" << t << ",\"channel\":\"" << (t >= static_cast<size_t>(c.hf_topics) ? "udp" : "shm") << "\""
          << ",\"members\":" << members[t] << ",\"target\":" << planned[t] << ",\"published\":" << sent[t]
          << ",\"expected\":" << expected[t] << ",\"received\":" << received[t]
          << ",\"pass\":" << (ok ? "true" : "false") << "}\n";
    }
    std::cout << "PERF_JSON {\"test\":\"topology\",\"apps\":" << c.apps << ",\"pubs\":" << c.pubs
      << ",\"duplex\":" << (c.topology_duplex ? "true" : "false") << ",\"layout\":\"" << c.topo_layout << "\""
      << ",\"hf_receivers\":" << p.hfReceivers() << ",\"lf_topics\":" << p.lowTopics()
      << ",\"lf_rate_max_per_app\":" << (c.topology_duplex ? c.topo_lf_rate : 0)
      << ",\"topics\":" << c.hf_topics << ",\"overlap\":" << c.overlap
      << ",\"lf_only\":" << (c.topology_duplex ? c.apps - c.pubs : c.lf_subs)
      << ",\"idle\":" << (c.topology_duplex ? 0 : c.idle_subs)
      << ",\"rate\":" << c.rate << ",\"burst_cycles\":" << c.topo_burst_cycles << ",\"rest_ms\":" << c.rest_ms
      << ",\"duration_s\":" << p.effectiveDurationSec() << ",\"coalesce_min_peers\":" << c.coalesce_min_peers
      << ",\"writer_lock_wait_us\":" << c.writer_lock_wait_us << ",\"retry_limit\":" << c.send_retry_limit
      << ",\"duplex_nodes\":" << duplex_nodes
      << ",\"hf_p99_us\":" << hflat.percentile_us(.99) << ",\"hf_p999_us\":" << hflat.percentile_us(.999)
      << ",\"lf_p99_us\":" << lflat.percentile_us(.99) << ",\"lf_p999_us\":" << lflat.percentile_us(.999)
      << ",\"hf_target\":" << p.total()
      << ",\"hf_expected\":" << std::accumulate(expected.begin(), expected.begin() + c.hf_topics, 0ULL)
      << ",\"hf_received\":" << std::accumulate(received.begin(), received.begin() + c.hf_topics, 0ULL)
      << ",\"lf_target\":" << std::accumulate(planned.begin() + c.hf_topics, planned.end(), 0ULL)
      << ",\"lf_published\":" << std::accumulate(sent.begin() + c.hf_topics, sent.end(), 0ULL)
      << ",\"lf_expected\":" << std::accumulate(expected.begin() + c.hf_topics, expected.end(), 0ULL)
      << ",\"lf_received\":" << std::accumulate(received.begin() + c.hf_topics, received.end(), 0ULL)
      << ",\"lf_during_hf_rest\":" << lf_rest
      << ",\"published\":" << hp << ",\"rate_met\":" << (rate_met ? "true" : "false")
      << ",\"pub_ms\":" << static_cast<double>(max_pub) / 1e6
      << ",\"expected\":" << std::accumulate(expected.begin(), expected.end(), 0ULL)
      << ",\"received\":" << std::accumulate(received.begin(), received.end(), 0ULL)
      << ",\"writer_busy\":" << writer_busy << ",\"route_busy\":" << route_busy
      << ",\"bp_rejected\":" << bp_rejected << ",\"other_fail\":" << other_fail
      << ",\"send_failures\":" << fails << ",\"send_retries\":" << retries
      << ",\"retry_success\":" << retry_ok << ",\"retry_fail\":" << retry_fail
      << ",\"duplicates\":" << dup << ",\"corrupt\":" << bad << ",\"wrong_topic\":" << wrong
      << ",\"overrun_events\":" << ov << ",\"overrun_skipped\":" << sk
      << ",\"missing_nodes\":" << missing << ",\"route_mismatch\":" << route_mismatch
      << ",\"api_avg_us\":" << api.avg_us() << ",\"api_p99_us\":" << api.percentile_us(.99)
      << ",\"api_max_us\":" << api.max_us()
      << ",\"avg_us\":" << lat.avg_us() << ",\"p99_us\":" << lat.percentile_us(.99)
      << ",\"p999_us\":" << lat.percentile_us(.999)
      << ",\"doorbells\":" << db << ",\"notification_failures\":" << nf
      << ",\"recovered_notifications\":" << rec_db
      << ",\"doorbell_delay_avg_us\":" << max_db_avg
      << ",\"doorbell_delay_p99_us\":" << max_db_p99
      << ",\"doorbell_delay_max_us\":" << max_db_max
      << ",\"cpu_us\":" << cpu << ",\"idle_cpu_us\":" << idle_cpu
      << ",\"total_pss_kb\":" << pss << ",\"pass\":" << (pass ? "true" : "false") << "}\n";
    host.stop(); reg.close(); ShmMapping::unlink_posix_if_needed(c.domain_id); PeerRegistry::unlink_posix(c.domain_id);
    return pass ? 0 : 1;
}
