#include "boltkv.hpp"
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <iomanip>
#include <iostream>
#include <system_error>
#include <thread>
#include <vector>

using namespace std::chrono;

namespace {

void remove_if_exists(const std::string& path) {
    std::error_code ec;
    std::filesystem::remove(path, ec);
}

double run_workload(int threads, size_t ops_per_thread, double read_ratio, double* p99_us_out) {
    const std::string wal_file = "bench_" + std::to_string(threads) + ".wal";
    remove_if_exists(wal_file);

    double total_ops = static_cast<double>(threads) * static_cast<double>(ops_per_thread);
    double seconds = 0.0;
    std::vector<std::vector<double>> latencies(static_cast<size_t>(threads));

    {
        boltkv::Store::Config cfg;
        cfg.max_capacity = 50000;
        cfg.wal_path = wal_file;
        cfg.enable_wal = true;
        boltkv::Store store(cfg);

        // Pre-populate keys so reads hit warm entries immediately.
        for (int i = 0; i < 10000; ++i) {
            store.set("key_" + std::to_string(i), "val_" + std::to_string(i));
        }

        for (int t = 0; t < threads; ++t) {
            latencies[static_cast<size_t>(t)].reserve(ops_per_thread / 16 + 1);
        }

        std::vector<std::thread> pool;
        pool.reserve(static_cast<size_t>(threads));

        auto start = steady_clock::now();
        for (int t = 0; t < threads; ++t) {
            pool.emplace_back([&, t]() {
                uint64_t seed = 1337ULL * static_cast<uint64_t>(t + 1);
                for (size_t i = 0; i < ops_per_thread; ++i) {
                    seed = seed * 6364136223846793005ULL + 1442695040888963407ULL;
                    double r = static_cast<double>(seed & 0xFFFFULL) / 65536.0;
                    std::string k = "key_" + std::to_string(seed % 20000ULL);

                    auto t0 = steady_clock::now();
                    if (r < read_ratio) {
                        volatile auto res = store.get(k);
                        (void)res;
                    } else {
                        store.set(k, "payload_" + std::to_string(i));
                    }
                    auto t1 = steady_clock::now();

                    if (i % 16 == 0) {
                        latencies[static_cast<size_t>(t)].push_back(
                            duration<double, std::micro>(t1 - t0).count());
                    }
                }
            });
        }
        for (auto& th : pool) {
            th.join();
        }
        auto end = steady_clock::now();
        seconds = duration<double>(end - start).count();
    } // store destructor closes wal_out_ before file deletion on Windows

    remove_if_exists(wal_file);

    std::vector<double> all_lat;
    for (const auto& v : latencies) {
        all_lat.insert(all_lat.end(), v.begin(), v.end());
    }

    if (all_lat.empty()) {
        *p99_us_out = 0.0;
    } else {
        std::sort(all_lat.begin(), all_lat.end());
        size_t idx = static_cast<size_t>(static_cast<double>(all_lat.size() - 1) * 0.99);
        *p99_us_out = all_lat[idx];
    }

    return (seconds > 0.0) ? (total_ops / seconds) : 0.0;
}

} // namespace

int main() {
    const size_t ops_per_thread = 25000;
    std::cout << "Threads | ReadRatio | Throughput (ops/s) | P99 Latency (us)\n";
    std::cout << std::fixed << std::setprecision(2);

    for (int t : {1, 4, 8, 16}) {
        double p99 = 0.0;
        double ops = run_workload(t, ops_per_thread, 0.80, &p99);
        std::cout << std::setw(7) << t << " | "
                  << std::setw(9) << 0.80 << " | "
                  << std::setw(18) << static_cast<uint64_t>(ops) << " | "
                  << p99 << "\n";
    }

    // Measure WAL replay time on 100K mutations.
    const std::string replay_wal = "replay_100k.wal";
    remove_if_exists(replay_wal);

    {
        boltkv::Store::Config cfg;
        cfg.max_capacity = 200000;
        cfg.wal_path = replay_wal;
        cfg.enable_wal = true;
        boltkv::Store s(cfg);
        for (int i = 0; i < 100000; ++i) {
            s.set("k" + std::to_string(i), "v" + std::to_string(i));
        }
    }

    double replay_ms = 0.0;
    size_t recovered_keys = 0;
    {
        boltkv::Store::Config rcfg;
        rcfg.max_capacity = 200000;
        rcfg.wal_path = replay_wal;
        rcfg.enable_wal = true;

        auto r0 = steady_clock::now();
        boltkv::Store recovered(rcfg);
        auto r1 = steady_clock::now();

        replay_ms = duration<double, std::milli>(r1 - r0).count();
        recovered_keys = recovered.size();
    }

    remove_if_exists(replay_wal);

    std::cout << "WAL Replay (100K records): " << replay_ms
              << " ms | Recovered keys: " << recovered_keys << "\n";

    return 0;
}