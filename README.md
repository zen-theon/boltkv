## Benchmarks (Local)
Workload: 80% reads / 20% writes (`25,000` ops/thread, WAL enabled, MinGW `g++ -O3`).

| Threads | Throughput (ops/s) | P99 Latency (µs) |
|---:|---:|---:|
| 1 | 3,931,312 | 0.50 |
| 4 | 1,420,557 | 44.80 |
| 8 | 1,474,146 | 103.10 |
| 16 | 1,323,895 | 238.10 |

- **WAL Replay (100K records):** 28.65 ms (`100,000` keys recovered)
- **Takeaway:** Throughput plateaus past 4 threads due to exclusive `std::shared_mutex` contention on the 20% write path and LRU list mutations.