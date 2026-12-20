# EventScale — measured performance report

## Final reproducible local HTTP burst tests

Environment: Linux-6.18.64-x86_64-with-glibc2.41; Python 3.12.16; 9 logical CPUs visible; one Uvicorn process; SQLite WAL; load generator shares the host. Fresh server/database per trial. Two repetitions per level. Each distinct synthetic customer opens one request at the same time. No real emails were sent during stress. No injected delays or artificial failures. The client gives up after 2 seconds; service-level objective (SLA) is at least 99% successful responses, successful-response p95 ≤ 1 second. Latencies include TCP connection/request processing. Timeout does not necessarily mean booking rolled back; inventory audited after drain.

**Headline:** 250 → 500 concurrent customers meeting the SLA in both runs (2×). At 1,000 simultaneous bookings, baseline delivered 515/2,000 successful responses across two runs (25.75%); optimized delivered 2,000/2,000 (100%). P95 at 500 fell from mean 1,692.32 ms to 693.71 ms (59.0% reduction). 1,000 is the largest final tested level; it exceeded the 1-second p95 SLA even after optimization. This is not a hosted capacity guarantee.

## Booking stress (each cell gives run 1 / run 2)

| Concurrent customers | Baseline successful | Optimized successful | Baseline p95 ms | Optimized p95 ms | Baseline drops | Optimized drops |
|---:|---:|---:|---:|---:|---:|---:|
| 50 | 50 / 50 | 50 / 50 | 197.13 / 261.64 | 52.03 / 67.29 | 0 / 0 | 0 / 0 |
| 100 | 100 / 100 | 100 / 100 | 451.99 / 529.83 | 178.12 / 164.06 | 0 / 0 | 0 / 0 |
| 250 | 250 / 250 | 250 / 250 | 904.42 / 803.11 | 437.09 / 342.81 | 0 / 0 | 0 / 0 |
| 500 | 499 / 500 | 500 / 500 | 1752.69 / 1631.95 | 682.25 / 705.17 | 1 / 0 | 0 / 0 |
| 750 | 234 / 0 | 750 / 750 | 1973.43 / — | 1162.48 / 1268.88 | 516 / 750 | 0 / 0 |
| 1000 | 298 / 217 | 1000 / 1000 | 1964.36 / 1974.2 | 1518.51 / 1653.41 | 702 / 783 | 0 / 0 |

At 750 simultaneous customers the baseline dropped/timed out 516 and 750 responses; optimized completed every response (750/750) in both runs, but p95 exceeded 1s. At 1,000, all optimized responses finished within the 2s deadline; 702 and 783 baseline requests timed out. At 500, mean completed throughput was 246.45 → 596.86 responses/s (2.42×). At 1,000, 106.68 → 522.63 responses/s (4.90×). The exploratory 1,500/2,000 trials were client/server saturated and noisy; the first sweep is retained as exploratory evidence but may have residual load between levels, so the isolated final sweep is authoritative.

## Event-update fan-out
Each request updates the same event with 500 distinct existing customers. Measure HTTP acceptance and enqueueing, not provider delivery.

| Concurrent revisions | Baseline success | Optimized success | Baseline p95 ms | Optimized p95 ms | Jobs persisted per run (each mode) |
|---:|---:|---:|---:|---:|---:|
| 5 | 5 / 5 | 5 / 5 | 55.47 / 50.44 | 26.02 / 37.05 | 2500 / 2500 |
| 15 | 15 / 15 | 15 / 15 | 586.86 / 693.11 | 105.27 / 121.41 | 7500 / 7500 |
| 30 | 30 / 30 | 30 / 30 | 927.3 / 1009.22 | 510.56 / 281.12 | 15000 / 15000 |
| 60 | 60 / 60 | 60 / 60 | 1244.91 / 1024.54 | 688.87 / 1032.63 | 30000 / 30000 |

Both modes successfully enqueued all event updates at the tested levels, but repeatable 1s p95 SLA improved from 15 to 30 concurrent revisions (2×). At 30 concurrent updates, mean p95 improved 968.26 → 395.84 ms (59.1% lower). At 60 concurrent updates, each run inserted 30,000 distinct queued notifications; optimized had one run slightly above 1s p95. No real emails were sent to synthetic addresses.

## Correctness and limitations
- All 40 final trials had sold quantity equal to persisted booking quantity; no overselling or loss of transactional inventory consistency observed. Separate 40-request/10-ticket and duplicate-request tests passed.
- 16 integration test executions (8 baseline + 8 optimized) passed locally on SQLite. Provider contract was tested with HTTP mock; real Resend delivery is still pending verified sender credentials and live hosting.
- PostgreSQL support is implemented and CI is configured but PostgreSQL was not installed/tested in the local environment. Cloud benchmark numbers are not claimed.
- This is burst capacity, not steady-state sustained throughput. A 2s timeout is a client deadline rather than proof of dropped database writes. Some timed-out bookings committed; use same idempotency key to retrieve original result.
- Absolute performance depends on CPU, database, network, connection setup, other workloads and provider rate limits. No tests target unrelated or production systems.
- Future work: dedicated workers, PostgreSQL connection pooling, partitioned writers, sustained mixed workloads and alerting.

## Reproduce
`python -m benchmarks.stress --levels 50,100,250,500,750,1000 --updates 5,15,30,60 --repeats 2`
Raw: [results.json](benchmarks/results.json), [console.log](benchmarks/console.log). Exploratory results are retained separately for transparency.
