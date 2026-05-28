# s3-compaction-bench

A throwaway throughput benchmark for **server-side `CopyObject`** at the small-object, content-addressed end of S3 workloads. Built to inform a GC/compaction architecture decision for [slabfs](https://github.com/TheRealSibasishBehera) (an S3-backed block storage engine for Firecracker microVMs), but the methodology and walls-we-hit are useful to anyone evaluating S3 copy throughput for many-small-object workloads.

**TL;DR**: from one Hetzner Helsinki box → eu-north-1, we sustain **~3,400 OK `CopyObject`/sec** before the client (not S3) saturates. The wall is SigV4 + TLS on the client side, not per-prefix rate limits.

See [`RESULTS.md`](RESULTS.md) for the full writeup, including extrapolation to 40 GiB volumes and the recommendation on packing vs. multi-host fan-out.

## What it measures

For a 10 GiB dataset (164,000 × 64 KiB objects) laid out content-addressed as `chunks/{2-hex}/{2-hex}/{full-sha256}` (256 top-level prefixes, uniform):

- Sustained `CopyObject`/sec at concurrency 100 / 500 / 1000 / 2000 / 4000
- p50 and p99 per-CopyObject latency
- 503 (SlowDown) count
- Client CPU usage during the run
- One pass with `spread=1` (single destination prefix) vs `spread=256` (mirror source layout), to test whether per-prefix rate limits dominate at this scale

## Results

| Concurrency | Dest spread | Wall-clock | Successful COPY/sec | OK % | p99 | Client CPU peak |
|:-----------:|:-----------:|-----------:|--------------------:|-----:|----:|----------------:|
| 100         | 256         | 129 s      | 1,270               | 100% | 139 ms | 34% |
| 500         | 256         | **58 s**   | **2,819**           | 100% | 1.75 s | 78% |
| 1000        | 256         | 64 s       | 2,518               | 98.7% | 3.56 s | 239% |
| 2000        | 256         | 50 s       | 3,148               | 96.1% | 2.53 s | 290% |
| 4000        | 256         | 44 s       | 3,390               | 91.0% | 3.79 s | 328% |
| 1000        | **1**       | 46 s       | 3,524               | 99.1% | 2.38 s | 264% |

`OK %` < 100% does **not** mean S3 503s. Every failure was client-side SDK retry-token exhaustion — the SDK consumed S3 retries internally and ran out of local budget. Zero `SlowDown` errors surfaced at any concurrency.

`Client CPU peak` is percent of one core; the Hetzner box has multiple cores, so 328% means ~3.3 cores saturated on SigV4 HMAC + TLS.

See [`RESULTS.md`](RESULTS.md) for the full analysis of which wall hit us and why.

## Build

Requires Go 1.22 or later. AWS credentials in `~/.aws/credentials` (or anything else the SDK's `LoadDefaultConfig` picks up).

```bash
go build -o bench ./...
```

## Run

```bash
# 1. Create the bucket and populate it with 164K x 64 KiB random objects.
#    Pick any globally-unique bucket name in your chosen region.
./bench populate -bucket MY-BUCKET -region eu-north-1 -count 164000 -conc 500 -create-bucket

# 2. Run the copy sweep. Each run uses a fresh destination prefix.
./bench benchmark -bucket MY-BUCKET -conc 100  -spread 256
./bench benchmark -bucket MY-BUCKET -conc 500  -spread 256
./bench benchmark -bucket MY-BUCKET -conc 1000 -spread 256
./bench benchmark -bucket MY-BUCKET -conc 2000 -spread 256
./bench benchmark -bucket MY-BUCKET -conc 4000 -spread 256
./bench benchmark -bucket MY-BUCKET -conc 1000 -spread 1    # single-prefix comparison

# 3. Clean up.
./bench cleanup -bucket MY-BUCKET -prefix chunks/
./bench cleanup -bucket MY-BUCKET -prefix compacted-
```

Each `benchmark` run prints a Markdown table row on stdout:

```
RESULT:
| 500 | 256 | 58.177s | 2819 | 77ms | 1.752s | 0 | 45% |
```

Columns: concurrency, spread, wall-clock, COPY/sec, p50, p99, 503s, client CPU mean.

## Cost

One full sweep is ~7 × 164K = ~1.15M PUT-priced requests. At eu-north-1 pricing (~$0.005 per 1,000 PUTs), about **$5.75** in API costs. Plus negligible storage if you remember to clean up.

## What this benchmark deliberately does NOT do

- It does not measure list-time. The `benchmark` command pre-lists all source keys before timing the copy phase.
- It does not test multi-region copy.
- It does not implement packing or any compaction logic — it's a pure copy-throughput probe.
- It does not measure cold connection-pool startup; all runs benefit from connection reuse within the process.
- It does not retry the client-abandoned requests on a second pass. Production code that needs guaranteed completion would track failures and retry them.

## Methodology notes

- **HTTP transport**: `MaxIdleConns`, `MaxIdleConnsPerHost`, `MaxConnsPerHost` all explicitly raised to `concurrency * 1.25`. The SDK default pool is small enough to silently cap throughput — see `newClient` in `main.go`.
- **SDK retries**: 8 attempts max (`WithRetryMaxAttempts(8)`). When the SDK's local retry token bucket depletes, requests fail with `failed to get rate limit token, retry quota exceeded` — these are counted as "other failures" in the output.
- **File descriptor limit**: `raiseFDLimit` bumps `RLIMIT_NOFILE` to 65,536 (or the hard limit, whichever is lower) at startup. Required for concurrency 1000+ on default Linux configs.
- **CPU sampling**: 250 ms-interval polling of `/proc/self/stat` and `/proc/stat` for process CPU as percent of one core, multiplied by core count.

## Artifacts

- `main.go` — the benchmark itself, single file
- `RESULTS.md` — full writeup with the walls-we-hit analysis and extrapolation
- `results-table.md` — just the results table from a full sweep
- `sweep.log` — raw stdout from a full sweep (bucket names redacted to `<bucket>`)
- `populate.log` — raw stdout from the 164K-object populate run

## License

MIT. See `LICENSE`.
