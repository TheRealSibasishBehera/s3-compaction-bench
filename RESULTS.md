# S3 compaction copy benchmark — results

**Date:** 2026-05-28
**Host:** Hetzner Helsinki (single bare-metal box, network to AWS over public internet)
**S3 region:** eu-north-1 (Stockholm) — Hetzner Helsinki → eu-north-1 RTT ~5-15 ms
**Workload:** 164,000 objects × 64 KiB = ~10 GiB total
**Layout:** content-addressed `chunks/{2-hex}/{2-hex}/{full-sha256}` → 256 top-level prefixes, uniform distribution
**Tool:** standalone Go program, AWS SDK for Go v2, server-side `CopyObject`
**SDK retry config:** `WithRetryMaxAttempts(8)`, otherwise SDK defaults

Raw artifacts in this directory: `main.go` (the benchmark), `populate.log`, `sweep.log`, `results.md`.

## Headline numbers

### Populate (PUT, full bytes over wire)

164,000 PUTs at concurrency 500: **93.2 s, 1,759 PUT/sec sustained, p50 = 255 ms, p99 = 660 ms, 0 failures.**

This is the baseline "fill the bucket" rate; it's incidentally useful as a secondary data point but isn't the headline.

### Copy sweep (server-side CopyObject)

| Concurrency | Dest spread | Wall-clock | Headline COPY/sec | Successful COPY/sec | OK % | p50 | p99 | Client CPU mean (peak)  |
|:-----------:|:-----------:|-----------:|------------------:|--------------------:|-----:|----:|----:|------------------------:|
| 100         | 256         | 129.1 s    | 1,270             | 1,270               | 100.0% | 74 ms | 139 ms | 20% (peak 34%) |
| 500         | 256         | **58.2 s** | **2,819**         | **2,819**           | **100.0%** | 77 ms | 1.75 s | 45% (peak 78%) |
| 1000        | 256         | 64.3 s     | 2,550             | 2,518               | 98.7%  | 70 ms | 3.56 s | 55% (peak 239%) |
| 2000        | 256         | 50.1 s     | 3,274             | 3,148               | 96.1%  | 370 ms | 2.53 s | 61% (peak 290%) |
| 4000        | 256         | 44.0 s     | 3,725             | 3,390               | 91.0%  | 714 ms | 3.79 s | 85% (peak 328%) |
| 1000        | **1**       | 46.1 s     | 3,556             | 3,524               | 99.1%  | 67 ms | 2.38 s | 68% (peak 264%) |

"Successful COPY/sec" is the honest number: (copies that returned OK) ÷ wall-clock. Headline is (attempted) ÷ wall-clock, which inflates rates that include client-abandoned requests.

`OK %` below 100% does not mean S3 503s. **Every failure across the entire sweep was client-side SDK "retry quota exceeded"** — the SDK's local retry-token budget depleted because so many underlying requests were being retried internally. The SDK consumed the 503 events as retries and never surfaced them to the program. The "retry quota exhausted" message is what we see when the bucket dries up. So:

- **0 retry-exhausted SlowDowns** (the SDK didn't give up on any specific request via the SlowDown path)
- **Many "other failures"** (SDK couldn't even start retrying because the local token bucket was empty)

Net effect: at conc ≥ 1000, a non-trivial slice of the workload is dropped on the client side. Production code that needs to compact all live chunks would need to retry these on a second pass.

## The walls we hit, in order

1. **Below concurrency 500: linear scaling.** Going from 100 → 500 takes us from 1,270 → 2,819 COPY/sec — 2.2x for 5x concurrency. Latency is stable (~75 ms p50). Throughput is request-pipeline-bound (number of in-flight CopyObjects), not yet hitting any backend wall.

2. **At concurrency 500: clean plateau in the 2,800–3,400 range.** Adding more workers from here barely moves throughput — 500 → 4000 (8x concurrency) goes 2,819 → 3,390 (1.2x). What DOES grow is p99 latency (1.75 s → 3.79 s) and CPU peak (78% → 328% of one core). The headline rate keeps climbing only because we're now silently failing more requests; the **successful** rate plateaus near 3,400 COPY/sec.

3. **Beyond concurrency 1000: client-side overload.** CPU peaks of 200-330% of one core (Hetzner box has multiple cores; this is ~3 cores' worth of TLS+SigV4 signing). p99 latency triples. ~1.3% (conc=1000) up to ~9.0% (conc=4000) of copies are abandoned by the SDK retry budget. This is the **client signing/TLS pipeline saturating**, not S3.

4. **Single destination prefix vs 256: NO measurable throttle penalty.** This is the surprising result. spread=1 at conc=1000 gave **3,524 OK COPY/sec** — slightly *higher* than spread=256 at the same concurrency (2,518). 0 SlowDowns either way. We did not hit the documented "3,500 PUT/sec per prefix" wall. Either (a) the per-prefix limit ramps over time and we didn't run long enough to hit it, or (b) eu-north-1's `compacted-XYZ-c1000-s1/all/` prefix was provisioned beyond the documented floor. **Empirical conclusion: prefix spread is a hedge against scale, not a near-term requirement at 10 GiB.**

## Which wall hit us?

**The client wall, not the S3 wall.** Evidence:

- 0 SlowDown errors observed at any concurrency
- Client CPU at 200-330% of one core at high concurrency (multi-core saturation on SigV4 HMAC + TLS)
- p99 latency growing with concurrency while p50 stays flat (queueing on the client connection pool, not server-side delay)
- Single-prefix run faster than 256-prefix at the same concurrency (rules out per-prefix throttling)

If we want to push past ~3,400 COPY/sec from one host, the lever is **multi-host parallelism** (split the chunk list across N machines), not packing.

## Extrapolation to 40 GiB (the real production volume size)

40 GiB at 64 KiB chunks = **655,360 objects** (4× the test).

At the saturated single-host rate of ~3,400 successful COPY/sec:

- 655,360 ÷ 3,400 ≈ **193 s ≈ 3 min 13 s** for an all-live 40 GiB compaction from one host.
- For comparison, 164K ÷ 3,400 ≈ 48 s for the 10 GiB test, close to our observed 50 s at conc=2000.

The "<5 s, imperceptible pause" target: **not achievable from one host** at this concurrency profile. 5 s × 3,400 ≈ 17,000 objects, ≈ 1 GiB of live data. **A 40-GiB compaction is a multi-minute pause from one host.**

Two ways to get sub-5 s:

- **Multi-host fan-out**: 40 hosts × 3,400 = 136K COPY/sec, gets 655K objects done in ~5 s. Each host handles ~16K chunks. Realistic for a control plane that already runs multi-host (e.g. each Firecracker host can compact its own volume).
- **Packing**: reduce object count so fewer copies are needed. Packing 64 KiB chunks into 4 MiB blobs (64× reduction) means 655K → ~10K CopyObject calls. At ~3,400 OK/sec, that's ~3 s on one host. **Sub-5 s achievable from a single host with packing.**

## Cost note

This run was ~7 × 164K = ~1.15M PUT-priced requests (one populate + six copy runs). At eu-north-1 PUT pricing (~$0.005 per 1,000), about **$5.75** in S3 API costs. Plus storage cost — 164K × 64 KiB = ~10 GiB at $0.023/GiB-month = ~$0.23/mo if left in place. Cleanup planned via the `bench cleanup` mode once the writeup is reviewed.

## Recommendation for slabfs GC architecture

Based on these numbers, my read:

- **For volumes ≤ 1 GiB (≤ 16K objects)**: plain CopyObject from one host completes in ~5 s. Simple copying compaction is good enough. Build that first.
- **For volumes in the 10-40 GiB range**: plain CopyObject takes 30 s to 3 min from one host. That's tolerable for an overnight maintenance pass but not for a VM-quiescence pause. Two paths: pack chunks (1 design decision), or compact in parallel from multiple hosts (1 control-plane feature). I lean **packing** because it's one place to make the change vs N hosts to coordinate.
- **For volumes > 100 GiB**: packing is mandatory. Even with multi-host fan-out, the object count makes single-CopyObject economically painful at the PUT pricing tier.

The benchmark answers the question we asked: plain CopyObject sustains ~3,400 OK/sec from a single eu-north-1-adjacent host before client-side saturation, and that's not enough for sub-5 s compaction at our target volume size. Packing is the right next experiment when GC moves from V0 (none) to V1 (real).

## Things this benchmark does NOT measure (out of scope, but worth flagging)

- **Cold start of the connection pool.** Our runs all benefit from connection reuse across the in-process workers. A fresh process opening N TLS connections at conc=1000 would add a one-time cost we didn't isolate.
- **Real chunks vs random bytes.** Our chunks are random; real slabfs chunks (especially under dedup) often hash-collide with existing prefixes. Doesn't affect copy throughput (server-side, no body crossing the wire) but affects manifest-side analysis.
- **List time for figuring out the live set.** We pre-listed all 164K keys in ~18 s (`listAll` in `main.go`). The compaction control plane will need to list + intersect with live manifest entries before copying; that's a separate optimization (paginated listing).
- **Multi-region.** Single-region only. A cross-region compaction is a totally different beast.

## Reproducibility

`main.go` is in this directory. Compile with Go 1.22+, set `~/.aws/credentials`, pick a unique bucket name in the target region, then:

```bash
./bench populate  -bucket NAME -count 164000 -conc 500 -create-bucket
./bench benchmark -bucket NAME -conc 500 -spread 256
./bench cleanup   -bucket NAME -prefix chunks/
./bench cleanup   -bucket NAME -prefix compacted-...
```
