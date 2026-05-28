// S3 compaction copy benchmark.
//
// One-off throwaway benchmark for slabfs GC planning. Measures sustained
// COPY/sec for many small (64 KiB) objects in a content-addressed
// prefix layout, sweeping concurrency and destination-prefix spread.
//
// Modes:
//   populate -bucket B -count N        — create N x 64 KiB objects under
//                                        chunks/{ab}/{cd}/{hex64}
//   benchmark -bucket B -conc K -spread {256|1} -dest DEST
//                                      — copy chunks/* into DEST/* via
//                                        server-side CopyObject at
//                                        concurrency K
//   cleanup -bucket B -prefix P        — delete everything under P/
//
// Reports a single Markdown row per run on stdout.
package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

const objectSize = 64 * 1024

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	mode := os.Args[1]
	os.Args = append([]string{os.Args[0]}, os.Args[2:]...)

	switch mode {
	case "populate":
		runPopulate()
	case "benchmark":
		runBenchmark()
	case "cleanup":
		runCleanup()
	default:
		usage()
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: compaction-bench {populate|benchmark|cleanup} [flags]")
	os.Exit(2)
}

// ----- Shared S3 client construction -------------------------------------

// newClient returns an S3 client tuned for high-concurrency small-object
// workloads. MaxIdleConnsPerHost and MaxConnsPerHost are explicitly raised
// to avoid the default low pool silently capping throughput.
func newClient(ctx context.Context, region string, concurrency int) *s3.Client {
	pool := concurrency
	if pool < 100 {
		pool = 100
	}
	// Heuristic: pool one connection per in-flight request plus a buffer.
	pool = pool + pool/4

	transport := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		// Raise both since all requests go to one host (the bucket endpoint).
		MaxIdleConns:        pool,
		MaxIdleConnsPerHost: pool,
		MaxConnsPerHost:     pool,
		IdleConnTimeout:     90 * time.Second,
		ForceAttemptHTTP2:   true,
	}

	httpClient := awshttp.NewBuildableClient().WithTransportOptions(func(t *http.Transport) {
		t.MaxIdleConns = transport.MaxIdleConns
		t.MaxIdleConnsPerHost = transport.MaxIdleConnsPerHost
		t.MaxConnsPerHost = transport.MaxConnsPerHost
		t.IdleConnTimeout = transport.IdleConnTimeout
		t.ForceAttemptHTTP2 = transport.ForceAttemptHTTP2
	})

	cfg, err := config.LoadDefaultConfig(ctx,
		config.WithRegion(region),
		config.WithHTTPClient(httpClient),
		// Generous retries on SlowDown. SDK default is 3 attempts; bump
		// for sustained pressure runs so we count 503s but don't fail.
		config.WithRetryMaxAttempts(8),
	)
	if err != nil {
		log.Fatalf("load aws config: %v", err)
	}
	return s3.NewFromConfig(cfg)
}

// ----- Populate ----------------------------------------------------------

func runPopulate() {
	fs := flag.NewFlagSet("populate", flag.ExitOnError)
	bucket := fs.String("bucket", "", "S3 bucket")
	region := fs.String("region", "eu-north-1", "S3 region")
	count := fs.Int("count", 164000, "number of 64 KiB objects to create")
	conc := fs.Int("conc", 500, "concurrent PUT workers")
	createBucket := fs.Bool("create-bucket", false, "create the bucket first (one-time)")
	fs.Parse(os.Args[1:])
	if *bucket == "" {
		log.Fatal("-bucket required")
	}

	raiseFDLimit()
	ctx := context.Background()
	cli := newClient(ctx, *region, *conc)

	if *createBucket {
		mustCreateBucket(ctx, cli, *bucket, *region)
	}

	log.Printf("populate: bucket=%s region=%s count=%d conc=%d objectSize=%d",
		*bucket, *region, *count, *conc, objectSize)

	type job struct{ idx int }
	jobs := make(chan job, *conc*2)
	var wg sync.WaitGroup
	var put atomic.Int64
	var failures atomic.Int64
	var latencyNs latencyRecorder
	latencyNs.init(*count)

	start := time.Now()
	for w := 0; w < *conc; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// Per-worker random buffer pool — content varies per object
			// so we don't end up with duplicate hashes that collide on
			// the same prefix and rate-limit us against ourselves.
			buf := make([]byte, objectSize)
			for j := range jobs {
				_, _ = rand.Read(buf)
				sum := sha256.Sum256(buf)
				hexHash := hex.EncodeToString(sum[:])
				key := fmt.Sprintf("chunks/%s/%s/%s",
					hexHash[0:2], hexHash[2:4], hexHash)
				t0 := time.Now()
				_, err := cli.PutObject(ctx, &s3.PutObjectInput{
					Bucket: aws.String(*bucket),
					Key:    aws.String(key),
					Body:   bytesReader(buf),
				})
				latencyNs.record(time.Since(t0))
				if err != nil {
					n := failures.Add(1)
					if n <= 5 {
						log.Printf("PUT failed (job=%d): %v", j.idx, err)
					}
					continue
				}
				if c := put.Add(1); c%10000 == 0 {
					log.Printf("populate: %d / %d in %s",
						c, *count, time.Since(start).Truncate(time.Second))
				}
			}
		}()
	}
	for i := 0; i < *count; i++ {
		jobs <- job{idx: i}
	}
	close(jobs)
	wg.Wait()

	elapsed := time.Since(start)
	p50, p99 := latencyNs.percentiles(0.50, 0.99)
	log.Printf("populate complete: %d puts in %s = %.0f PUT/sec; failures=%d; p50=%s p99=%s",
		put.Load(), elapsed, float64(put.Load())/elapsed.Seconds(),
		failures.Load(), p50, p99)
}

// ----- Benchmark ---------------------------------------------------------

func runBenchmark() {
	fs := flag.NewFlagSet("benchmark", flag.ExitOnError)
	bucket := fs.String("bucket", "", "S3 bucket")
	region := fs.String("region", "eu-north-1", "S3 region")
	conc := fs.Int("conc", 1000, "concurrent CopyObject workers")
	spread := fs.Int("spread", 256, "destination prefix spread (256 = same layout, 1 = single dest prefix)")
	srcPrefix := fs.String("src", "chunks/", "source prefix to read keys from (ends with /)")
	dstPrefix := fs.String("dst", "", "destination prefix (auto-generated if empty)")
	fs.Parse(os.Args[1:])
	if *bucket == "" {
		log.Fatal("-bucket required")
	}
	if *dstPrefix == "" {
		*dstPrefix = fmt.Sprintf("compacted-%d-c%d-s%d/", time.Now().Unix(), *conc, *spread)
	}

	raiseFDLimit()
	ctx := context.Background()
	cli := newClient(ctx, *region, *conc)

	log.Printf("benchmark: bucket=%s region=%s conc=%d spread=%d src=%s dst=%s",
		*bucket, *region, *conc, *spread, *srcPrefix, *dstPrefix)

	// 1) List all source keys first so the copy phase measures only copy
	//    time, not list time.
	keys, err := listAll(ctx, cli, *bucket, *srcPrefix)
	if err != nil {
		log.Fatalf("list: %v", err)
	}
	log.Printf("listed %d source keys in %s", len(keys), *srcPrefix)
	if len(keys) == 0 {
		log.Fatal("no source keys; populate first")
	}

	// 2) Copy phase
	type job struct{ src string }
	jobs := make(chan job, *conc*2)
	var wg sync.WaitGroup
	var copied atomic.Int64
	var slowDowns atomic.Int64
	var otherFailures atomic.Int64
	var lat latencyRecorder
	lat.init(len(keys))

	// Sample CPU usage every 250ms in the background.
	cpuStop := make(chan struct{})
	cpuDone := make(chan cpuSummary, 1)
	go sampleCPU(cpuStop, cpuDone)

	start := time.Now()
	for w := 0; w < *conc; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range jobs {
				dstKey := mapKey(j.src, *srcPrefix, *dstPrefix, *spread)
				t0 := time.Now()
				_, err := cli.CopyObject(ctx, &s3.CopyObjectInput{
					Bucket:     aws.String(*bucket),
					Key:        aws.String(dstKey),
					CopySource: aws.String(*bucket + "/" + j.src),
				})
				lat.record(time.Since(t0))
				if err != nil {
					// Inspect for SlowDown / 503. SDK retries already happened
					// (max 8 attempts above); a returned error means we ran out
					// of attempts. But we also want to count individual 503
					// events the SDK retried internally — those don't surface
					// here. The SDK doesn't expose retry counters by default,
					// so we count returned errors that smell like SlowDown.
					if isSlowDown(err) {
						slowDowns.Add(1)
					} else {
						otherFailures.Add(1)
						if otherFailures.Load() <= 5 {
							log.Printf("copy failed: %v", err)
						}
					}
					continue
				}
				if c := copied.Add(1); c%20000 == 0 {
					log.Printf("benchmark: %d / %d in %s (%.0f COPY/sec)",
						c, len(keys), time.Since(start).Truncate(time.Second),
						float64(c)/time.Since(start).Seconds())
				}
			}
		}()
	}
	for _, k := range keys {
		jobs <- job{src: k}
	}
	close(jobs)
	wg.Wait()
	elapsed := time.Since(start)
	close(cpuStop)
	cpu := <-cpuDone

	p50, p99 := lat.percentiles(0.50, 0.99)
	rate := float64(copied.Load()) / elapsed.Seconds()
	fmt.Println()
	fmt.Println("RESULT:")
	fmt.Printf("| %d | %d | %s | %.0f | %s | %s | %d | %.0f%% |\n",
		*conc, *spread, elapsed.Truncate(time.Millisecond),
		rate, p50.Truncate(time.Millisecond), p99.Truncate(time.Millisecond),
		slowDowns.Load(), cpu.meanPct)
	log.Printf("done: %d copied, %d retry-exhausted SlowDowns, %d other failures",
		copied.Load(), slowDowns.Load(), otherFailures.Load())
	log.Printf("cpu: mean=%.1f%% peak=%.1f%% samples=%d", cpu.meanPct, cpu.peakPct, cpu.samples)
}

// mapKey computes the destination key.
//   spread=256: preserve the chunks/{ab}/{cd}/{hash} sub-structure under dst.
//   spread=1:   put everything under <dst>all/<hash>.
func mapKey(srcKey, srcPrefix, dstPrefix string, spread int) string {
	// srcKey looks like "chunks/ab/cd/<hash>"
	tail := srcKey[len(srcPrefix):]
	if spread == 1 {
		// Use just the hash (last segment) for the destination filename so
		// names are unique without recreating the 2-hex/2-hex layout.
		// tail = "ab/cd/<hash>"
		last := tail
		for i := len(tail) - 1; i >= 0; i-- {
			if tail[i] == '/' {
				last = tail[i+1:]
				break
			}
		}
		return dstPrefix + "all/" + last
	}
	return dstPrefix + tail
}

// ----- Cleanup -----------------------------------------------------------

func runCleanup() {
	fs := flag.NewFlagSet("cleanup", flag.ExitOnError)
	bucket := fs.String("bucket", "", "S3 bucket")
	region := fs.String("region", "eu-north-1", "S3 region")
	prefix := fs.String("prefix", "", "prefix to delete (e.g. compacted-1700000000-c1000-s256/)")
	conc := fs.Int("conc", 200, "concurrent DELETE workers (used for bulk delete batching)")
	fs.Parse(os.Args[1:])
	if *bucket == "" || *prefix == "" {
		log.Fatal("-bucket and -prefix required")
	}

	raiseFDLimit()
	ctx := context.Background()
	cli := newClient(ctx, *region, *conc)

	log.Printf("cleanup: bucket=%s prefix=%s", *bucket, *prefix)
	keys, err := listAll(ctx, cli, *bucket, *prefix)
	if err != nil {
		log.Fatalf("list: %v", err)
	}
	log.Printf("found %d keys", len(keys))

	// DeleteObjects up to 1000 per request.
	const batch = 1000
	var deleted atomic.Int64
	start := time.Now()
	var wg sync.WaitGroup
	batches := make(chan []types.ObjectIdentifier, *conc)
	for w := 0; w < *conc; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for b := range batches {
				_, err := cli.DeleteObjects(ctx, &s3.DeleteObjectsInput{
					Bucket: aws.String(*bucket),
					Delete: &types.Delete{Objects: b, Quiet: aws.Bool(true)},
				})
				if err != nil {
					log.Printf("delete batch failed: %v", err)
					continue
				}
				deleted.Add(int64(len(b)))
			}
		}()
	}
	for i := 0; i < len(keys); i += batch {
		end := i + batch
		if end > len(keys) {
			end = len(keys)
		}
		ids := make([]types.ObjectIdentifier, 0, end-i)
		for _, k := range keys[i:end] {
			k := k
			ids = append(ids, types.ObjectIdentifier{Key: aws.String(k)})
		}
		batches <- ids
	}
	close(batches)
	wg.Wait()
	log.Printf("cleanup: deleted %d in %s", deleted.Load(), time.Since(start))
}

// ----- Helpers -----------------------------------------------------------

func mustCreateBucket(ctx context.Context, cli *s3.Client, bucket, region string) {
	_, err := cli.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(bucket)})
	if err == nil {
		log.Printf("bucket %s already exists; reusing", bucket)
		return
	}
	in := &s3.CreateBucketInput{Bucket: aws.String(bucket)}
	if region != "us-east-1" {
		in.CreateBucketConfiguration = &types.CreateBucketConfiguration{
			LocationConstraint: types.BucketLocationConstraint(region),
		}
	}
	if _, err := cli.CreateBucket(ctx, in); err != nil {
		log.Fatalf("create bucket %s: %v", bucket, err)
	}
	log.Printf("created bucket %s in %s", bucket, region)
}

func listAll(ctx context.Context, cli *s3.Client, bucket, prefix string) ([]string, error) {
	var keys []string
	var token *string
	for {
		out, err := cli.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
			Bucket:            aws.String(bucket),
			Prefix:            aws.String(prefix),
			ContinuationToken: token,
		})
		if err != nil {
			return nil, err
		}
		for _, o := range out.Contents {
			keys = append(keys, aws.ToString(o.Key))
		}
		if !aws.ToBool(out.IsTruncated) {
			break
		}
		token = out.NextContinuationToken
	}
	return keys, nil
}

func bytesReader(b []byte) io.ReadSeeker { return &byteReader{b: b} }

type byteReader struct {
	b []byte
	p int64
}

func (r *byteReader) Read(p []byte) (int, error) {
	if r.p >= int64(len(r.b)) {
		return 0, io.EOF
	}
	n := copy(p, r.b[r.p:])
	r.p += int64(n)
	return n, nil
}
func (r *byteReader) Seek(off int64, whence int) (int64, error) {
	var np int64
	switch whence {
	case io.SeekStart:
		np = off
	case io.SeekCurrent:
		np = r.p + off
	case io.SeekEnd:
		np = int64(len(r.b)) + off
	}
	r.p = np
	return r.p, nil
}

// latencyRecorder is a thread-safe append-only latency log with percentile
// extraction at the end. Capacity is pre-allocated to avoid amortised
// reallocations distorting the measurements.
type latencyRecorder struct {
	mu   sync.Mutex
	data []time.Duration
}

func (l *latencyRecorder) init(capacity int) {
	l.data = make([]time.Duration, 0, capacity)
}
func (l *latencyRecorder) record(d time.Duration) {
	l.mu.Lock()
	l.data = append(l.data, d)
	l.mu.Unlock()
}
func (l *latencyRecorder) percentiles(ps ...float64) (p50, p99 time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.data) == 0 {
		return 0, 0
	}
	cp := make([]time.Duration, len(l.data))
	copy(cp, l.data)
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	pick := func(p float64) time.Duration {
		idx := int(float64(len(cp)-1) * p)
		return cp[idx]
	}
	return pick(0.50), pick(0.99)
}

// isSlowDown returns true if err smells like a 503 / SlowDown from S3.
func isSlowDown(err error) bool {
	if err == nil {
		return false
	}
	var resp *smithyhttp.ResponseError
	if errors.As(err, &resp) && resp.HTTPStatusCode() == 503 {
		return true
	}
	s := err.Error()
	return strings.Contains(s, "SlowDown") ||
		strings.Contains(s, "Reduce your request rate") ||
		strings.Contains(s, "status code: 503")
}

// ----- CPU sampling ------------------------------------------------------

type cpuSummary struct {
	meanPct float64
	peakPct float64
	samples int
}

// sampleCPU reads /proc/stat at intervals and computes process CPU utilisation
// (this process across all cores, expressed as percent of one core).
func sampleCPU(stop <-chan struct{}, done chan<- cpuSummary) {
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	var prevTotal, prevProc uint64
	first := true
	var sum, peak float64
	var n int
	for {
		select {
		case <-stop:
			out := cpuSummary{samples: n}
			if n > 0 {
				out.meanPct = sum / float64(n)
				out.peakPct = peak
			}
			done <- out
			return
		case <-tick.C:
			total := readSystemCPU()
			proc := readProcCPU()
			if first {
				prevTotal, prevProc = total, proc
				first = false
				continue
			}
			dt := total - prevTotal
			dp := proc - prevProc
			prevTotal, prevProc = total, proc
			if dt == 0 {
				continue
			}
			// pct-of-all-cores = dp/dt * ncpu * 100. Report as % of one core
			// (capped at 100*ncpu).
			pct := float64(dp) / float64(dt) * float64(runtime.NumCPU()) * 100
			sum += pct
			if pct > peak {
				peak = pct
			}
			n++
		}
	}
}

func readSystemCPU() uint64 {
	b, err := os.ReadFile("/proc/stat")
	if err != nil {
		return 0
	}
	// First line: "cpu  user nice system idle iowait irq softirq steal guest guest_nice"
	var fields [10]uint64
	idx := 0
	var num uint64
	parsing := false
	skipped := false
	for i := 0; i < len(b); i++ {
		c := b[i]
		if c == '\n' {
			break
		}
		if c == ' ' || c == '\t' {
			if parsing {
				if !skipped {
					// First token is the "cpu" name; skip.
					skipped = true
				} else if idx < len(fields) {
					fields[idx] = num
					idx++
				}
				parsing = false
				num = 0
			}
			continue
		}
		if c >= '0' && c <= '9' {
			num = num*10 + uint64(c-'0')
			parsing = true
		}
	}
	if parsing && skipped && idx < len(fields) {
		fields[idx] = num
	}
	var total uint64
	for _, f := range fields {
		total += f
	}
	return total
}

func readProcCPU() uint64 {
	b, err := os.ReadFile("/proc/self/stat")
	if err != nil {
		return 0
	}
	// fields 14 (utime) and 15 (stime), zero-indexed -> 13, 14
	// /proc/[pid]/stat fields are space-separated but the comm (field 2)
	// can contain spaces and is parenthesised. Find the closing paren.
	end := -1
	for i := len(b) - 1; i >= 0; i-- {
		if b[i] == ')' {
			end = i
			break
		}
	}
	if end < 0 {
		return 0
	}
	rest := b[end+2:] // skip ") "
	// fields after comm: state, ppid, pgrp, session, tty_nr, tpgid, flags,
	// minflt, cminflt, majflt, cmajflt, utime, stime, ...
	// So utime is the 12th token after comm (1-indexed: state=1, ppid=2, ...).
	var num uint64
	parsing := false
	field := 0
	var utime, stime uint64
	for i := 0; i < len(rest); i++ {
		c := rest[i]
		if c == ' ' || c == '\n' {
			if parsing {
				field++
				switch field {
				case 12:
					utime = num
				case 13:
					stime = num
				}
				if field >= 13 {
					return utime + stime
				}
				num = 0
				parsing = false
			}
			continue
		}
		if c >= '0' && c <= '9' {
			num = num*10 + uint64(c-'0')
			parsing = true
		} else {
			// non-numeric tokens (state char etc) — reset
			num = 0
			parsing = false
		}
	}
	return utime + stime
}

// ----- Misc --------------------------------------------------------------

func raiseFDLimit() {
	var lim syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &lim); err == nil {
		want := uint64(65536)
		if lim.Max < want {
			want = lim.Max
		}
		lim.Cur = want
		_ = syscall.Setrlimit(syscall.RLIMIT_NOFILE, &lim)
	}
}

