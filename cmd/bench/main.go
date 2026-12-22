// Command bench 是 gos3 元数据索引（LSM vs B+ 树）的压测负载生成器。
//
// 它通过 HTTP Basic 鉴权的管理接口（与 scripts/seed-random-bin.sh 同源）：
//   - seed：灌入 N 个对象（随机大小 / contentType / user-meta），填充索引；
//   - put：在时长内并发随机上传对象，测量端到端 PUT 延迟与吞吐；
//   - query：在时长内并发随机发索引查询，按 qtype 分开计时：
//     contentType / size_range / time_range / prefix / pointget / negative / sql；
//   - delete：并发删除已 seed 的对象（覆盖删除路径与二级索引摘除）。
//
// 每类指标都带 op + qtype 双 tag，避免把成本差一个数量级的查询混进同一个分位数。
// 指标复用 internal/metrics：在内存聚合 p50/p95/p99，周期推送到 InfluxDB，
// 用 -engine 区分 LSM / B+ 树两轮。
//
// 用法：
//
//	go run ./cmd/bench -engine=lsm -phase=seed,put,query,delete -count=50000 \
//	    -concurrency=32 -duration=60s -seed=42 -influx-url=http://127.0.0.1:8086
//
// -seed 固定后，key→大小/前缀/元数据的映射完全确定且与并发调度无关，
// 因此 LSM 与 B+ 树两轮拿到完全相同的 IO 压力与主键写入顺序（随机前缀打乱主键序）。
package main

import (
	"bytes"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kxj/gos3/internal/metrics"
)

// seedObjects 记录本轮 seed 的对象数，查询阶段的点查 key 范围由它决定。
var seedObjects int

var contentTypeSet = []string{
	"image/jpeg", "text/plain", "application/pdf", "video/mp4", "application/json",
}

// benchClient 复用连接、带 Basic 鉴权的 HTTP 客户端。
type benchClient struct {
	base   string
	user   string
	pass   string
	client *http.Client
}

func newBenchClient(base, user, pass string) *benchClient {
	return &benchClient{
		base: strings.TrimRight(base, "/"),
		user: user,
		pass: pass,
		client: &http.Client{
			Transport: &http.Transport{
				MaxIdleConnsPerHost: 256,
				MaxConnsPerHost:     256,
			},
		},
	}
}

func (c *benchClient) do(method, path string, body io.Reader, hdr map[string]string) (*http.Response, error) {
	req, err := http.NewRequest(method, c.base+path, body)
	if err != nil {
		return nil, err
	}
	req.SetBasicAuth(c.user, c.pass)
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	return c.client.Do(req)
}

func (c *benchClient) createBucket(name string) {
	resp, err := c.do(http.MethodPut, "/gos3/admin/buckets?name="+url.QueryEscape(name), nil, nil)
	if err == nil {
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}
}

func (c *benchClient) putObject(bucket, key string, payload []byte, contentType string, meta map[string]string) (int, error) {
	u := fmt.Sprintf("/gos3/admin/buckets/%s/objects/%s", url.PathEscape(bucket), url.PathEscape(key))
	hdr := map[string]string{"Content-Type": contentType}
	for k, v := range meta {
		hdr["X-Amz-Meta-"+k] = v
	}
	resp, err := c.do(http.MethodPut, u, bytes.NewReader(payload), hdr)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, resp.Body)
	return resp.StatusCode, nil
}

func (c *benchClient) search(bucket string, q url.Values) (int, string, error) {
	q.Set("bucket", bucket)
	resp, err := c.do(http.MethodGet, "/gos3/admin/catalog/search?"+q.Encode(), nil, nil)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, resp.Body)
	return resp.StatusCode, resp.Header.Get("X-Gos3-Catalog-Scan"), nil
}

func (c *benchClient) sql(query string) (int, error) {
	body := []byte(fmt.Sprintf(`{"query":%q}`, query))
	resp, err := c.do(http.MethodPost, "/gos3/admin/catalog/sql", bytes.NewReader(body), map[string]string{"Content-Type": "application/json"})
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, resp.Body)
	return resp.StatusCode, nil
}

func (c *benchClient) deleteObject(bucket, key string) (int, error) {
	u := fmt.Sprintf("/gos3/admin/buckets/%s/objects/%s", url.PathEscape(bucket), url.PathEscape(key))
	resp, err := c.do(http.MethodDelete, u, nil, nil)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, resp.Body)
	return resp.StatusCode, nil
}

// observe 记录一次客户端延迟，并按 qtype 细分（供看板定位是哪类查询在主导）。
func observe(tags map[string]string, d time.Duration, ok bool) {
	metrics.Observe("bench_client", tags, d)
	if !ok {
		metrics.Add("bench_client", tags, "errors", 1)
	}
}

// ---- 阶段 ----

func runSeed(c *benchClient, bucket string, count, concurrency, minSize, maxSize int, seed uint64, keyPrefix string) {
	c.createBucket(bucket)
	payload := make([]byte, maxSize)
	fillPayload(payload, 42)

	var keySeq atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < concurrency; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for {
				n := keySeq.Add(1)
				if n > int64(count) {
					return
				}
				key := seedKey(seed, n, keyPrefix)
				// size 由 (seed, n) 单独派生，worker 抢到哪个 n 不影响其大小。
				size := randInt(objectRand(seed, n), minSize, maxSize)
				ct := contentTypeSet[n%int64(len(contentTypeSet))]
				meta := map[string]string{"owner": fmt.Sprintf("user%d", n%10), "project": fmt.Sprintf("proj%d", n%5)}
				start := time.Now()
				code, err := c.putObject(bucket, key, payload[:size], ct, meta)
				tags := map[string]string{"op": "seed"}
				metrics.Observe("bench_client", tags, time.Since(start))
				if err != nil || code != http.StatusOK {
					metrics.Add("bench_client", tags, "errors", 1)
				} else {
					metrics.Add("bench_client", tags, "bytes", uint64(size))
				}
			}
		}(w)
	}
	wg.Wait()
	fmt.Printf("seed: %d objects uploaded\n", count)
}

func runPut(c *benchClient, bucket string, d time.Duration, concurrency, minSize, maxSize int, seed uint64, keyPrefix string) {
	payload := make([]byte, maxSize)
	fillPayload(payload, 1)

	var ops, errors atomic.Int64
	var bytesN atomic.Int64
	deadline := time.Now().Add(d)
	var wg sync.WaitGroup
	for w := 0; w < concurrency; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			r := rand.New(rand.NewPCG(seed, uint64(worker)+1000))
			var seq int64
			for time.Now().Before(deadline) {
				seq++
				// 随机前缀 + put 键：避免所有 put 键按写入序聚集在主键尾部。
				pref := r.Uint64N(1 << 32)
				key := fmt.Sprintf("%08x-put-%d-%d", pref, worker, seq)
				if keyPrefix != "" {
					key = fmt.Sprintf("%08x-%s-put-%d-%d", pref, keyPrefix, worker, seq)
				}
				size := randInt(r, minSize, maxSize)
				ct := contentTypeSet[r.IntN(len(contentTypeSet))]
				meta := map[string]string{"owner": fmt.Sprintf("user%d", r.IntN(10))}
				start := time.Now()
				code, err := c.putObject(bucket, key, payload[:size], ct, meta)
				tags := map[string]string{"op": "put"}
				metrics.Observe("bench_client", tags, time.Since(start))
				ops.Add(1)
				if err != nil || code != http.StatusOK {
					errors.Add(1)
					metrics.Add("bench_client", tags, "errors", 1)
				} else {
					bytesN.Add(int64(size))
					metrics.Add("bench_client", tags, "bytes", uint64(size))
				}
			}
		}(w)
	}
	wg.Wait()
	elapsed := time.Since(deadline.Add(-d)).Seconds()
	report("put", ops.Load(), errors.Load(), bytesN.Load(), elapsed)
}

// runQuery 在时长内并发随机发索引查询。
//
// 关键：按 qtype 打 tag 分别计时。改造前的版本把 contentType / 大小范围 / 时间范围 /
// 前缀 / SQL 混进一个 op=query 里，五类查询成本差一个数量级，混在一起既看不出
// 差异来自哪里，也给不出可解释的分位数。这里逐类分开，且补了两类对「有序结构」
// 最敏感的负载：pointget（主键定位 + 顺扫）与 negative（命中为空的负查询）。
func runQuery(c *benchClient, bucket string, d time.Duration, concurrency int, seed uint64, keyPrefix string) {
	var ops, errors atomic.Int64
	deadline := time.Now().Add(d)
	var wg sync.WaitGroup
	for w := 0; w < concurrency; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			r := rand.New(rand.NewPCG(seed, uint64(worker)+2000))
			for time.Now().Before(deadline) {
				start := time.Now()
				code := 0
				var err error
				var qtype string
				switch r.IntN(7) {
				case 0: // contentType 等值（二级索引，有序快路径）
					qtype = "content_type"
					ct := contentTypeSet[r.IntN(len(contentTypeSet))]
					q := url.Values{"contentType": {ct}, "limit": {"100"}}
					code, _, err = c.search(bucket, q)
				case 1: // 大小范围（size 分档索引，需物化重排）
					qtype = "size_range"
					q := url.Values{"minSize": {"1024"}, "maxSize": {"1048576"}, "limit": {"100"}}
					code, _, err = c.search(bucket, q)
				case 2: // 时间范围（time 索引，需物化重排）
					qtype = "time_range"
					after := time.Now().Add(-time.Hour).UTC().Format(time.RFC3339)
					q := url.Values{"after": {after}, "limit": {"100"}}
					code, _, err = c.search(bucket, q)
				case 3: // 前缀（bucket 主键扫描）：取随机键的前 2 位十六进制前缀
					qtype = "prefix"
					pk := seedKey(seed, int64(r.IntN(seedObjects)), keyPrefix)
					q := url.Values{"prefix": {pk[:2]}, "limit": {"100"}}
					code, _, err = c.search(bucket, q)
				case 4: // 点查：主键等值，有序结构的最理想场景
					qtype = "pointget"
					key := seedKey(seed, int64(r.IntN(seedObjects)), keyPrefix)
					q := url.Values{"key": {key}, "limit": {"10"}}
					code, _, err = c.search(bucket, q)
				case 5: // 负查询：命中必然为空，考察 Seek 定位与索引早停
					qtype = "negative"
					q := url.Values{"prefix": {fmt.Sprintf("zz-absent-%08d", r.IntN(1<<20))}, "limit": {"10"}}
					code, _, err = c.search(bucket, q)
				default: // SQL
					qtype = "sql"
					ct := contentTypeSet[r.IntN(len(contentTypeSet))]
					query := fmt.Sprintf("SELECT key,size FROM S3Object WHERE bucket = '%s' AND contentType = '%s' LIMIT 100", bucket, ct)
					code, err = c.sql(query)
				}
				tags := map[string]string{"op": "query", "qtype": qtype}
				ok := err == nil && code == http.StatusOK
				observe(tags, time.Since(start), ok)
				ops.Add(1)
				if !ok {
					errors.Add(1)
				}
			}
		}(w)
	}
	wg.Wait()
	elapsed := time.Since(deadline.Add(-d)).Seconds()
	report("query", ops.Load(), errors.Load(), 0, elapsed)
}

// runDelete 并发删除已 seed 的对象（每轮独立 key 空间，避免误删查询阶段的数据）。
// 删除是两套有序结构差异最大的操作（摘主键 + 摘 4 个二级索引 + promoteLatest 范围扫），
// 改造前的实验完全没有覆盖。
func runDelete(c *benchClient, bucket string, d time.Duration, concurrency, count int, seed uint64, keyPrefix string) {
	var ops, errors atomic.Int64
	var keySeq atomic.Int64
	deadline := time.Now().Add(d)
	var wg sync.WaitGroup
	for w := 0; w < concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for time.Now().Before(deadline) {
				n := keySeq.Add(1)
				if n > int64(count) {
					return
				}
				key := seedKey(seed, n, keyPrefix)
				start := time.Now()
				code, err := c.deleteObject(bucket, key)
				tags := map[string]string{"op": "delete"}
				ok := err == nil && code == http.StatusOK
				observe(tags, time.Since(start), ok)
				ops.Add(1)
				if !ok {
					errors.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(deadline.Add(-d)).Seconds()
	report("delete", ops.Load(), errors.Load(), 0, elapsed)
}

// ---- 工具 ----

// objectRand 把 (seed, 序号) 混合成独立的确定性随机流。
// 这样同一序号的对象在两轮（LSM / B+ 树）里大小完全相同，
// 且不受并发 worker 调度先后影响。
func objectRand(seed uint64, n int64) *rand.Rand {
	x := seed ^ (uint64(n) + 0x9e3779b97f4a7c15)
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	x ^= x >> 31
	return rand.New(rand.NewPCG(seed, x))
}

// seedKey 生成带确定性随机前缀的对象键：前缀打乱主键序，
// 避免按 obj-00000001 顺序写入时主键完全顺序追加、掩盖 B+ 树页分裂差异。
// keyPrefix 用于把不同轮次/不同压测批次隔离开，使重复测试可以在同一数据卷上叠加数据。
func seedKey(seed uint64, n int64, keyPrefix string) string {
	prefix := objectRand(seed, n).Uint64N(1 << 32)
	if keyPrefix == "" {
		return fmt.Sprintf("%08x-obj-%08d", prefix, n)
	}
	return fmt.Sprintf("%08x-%s-obj-%08d", prefix, keyPrefix, n)
}

func randInt(r *rand.Rand, lo, hi int) int {
	if hi <= lo {
		return lo
	}
	return lo + r.IntN(hi-lo+1)
}

// fillPayload 用确定性模式填充 payload，对象内容对索引指标无影响。
func fillPayload(p []byte, seed byte) {
	for i := range p {
		p[i] = seed*31 + byte(i)
	}
}

func report(name string, ops, errors, bytesN int64, elapsed float64) {
	if elapsed <= 0 {
		elapsed = 1
	}
	fmt.Printf("%s: ops=%d errors=%d bytes=%d elapsed=%.1fs throughput=%.0f ops/s\n",
		name, ops, errors, bytesN, elapsed, float64(ops)/elapsed)
}

func parsePhases(s string) map[string]bool {
	out := map[string]bool{}
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out[p] = true
		}
	}
	return out
}

func main() {
	endpoint := flag.String("endpoint", "http://127.0.0.1:9000", "gos3 admin endpoint")
	ak := flag.String("ak", "minioadmin", "access key (root user)")
	sk := flag.String("sk", "minioadmin", "secret key")
	bucket := flag.String("bucket", "bench", "bucket name")
	count := flag.Int("count", 10000, "objects to seed")
	concurrency := flag.Int("concurrency", 16, "workers per phase")
	duration := flag.Duration("duration", 30*time.Second, "duration of put/query phases")
	phase := flag.String("phase", "seed,put,query", "comma-separated phases: seed,put,query,delete")
	engine := flag.String("engine", "lsm", "engine tag for metrics (lsm|btree)")
	influxURL := flag.String("influx-url", "", "InfluxDB URL (empty = disabled)")
	influxOrg := flag.String("influx-org", "spring-watch", "InfluxDB org")
	influxBucket := flag.String("influx-bucket", "metrics", "InfluxDB bucket")
	influxToken := flag.String("influx-token", "sw-token-2024", "InfluxDB token")
	minSize := flag.Int("min-size", 1024, "min object bytes")
	maxSize := flag.Int("max-size", 65536, "max object bytes")
	round := flag.String("round", "", "round label for metrics (e.g. r1)")
	seed := flag.Uint64("seed", 1, "fixed workload seed (same across engines for identical IO pressure)")
	keyPrefixFlag := flag.String("key-prefix", "", "key namespace prefix for accumulating datasets across repeated runs (empty = unique per run)")
	flag.Parse()

	keyPrefix := *keyPrefixFlag
	if keyPrefix == "" {
		// 未显式指定时每进程生成唯一命名空间，重复压测默认不会覆盖旧数据。
		keyPrefix = fmt.Sprintf("run-%x", time.Now().UnixNano())
	}
	fmt.Printf("key-prefix=%s seed=%d\n", keyPrefix, *seed)

	seedObjects = *count

	c := newBenchClient(*endpoint, *ak, *sk)

	globalTags := map[string]string{"engine": *engine}
	if *round != "" {
		globalTags["round"] = *round
	}
	metrics.SetGlobalTags(globalTags)
	var flusher *metrics.Flusher
	if *influxURL != "" {
		flusher = metrics.StartFlusher(*influxURL, *influxToken, *influxOrg, *influxBucket, 5*time.Second, nil, nil)
		defer flusher.Stop()
	}

	phases := parsePhases(*phase)
	if phases["seed"] {
		runSeed(c, *bucket, *count, *concurrency, *minSize, *maxSize, *seed, keyPrefix)
	}
	if phases["put"] {
		runPut(c, *bucket, *duration, *concurrency, *minSize, *maxSize, *seed, keyPrefix)
	}
	if phases["query"] {
		runQuery(c, *bucket, *duration, *concurrency, *seed, keyPrefix)
	}
	if phases["delete"] {
		runDelete(c, *bucket, *duration, *concurrency, *count, *seed, keyPrefix)
	}

	if flusher != nil {
		if err := flusher.FlushOnce(); err != nil {
			fmt.Fprintf(os.Stderr, "final flush failed: %v\n", err)
		}
	}
	fmt.Println("done")
}
