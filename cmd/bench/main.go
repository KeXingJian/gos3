// Command bench 是 gos3 元数据索引（LSM vs B+ 树）的压测负载生成器。
//
// 它通过 HTTP Basic 鉴权的管理接口（与 scripts/seed-random-bin.sh 同源）：
//   - seed：灌入 N 个对象（随机大小 / contentType / user-meta），填充索引；
//   - put：按 -count 固定次数并发随机上传对象，测量端到端 PUT 延迟与吞吐；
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
	"encoding/json"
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

func (c *benchClient) putObject(bucket, key string, payload []byte, contentType string, meta map[string]string, modTime time.Time) (int, error) {
	u := fmt.Sprintf("/gos3/admin/buckets/%s/objects/%s", url.PathEscape(bucket), url.PathEscape(key))
	if !modTime.IsZero() {
		q := url.Values{}
		q.Set("modTime", modTime.UTC().Format(time.RFC3339Nano))
		u += "?" + q.Encode()
	}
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

// detectKeyPrefix 从已有数据集的第一条记录反推 seed/put 阶段使用的 key 前缀。
// query-only 进程默认生成新的随机前缀会导致 pointget 打空；这里在未显式指定
// -key-prefix 时复用已有数据的前缀，保证点查命中真实对象。
func (c *benchClient) detectKeyPrefix(bucket string) (string, bool) {
	q := url.Values{"bucket": {bucket}, "limit": {"1"}}
	resp, err := c.do(http.MethodGet, "/gos3/admin/catalog/search?"+q.Encode(), nil, nil)
	if err != nil {
		return "", false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		io.Copy(io.Discard, resp.Body)
		return "", false
	}
	var body struct {
		Docs []struct {
			Key string `json:"key"`
		} `json:"docs"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil || len(body.Docs) == 0 {
		return "", false
	}
	return keyPrefixFromKey(body.Docs[0].Key)
}

// keyPrefixFromKey 解析 "<8hex>-<prefix>-obj-<n>" / "<8hex>-<prefix>-put-<n>"。
// 无前缀形式 "<8hex>-obj-<n>" 返回空串且 ok=true。
func keyPrefixFromKey(key string) (string, bool) {
	if len(key) < 9 || key[8] != '-' {
		return "", false
	}
	rest := key[9:]
	if strings.HasPrefix(rest, "obj-") || strings.HasPrefix(rest, "put-") {
		return "", true
	}
	for _, marker := range []string{"-obj-", "-put-"} {
		if i := strings.Index(rest, marker); i > 0 {
			return rest[:i], true
		}
	}
	return "", false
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

// waitApplyDrain 轮询轻量 apply 状态，等索引队列排空后再开始 query 阶段，
// 避免查询延迟混入 apply 写锁等待。catalog 未启用（503/404）时直接跳过。
func (c *benchClient) waitApplyDrain(timeout time.Duration) {
	if timeout <= 0 {
		return
	}
	deadline := time.Now().Add(timeout)
	started := time.Now()
	var lastLog time.Time
	for {
		resp, err := c.do(http.MethodGet, "/gos3/admin/catalog/status?light=1", nil, nil)
		if err == nil {
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode == http.StatusServiceUnavailable || resp.StatusCode == http.StatusNotFound {
				return
			}
			if resp.StatusCode == http.StatusOK {
				var st struct {
					AppliedSeq uint64 `json:"appliedSeq"`
					Seq        uint64 `json:"seq"`
					Lag        uint64 `json:"lag"`
					Queued     int    `json:"queued"`
				}
				if json.Unmarshal(body, &st) == nil {
					if st.Lag == 0 && st.Queued == 0 {
						fmt.Printf("wait-drain: apply drained appliedSeq=%d after %s\n", st.AppliedSeq, time.Since(started).Round(time.Millisecond))
						return
					}
					if time.Since(lastLog) >= 5*time.Second {
						fmt.Printf("wait-drain: appliedSeq=%d seq=%d lag=%d queued=%d\n", st.AppliedSeq, st.Seq, st.Lag, st.Queued)
						lastLog = time.Now()
					}
				}
			}
		}
		if time.Now().After(deadline) {
			fmt.Fprintf(os.Stderr, "wait-drain: timeout after %s, continue query anyway\n", timeout)
			return
		}
		time.Sleep(2 * time.Second)
	}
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

func runSeed(c *benchClient, bucket string, count, concurrency int, seed uint64, keyPrefix string, modRange time.Duration, now time.Time) {
	c.createBucket(bucket)
	payload := make([]byte, maxBenchObjectSize)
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
				// size/modTime 由 (seed, n) 单独派生，worker 抢到哪个 n 不影响结果。
				r := objectRand(seed, n)
				size := benchObjectSize(r)
				modTime := benchModTime(r, now, modRange)
				ct := contentTypeSet[n%int64(len(contentTypeSet))]
				meta := map[string]string{"owner": fmt.Sprintf("user%d", n%10), "project": fmt.Sprintf("proj%d", n%5)}
				start := time.Now()
				code, err := c.putObject(bucket, key, payload[:size], ct, meta, modTime)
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

func runPut(c *benchClient, bucket string, count, concurrency int, seed uint64, keyPrefix string, modRange time.Duration, now time.Time) {
	payload := make([]byte, maxBenchObjectSize)
	fillPayload(payload, 1)

	var ops, errors, bytesN atomic.Int64
	var opSeq atomic.Int64
	startTime := time.Now()
	var wg sync.WaitGroup
	for w := 0; w < concurrency; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for {
				n := opSeq.Add(1)
				if n > int64(count) {
					return
				}
				// size 与键都由 (seed, n) 派生，保证固定 seed 下每轮写入的对象集合完全一致。
				r := objectRand(seed, n)
				pref := r.Uint64N(1 << 32)
				key := fmt.Sprintf("%08x-put-%08d", pref, n)
				if keyPrefix != "" {
					key = fmt.Sprintf("%08x-%s-put-%08d", pref, keyPrefix, n)
				}
				size := benchObjectSize(r)
				modTime := benchModTime(r, now, modRange)
				ct := contentTypeSet[r.IntN(len(contentTypeSet))]
				meta := map[string]string{"owner": fmt.Sprintf("user%d", r.IntN(10))}
				start := time.Now()
				code, err := c.putObject(bucket, key, payload[:size], ct, meta, modTime)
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
	report("put", ops.Load(), errors.Load(), bytesN.Load(), time.Since(startTime).Seconds())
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

// 大小档位边界，与 catalog.sizeBucket 对齐：
//
//	档位 0: <1KB；档位 1: 1KB~<1MB；档位 2: 1MB~<64MB，但压测只在 1~2MB 生成。
const (
	benchSizeTier0Max  = 1 << 10
	benchSizeTier1Max  = 1 << 20
	maxBenchObjectSize = benchSizeTier1Max
)

// benchObjectSize 先等概率命中大小档位（0/1/2），再在档位内生成随机字节数。
// 直接按字节在 [min,max] 均匀采样会让最大档位淹没小对象，先选档位可保证三档都有覆盖。
func benchObjectSize(r *rand.Rand) int {
	switch r.IntN(3) {
	case 0:
		return 1 + r.IntN(benchSizeTier0Max-1)
	case 1:
		return benchSizeTier0Max + r.IntN(benchSizeTier1Max-benchSizeTier0Max)
	default:
		return benchSizeTier0Max + r.IntN(benchSizeTier1Max-benchSizeTier0Max)
	}
}

// benchModTime 在 [now-span, now] 内按随机流确定性生成修改时间；span<=0 表示使用服务端当前时间。
func benchModTime(r *rand.Rand, now time.Time, span time.Duration) time.Time {
	if span <= 0 {
		return time.Time{}
	}
	off := time.Duration(r.Uint64() % uint64(span))
	return now.Add(-span + off).UTC()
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
	modTimeRange := flag.Duration("modtime-range", 0, "generate object modTime uniformly in [now-range, now] (0 = server current time)")
	waitDrain := flag.Duration("wait-drain", 30*time.Minute, "wait for catalog apply queue to drain before query phase (<=0 disables)")
	round := flag.String("round", "", "round label for metrics (e.g. r1)")
	seed := flag.Uint64("seed", 1, "fixed workload seed (same across engines for identical IO pressure)")
	keyPrefixFlag := flag.String("key-prefix", "", "key namespace prefix for accumulating datasets across repeated runs (empty = unique per run)")
	flag.Parse()

	phases := parsePhases(*phase)
	c := newBenchClient(*endpoint, *ak, *sk)
	keyPrefix := *keyPrefixFlag
	detected := false
	if keyPrefix == "" && phases["query"] && !phases["seed"] && !phases["put"] && !phases["delete"] {
		// query-only 复用已有数据集的前缀，避免新随机前缀让 pointget 全部打空。
		if p, ok := c.detectKeyPrefix(*bucket); ok {
			keyPrefix = p
			detected = true
			fmt.Printf("detected key-prefix=%q from existing dataset\n", keyPrefix)
		}
	}
	if !detected && keyPrefix == "" {
		// 未显式指定时每进程生成唯一命名空间，重复压测默认不会覆盖旧数据。
		keyPrefix = fmt.Sprintf("run-%x", time.Now().UnixNano())
	}
	fmt.Printf("key-prefix=%s seed=%d\n", keyPrefix, *seed)

	seedObjects = *count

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

	now := time.Now().UTC()
	if phases["seed"] {
		runSeed(c, *bucket, *count, *concurrency, *seed, keyPrefix, *modTimeRange, now)
	}
	if phases["put"] {
		runPut(c, *bucket, *count, *concurrency, *seed, keyPrefix, *modTimeRange, now)
	}
	if phases["query"] {
		c.waitApplyDrain(*waitDrain)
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
