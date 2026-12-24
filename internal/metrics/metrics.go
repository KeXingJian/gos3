// Package metrics 提供进程内指标聚合与 InfluxDB 上报。
//
// 服务端（gos3）与压测端（cmd/bench）共用：记录延迟分位、计数与 gauge，
// 由 Flusher 周期性地把聚合快照编码成 line protocol 推送到 InfluxDB 2.x。
//
// 分位数在内存直方图桶里就地计算（p50/p95/p99），避免把每个请求的原始延迟
// 打成海量 point。计数字段按 flush 间隔增量上报（InfluxDB 侧可用 derivative 算速率）。
package metrics

import (
	"sort"
	"sync"
	"time"
)

// 延迟直方图桶边界（毫秒），覆盖 ~1µs 到 10s。Observe 取到的值落在
// 第一个 >= value 的桶里；超过最大桶计入最大桶。
//
// 亚毫秒段刻意加密：元数据索引 apply 只有几十微秒，落在 [0.025,0.05] 这种
// 跨度过大的桶里会让分位数退化成「桶内插值」——两个引擎都落在同一个桶，
// 报出来的差异就没有意义。加密到 10µs 量级后，跳表 / B+ 树的差异才能被分辨。
var latencyBuckets = []float64{
	0.001, 0.0025, 0.005, 0.0075, 0.01, 0.015, 0.02, 0.025, 0.03, 0.04, 0.05, 0.075,
	0.1, 0.15, 0.2, 0.25, 0.35, 0.5, 0.75,
	1, 1.5, 2.5, 4, 5, 7.5, 10, 15, 25, 35, 50, 75, 100, 150, 250, 350, 500, 750,
	1000, 2500, 5000, 10000,
}

// histogram 是固定桶延迟直方图。
type histogram struct {
	counts []uint64 // 与 latencyBuckets 对齐
	count  uint64
	sum    float64 // 毫秒
}

func (h *histogram) observe(ms float64) {
	h.count++
	h.sum += ms
	i := sort.SearchFloat64s(latencyBuckets, ms)
	if i >= len(latencyBuckets) {
		i = len(latencyBuckets) - 1
	}
	h.counts[i]++
}

// percentile 返回第 q（0..1）分位的毫秒值，桶内线性插值。
func (h *histogram) percentile(q float64) float64 {
	if h.count == 0 {
		return 0
	}
	rank := q * float64(h.count)
	var cum uint64
	for i, c := range h.counts {
		cum += c
		if float64(cum) >= rank {
			var lower float64
			if i > 0 {
				lower = latencyBuckets[i-1]
			}
			upper := latencyBuckets[i]
			prevCum := cum - c
			frac := (rank - float64(prevCum)) / float64(c)
			return lower + frac*(upper-lower)
		}
	}
	return latencyBuckets[len(latencyBuckets)-1]
}

// series 是一个 measurement + tags 组合下的聚合状态。
type series struct {
	h        histogram
	counters map[string]uint64
}

// seriesKey 是 series 在 registry 里的键。
type seriesKey struct {
	measurement string
	tagsKey     string // 排序后的 tag 字符串，用于区分不同 tag 组合
}

// Registry 聚合一组 series。
type Registry struct {
	mu      sync.Mutex
	series  map[seriesKey]*series
	tags    map[seriesKey][]Tag
	globals []Tag
}

// Tag 是一个键值对。
type Tag struct {
	Key   string
	Value string
}

// Field 是 line protocol 里的一个字段。
type Field struct {
	Key   string
	Value any // int64 / uint64 / float64
}

// Point 是一条可编码为 line protocol 的聚合点。
type Point struct {
	Measurement string
	Tags        []Tag
	Fields      []Field
	Ts          int64 // Unix 毫秒
}

// NewRegistry 创建一个空 registry。
func NewRegistry() *Registry {
	return &Registry{
		series: make(map[seriesKey]*series),
		tags:   make(map[seriesKey][]Tag),
	}
}

// SetGlobalTags 设置附加到所有 point 的全局 tag（如 engine、node）。
func (r *Registry) SetGlobalTags(tags map[string]string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.globals = r.globals[:0]
	for k, v := range tags {
		r.globals = append(r.globals, Tag{Key: k, Value: v})
	}
	sortTags(r.globals)
}

// GlobalTags 返回当前全局 tag 的副本（供 gauge source 复用，保证与聚合点 tag 一致）。
func (r *Registry) GlobalTags() []Tag {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]Tag, len(r.globals))
	copy(out, r.globals)
	return out
}

// Observe 记录一次延迟，并递增该 series 的 count。
func (r *Registry) Observe(measurement string, tags map[string]string, d time.Duration) {
	ms := float64(d) / float64(time.Millisecond)
	key, ts := seriesKeyOf(measurement, tags)
	r.mu.Lock()
	s := r.series[key]
	if s == nil {
		s = &series{h: histogram{counts: make([]uint64, len(latencyBuckets))}}
		r.series[key] = s
		r.tags[key] = ts
	}
	s.h.observe(ms)
	r.mu.Unlock()
}

// Add 累加一个计数字段（字节数、错误数、扫描数等）。
func (r *Registry) Add(measurement string, tags map[string]string, field string, n uint64) {
	key, ts := seriesKeyOf(measurement, tags)
	r.mu.Lock()
	s := r.series[key]
	if s == nil {
		s = &series{h: histogram{counts: make([]uint64, len(latencyBuckets))}, counters: make(map[string]uint64)}
		r.series[key] = s
		r.tags[key] = ts
	}
	if s.counters == nil {
		s.counters = make(map[string]uint64)
	}
	s.counters[field] += n
	r.mu.Unlock()
}

// Snapshot 返回所有聚合点的快照，并重置 series（计数/直方图归零），
// 使每次 flush 都是「上一间隔的增量」。
func (r *Registry) Snapshot() []Point {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now().UnixMilli()
	pts := make([]Point, 0, len(r.series))
	for key, s := range r.series {
		if s.h.count == 0 && len(s.counters) == 0 {
			continue
		}
		tags := make([]Tag, 0, len(r.globals)+len(r.tags[key]))
		tags = append(tags, r.globals...)
		tags = append(tags, r.tags[key]...)
		sortTags(tags)

		fields := []Field{
			{Key: "count", Value: s.h.count},
			{Key: "dur_sum_ms", Value: s.h.sum},
			{Key: "dur_p50_ms", Value: s.h.percentile(0.50)},
			{Key: "dur_p95_ms", Value: s.h.percentile(0.95)},
			{Key: "dur_p99_ms", Value: s.h.percentile(0.99)},
		}
		for _, fk := range sortedCounterKeys(s.counters) {
			fields = append(fields, Field{Key: fk, Value: s.counters[fk]})
		}
		pts = append(pts, Point{Measurement: key.measurement, Tags: tags, Fields: fields, Ts: now})
	}
	// 重置聚合状态
	r.series = make(map[seriesKey]*series)
	r.tags = make(map[seriesKey][]Tag)
	return pts
}

// ---- 工具 ----

func seriesKeyOf(measurement string, tags map[string]string) (seriesKey, []Tag) {
	ts := make([]Tag, 0, len(tags))
	for k, v := range tags {
		ts = append(ts, Tag{Key: k, Value: v})
	}
	sortTags(ts)
	return seriesKey{measurement: measurement, tagsKey: tagsString(ts)}, ts
}

func sortTags(tags []Tag) {
	sort.Slice(tags, func(i, j int) bool {
		if tags[i].Key != tags[j].Key {
			return tags[i].Key < tags[j].Key
		}
		return tags[i].Value < tags[j].Value
	})
}

func tagsString(tags []Tag) string {
	n := 0
	for _, t := range tags {
		n += len(t.Key) + len(t.Value) + 2
	}
	b := make([]byte, 0, n)
	for _, t := range tags {
		b = append(b, t.Key...)
		b = append(b, '=')
		b = append(b, t.Value...)
		b = append(b, ',')
	}
	return string(b)
}

func sortedCounterKeys(m map[string]uint64) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
