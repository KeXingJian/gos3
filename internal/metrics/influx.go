package metrics

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// ---- 包级便捷函数（基于默认 registry）----

var defaultRegistry = NewRegistry()

// SetGlobalTags 设置附加到所有上报点的全局 tag（如 engine、node）。
func SetGlobalTags(tags map[string]string) { defaultRegistry.SetGlobalTags(tags) }

// Observe 记录一次延迟（并递增该 series 的 count）。
func Observe(measurement string, tags map[string]string, d time.Duration) {
	defaultRegistry.Observe(measurement, tags, d)
}

// Add 累加一个计数字段。
func Add(measurement string, tags map[string]string, field string, n uint64) {
	defaultRegistry.Add(measurement, tags, field, n)
}

// Snapshot 返回默认 registry 的聚合快照并重置。
func Snapshot() []Point { return defaultRegistry.Snapshot() }

// GlobalTags 返回默认 registry 的全局 tag 副本。
func GlobalTags() []Tag { return defaultRegistry.GlobalTags() }

// GaugeSource 在每次 flush 时返回当前的 gauge 点（引擎状态等）。
type GaugeSource func(ts int64) []Point

// Flusher 周期性地把聚合点推送到 InfluxDB 2.x。
type Flusher struct {
	client   *http.Client
	writeURL string
	interval time.Duration
	gauges   GaugeSource
	Logf     func(format string, args ...any)
	stop     <-chan struct{}
	done     chan struct{}
}

// StartFlusher 启动后台上报循环。baseURL 形如 http://127.0.0.1:8086。
// 传入 nil stop 时永不停止（仅用于测试，由进程退出回收）。
func StartFlusher(baseURL, token, org, bucket string, interval time.Duration, gauges GaugeSource, stop <-chan struct{}) *Flusher {
	if stop == nil {
		stop = make(chan struct{})
	}
	writeURL := strings.TrimRight(baseURL, "/") + "/api/v2/write?org=" + url.QueryEscape(org) +
		"&bucket=" + url.QueryEscape(bucket) + "&precision=ms"
	f := &Flusher{
		client:   &http.Client{Timeout: 10 * time.Second},
		writeURL: writeURL,
		interval: interval,
		gauges:   gauges,
		stop:     stop,
		done:     make(chan struct{}),
	}
	if token != "" {
		// 包一层以携带 Authorization 头
		f.client.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
			req.Header.Set("Authorization", "Token "+token)
			return http.DefaultTransport.RoundTrip(req)
		})
	}
	go f.run()
	return f
}

func (f *Flusher) run() {
	defer close(f.done)
	t := time.NewTicker(f.interval)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			if err := f.FlushOnce(); err != nil && f.Logf != nil {
				f.Logf("[metrics: flush failed] %v", err)
			}
		case <-f.stop:
			return
		}
	}
}

// Stop 停止后台循环（不阻塞等待）。
func (f *Flusher) Stop() {
	select {
	case <-f.stop:
	default:
	}
}

// FlushOnce 采集一次快照（含 gauge）并推送。
func (f *Flusher) FlushOnce() error {
	pts := defaultRegistry.Snapshot()
	if f.gauges != nil {
		pts = append(pts, f.gauges(time.Now().UnixMilli())...)
	}
	return f.FlushPoints(pts)
}

// FlushPoints 推送一批已采集的点（调用方自己取快照时用，避免 Snapshot 被调用两次
// 而把同一批指标清零/重复上报）。
func (f *Flusher) FlushPoints(pts []Point) error {
	if len(pts) == 0 {
		return nil
	}
	body := encodeLineProtocol(pts)
	resp, err := f.client.Post(f.writeURL, "text/plain; charset=utf-8", bytes.NewReader(body))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return fmt.Errorf("influx write: %s: %s", resp.Status, strings.TrimSpace(string(b)))
	}
	return nil
}

// roundTripFunc 让 http.Client 的 Transport 可以是简单函数。
type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// encodeLineProtocol 把 point 列表编码成 line protocol 字节流。
func encodeLineProtocol(pts []Point) []byte {
	var buf bytes.Buffer
	for _, p := range pts {
		buf.WriteString(escapeMeasurement(p.Measurement))
		for _, t := range p.Tags {
			buf.WriteByte(',')
			buf.WriteString(escapeTag(t.Key))
			buf.WriteByte('=')
			buf.WriteString(escapeTag(t.Value))
		}
		buf.WriteByte(' ')
		for i, fld := range p.Fields {
			if i > 0 {
				buf.WriteByte(',')
			}
			buf.WriteString(escapeTag(fld.Key))
			buf.WriteByte('=')
			buf.WriteString(formatField(fld.Value))
		}
		buf.WriteByte(' ')
		buf.WriteString(strconv.FormatInt(p.Ts, 10))
		buf.WriteByte('\n')
	}
	return buf.Bytes()
}

func formatField(v any) string {
	switch x := v.(type) {
	case uint64:
		return strconv.FormatUint(x, 10) + "u"
	case int64:
		return strconv.FormatInt(x, 10) + "i"
	case int:
		return strconv.Itoa(x) + "i"
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64)
	default:
		return fmt.Sprintf("%v", x)
	}
}

// escapeMeasurement 转义 measurement 名里的逗号与空格。
func escapeMeasurement(s string) string {
	return escape(s, false)
}

// escapeTag 转义 tag/field key 里的逗号、等号、空格。
func escapeTag(s string) string {
	return escape(s, true)
}

func escape(s string, equals bool) string {
	if !strings.ContainsAny(s, " ,=") {
		return s
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		switch c := s[i]; c {
		case ',':
			b.WriteString(`\,`)
		case ' ':
			b.WriteString(`\ `)
		case '=':
			if equals {
				b.WriteString(`\=`)
			} else {
				b.WriteByte('=')
			}
		default:
			b.WriteByte(c)
		}
	}
	return b.String()
}
