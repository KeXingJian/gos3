package catalog

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"testing"
	"time"
)

// rng 是给随机交叉验证用的小封装（固定种子，可复现）。
func rng(seed uint64) *rand.Rand { return rand.New(rand.NewPCG(seed, 0x5eed)) }

// 本文件覆盖对照实验改造引入的两处查询层变更：
//  1) index 分支的「有序快路径」：候选按主键有序时流式收集、不再全量物化 + 重排；
//  2) pkCompare：不分配主键切片的等价比较，语义必须与 bytes.Compare(docPK) 完全一致。

// TestPkCompareMatchesDocPK 逐一比对 pkCompare 与「拼出主键再 bytes.Compare」的结果。
func TestPkCompareMatchesDocPK(t *testing.T) {
	docs := []*Doc{
		{Bucket: "b", Key: "k", VersionID: "null"},
		{Bucket: "b", Key: "k", VersionID: "v1"},
		{Bucket: "b", Key: "k0", VersionID: "null"},
		{Bucket: "b", Key: "k/9", VersionID: "null"},
		{Bucket: "b0", Key: "k", VersionID: "null"},
		{Bucket: "c", Key: "a", VersionID: "null"},
		{Bucket: "", Key: "", VersionID: ""},
		{Bucket: "b", Key: "", VersionID: ""},
		{Bucket: "b", Key: "包含中文", VersionID: "v"},
	}
	for _, x := range docs {
		for _, y := range docs {
			pk := primaryKey(y.Bucket, y.Key, y.VersionID)
			want := bytes.Compare(docPK(x), pk)
			got := pkCompare(x, pk)
			if sign(want) != sign(got) {
				t.Fatalf("pkCompare(%+v, %q) = %d, want sign of %d", x, pk, got, want)
			}
		}
	}
	// 顺带确认：不等长前缀（pk 比字段短）不会被误判为相等。
	d := &Doc{Bucket: "bucket", Key: "key", VersionID: "v"}
	if pkCompare(d, []byte("bucket")) == 0 {
		t.Fatal("pkCompare should not treat short pk as equal")
	}
	if pkCompare(d, primaryKey("bucket", "ke", "v")) == 0 {
		t.Fatal("pkCompare should distinguish different key lengths")
	}
}

// TestPkCompareRandom 用随机二进制 key（含 NUL / 高位字节 / 空字段）交叉验证，
// 覆盖手写示例容易遗漏的字节序边界。
func TestPkCompareRandom(t *testing.T) {
	rand := rng(20260101)
	alphabet := []byte{0, 1, 'a', 'b', 'z', 0x7f, 0x80, 0xff}
	mkField := func() string {
		n := rand.IntN(4)
		b := make([]byte, n)
		for i := range b {
			b[i] = alphabet[rand.IntN(len(alphabet))]
		}
		return string(b)
	}
	for i := 0; i < 20000; i++ {
		x := &Doc{Bucket: mkField(), Key: mkField(), VersionID: mkField()}
		y := &Doc{Bucket: mkField(), Key: mkField(), VersionID: mkField()}
		pk := primaryKey(y.Bucket, y.Key, y.VersionID)
		if want, got := sign(bytes.Compare(docPK(x), pk)), sign(pkCompare(x, pk)); want != got {
			t.Fatalf("i=%d pkCompare(%+v, %q) = %d, want %d", i, x, pk, got, want)
		}
	}
}

func sign(n int) int {
	switch {
	case n < 0:
		return -1
	case n > 0:
		return 1
	default:
		return 0
	}
}

// TestSearchIndexFastPathPagination 验证走二级索引（contentType）时，
// 快路径的分页结果与「全量物化 + 排序」的语义一致：按主键升序、不重不漏。
func TestSearchIndexFastPathPagination(t *testing.T) {
	ix := newTestIndex(IndexConfig{})
	base := time.Unix(1700000000, 0).UTC()
	// 故意让 key 顺序与插入顺序相反，并混入另一种 contentType。
	for i := 9; i >= 0; i-- {
		d := Doc{
			Bucket: "b", Key: fmt.Sprintf("obj-%02d", i), VersionID: "null",
			IsLatest: true, Size: 1, ContentType: "image/jpeg", ModTime: base,
		}
		d.Seq = uint64(10 - i)
		ix.apply(Event{Op: OpPut, Doc: d})
	}
	other := Doc{Bucket: "b", Key: "zzz", VersionID: "null", IsLatest: true, Size: 1, ContentType: "text/plain", ModTime: base}
	other.Seq = 11
	ix.apply(Event{Op: OpPut, Doc: other})

	var got []string
	token := ""
	pages := 0
	for {
		res, err := ix.search(Filter{Bucket: "b", ContentType: "image/jpeg", Limit: 3, Token: token}, 1)
		if err != nil {
			t.Fatal(err)
		}
		if res.Scan != "index" {
			t.Fatalf("scan = %q, want index", res.Scan)
		}
		pages++
		for _, d := range res.Docs {
			got = append(got, d.Key)
		}
		if !res.Truncated {
			break
		}
		token = res.NextToken
		if token == "" {
			t.Fatal("truncated page without token")
		}
		if pages > 10 {
			t.Fatal("pagination did not terminate")
		}
	}
	want := []string{"obj-00", "obj-01", "obj-02", "obj-03", "obj-04", "obj-05", "obj-06", "obj-07", "obj-08", "obj-09"}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("page order = %v, want %v", got, want)
		}
	}
	if pages != 4 { // 3 + 3 + 3 + 1
		t.Fatalf("pages = %d, want 4", pages)
	}
}

// TestSearchIndexFastPathStopsEarly 验证快路径「扫够 limit+1 条即停」：
// 1000 条同 contentType 的文档，limit=10 时不应当把全部 1000 条都扫一遍。
func TestSearchIndexFastPathStopsEarly(t *testing.T) {
	ix := newTestIndex(IndexConfig{})
	base := time.Unix(1700000000, 0).UTC()
	for i := 0; i < 1000; i++ {
		d := Doc{
			Bucket: "b", Key: fmt.Sprintf("obj-%04d", i), VersionID: "null",
			IsLatest: true, Size: 1, ContentType: "image/jpeg", ModTime: base,
		}
		d.Seq = uint64(i + 1)
		ix.apply(Event{Op: OpPut, Doc: d})
	}
	res, err := ix.search(Filter{Bucket: "b", ContentType: "image/jpeg", Limit: 10}, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Docs) != 10 || !res.Truncated {
		t.Fatalf("docs=%d truncated=%v", len(res.Docs), res.Truncated)
	}
	if res.Scanned > 11 {
		t.Fatalf("scanned = %d, want <= 11 (limit+1 早停)", res.Scanned)
	}
}

// TestSearchSizeIndexStillSorted 验证走 size 慢路径时仍按主键排序
// （快路径改造不能顺手把需要重排的分支也一起「优化」掉）。
func TestSearchSizeIndexStillSorted(t *testing.T) {
	ix := newTestIndex(IndexConfig{})
	base := time.Unix(1700000000, 0).UTC()
	for i := 9; i >= 0; i-- {
		d := Doc{
			Bucket: "b", Key: fmt.Sprintf("obj-%02d", i), VersionID: "null",
			IsLatest: true, Size: 2048, ContentType: "image/jpeg", ModTime: base,
		}
		d.Seq = uint64(10 - i)
		ix.apply(Event{Op: OpPut, Doc: d})
	}
	res, err := ix.search(Filter{Bucket: "b", MinSize: 2048, MaxSize: 2048, MinSizeSet: true, MaxSizeSet: true, Limit: 100}, 1)
	if err != nil {
		t.Fatal(err)
	}
	if res.Scan != "index" {
		t.Fatalf("scan = %q, want index", res.Scan)
	}
	for i, d := range res.Docs {
		want := fmt.Sprintf("obj-%02d", i)
		if d.Key != want {
			t.Fatalf("doc[%d] = %q, want %q", i, d.Key, want)
		}
	}
}

// TestSearchDenseUnorderedFallsBackToPrimaryScan 验证命中密集的 size/time 查询
// 不会全量物化排序，而是回退到主键有序扫描并在 limit+1 处早停。
func TestSearchDenseUnorderedFallsBackToPrimaryScan(t *testing.T) {
	const n = 5000
	base := time.Unix(1700000000, 0).UTC()
	for _, tc := range []struct {
		name string
		f    Filter
	}{
		{name: "size", f: Filter{Bucket: "b", MinSize: 1024, MinSizeSet: true, Limit: 10}},
		{name: "time", f: Filter{Bucket: "b", After: base.Add(-time.Hour), Limit: 10}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ix := newTestIndex(IndexConfig{})
			for i := 0; i < n; i++ {
				d := Doc{
					Bucket: "b", Key: fmt.Sprintf("obj-%05d", (i*7919)%n), VersionID: "null",
					IsLatest: true, Size: 2048, ContentType: "image/jpeg", ModTime: base,
				}
				d.Seq = uint64(i + 1)
				ix.apply(Event{Op: OpPut, Doc: d})
			}
			res, err := ix.search(tc.f, 1)
			if err != nil {
				t.Fatal(err)
			}
			if res.Scan != "index" {
				t.Fatalf("scan = %q, want index", res.Scan)
			}
			if len(res.Docs) != 10 || !res.Truncated {
				t.Fatalf("docs=%d truncated=%v", len(res.Docs), res.Truncated)
			}
			for i, d := range res.Docs {
				want := fmt.Sprintf("obj-%05d", i)
				if d.Key != want {
					t.Fatalf("doc[%d] = %q, want %q", i, d.Key, want)
				}
			}
			// 预算 256 + 回退主键扫描 limit+1 条；旧实现会扫满 5000 条。
			if res.Scanned > 256+11 {
				t.Fatalf("scanned = %d, want bounded early stop", res.Scanned)
			}
		})
	}
}

// TestSearchDenseUnorderedPagination 验证回退到主键扫描后分页仍按主键升序、不重不漏。
func TestSearchDenseUnorderedPagination(t *testing.T) {
	const n = 300
	base := time.Unix(1700000000, 0).UTC()
	ix := newTestIndex(IndexConfig{})
	for i := 0; i < n; i++ {
		d := Doc{
			Bucket: "b", Key: fmt.Sprintf("obj-%05d", (i*7919)%n), VersionID: "null",
			IsLatest: true, Size: 2048, ContentType: "image/jpeg", ModTime: base,
		}
		d.Seq = uint64(i + 1)
		ix.apply(Event{Op: OpPut, Doc: d})
	}
	var got []string
	token := ""
	for page := 0; page < n; page++ {
		res, err := ix.search(Filter{
			Bucket: "b", MinSize: 1024, MinSizeSet: true, Limit: 7, Token: token,
		}, 1)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range res.Docs {
			got = append(got, d.Key)
		}
		if !res.Truncated {
			break
		}
		token = res.NextToken
		if token == "" {
			t.Fatal("truncated page without token")
		}
	}
	if len(got) != n {
		t.Fatalf("got %d docs, want %d", len(got), n)
	}
	for i, k := range got {
		want := fmt.Sprintf("obj-%05d", i)
		if k != want {
			t.Fatalf("key[%d] = %q, want %q", i, k, want)
		}
	}
}
