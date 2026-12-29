package catalog

import (
	"fmt"
	"testing"
	"time"

	"github.com/kxj/gos3/internal/store"
)

// TestListDelimiterPagingAndOffset 覆盖 delimiter 分页的 common-prefix 游标跳转、
// 对象 key 游标以及 offset 跳页，确保与全量列表语义一致且不回表重扫。
func TestListDelimiterPagingAndOffset(t *testing.T) {
	ix := newTestIndex(IndexConfig{})
	base := time.Unix(1700000000, 0).UTC()
	keys := []string{"a/1", "a/2", "b/1", "b/2", "c/1", "d.txt", "e/1"}
	for i, k := range keys {
		d := Doc{
			Bucket: "b", Key: k, VersionID: "null", IsLatest: true,
			Size: 1, ContentType: "image/jpeg", ModTime: base,
		}
		d.Seq = uint64(i + 1)
		ix.apply(Event{Op: OpPut, Doc: d})
	}
	// delimiter "/" 下条目顺序：a/、b/、c/、d.txt、e/（d.txt 的 '.' 小于 '/'，但 e/ 之后无影响）
	collect := func(res store.ListObjectsResult) []string {
		out := append([]string{}, res.CommonPrefixes...)
		for _, o := range res.Objects {
			out = append(out, o.Name)
		}
		return out
	}
	var paged []string
	marker := ""
	for page := 0; page < 10; page++ {
		res := ix.list("b", store.ListOptions{Delimiter: "/", MaxKeys: 2, Marker: marker})
		paged = append(paged, collect(res)...)
		if !res.IsTruncated {
			break
		}
		if res.NextMarker == "" {
			t.Fatal("truncated page with empty next marker")
		}
		marker = res.NextMarker
	}
	want := []string{"a/", "b/", "c/", "d.txt", "e/"}
	if fmt.Sprint(paged) != fmt.Sprint(want) {
		t.Fatalf("delimiter paged = %v, want %v", paged, want)
	}

	for _, tc := range []struct {
		offset int
		want   string
	}{
		{0, "[a/ b/]"},
		{2, "[c/ d.txt]"},
		{4, "[e/]"},
	} {
		res := ix.list("b", store.ListOptions{Delimiter: "/", MaxKeys: 2, Offset: tc.offset})
		if got := fmt.Sprint(collect(res)); got != tc.want {
			t.Fatalf("offset=%d got %s want %s", tc.offset, got, tc.want)
		}
	}
}

// TestSearchOrderedTokenResume 验证 contentType 有序索引翻页直接从 token 续扫，
// 第二页不再从索引前缀起点重扫前页条目。
func TestSearchOrderedTokenResume(t *testing.T) {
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
	page1, err := ix.search(Filter{Bucket: "b", ContentType: "image/jpeg", Limit: 10}, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(page1.Docs) != 10 || page1.NextToken == "" {
		t.Fatalf("page1 docs=%d token=%v", len(page1.Docs), page1.NextToken != "")
	}
	page2, err := ix.search(Filter{Bucket: "b", ContentType: "image/jpeg", Limit: 10, Token: page1.NextToken}, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(page2.Docs) != 10 || page2.Docs[0].Key != "obj-0010" {
		t.Fatalf("page2 first=%v docs=%d", page2.Docs[0].Key, len(page2.Docs))
	}
	if page2.Scanned > 12 {
		t.Fatalf("page2 scanned=%d, want <= 12 (resume from token)", page2.Scanned)
	}
}

// TestSearchOffsetAndToken 验证 offset 跳页与跳页后的 token 续页结果正确。
func TestSearchOffsetAndToken(t *testing.T) {
	ix := newTestIndex(IndexConfig{})
	base := time.Unix(1700000000, 0).UTC()
	for i := 0; i < 100; i++ {
		d := Doc{
			Bucket: "b", Key: fmt.Sprintf("obj-%04d", i), VersionID: "null",
			IsLatest: true, Size: 2048, ContentType: "image/jpeg", ModTime: base,
		}
		d.Seq = uint64(i + 1)
		ix.apply(Event{Op: OpPut, Doc: d})
	}
	for _, tc := range []struct {
		name   string
		filter Filter
	}{
		{"ordered", Filter{Bucket: "b", ContentType: "image/jpeg", Limit: 10, Offset: 20}},
		{"size", Filter{Bucket: "b", MinSize: 1024, MinSizeSet: true, Limit: 10, Offset: 20}},
		{"time", Filter{Bucket: "b", After: base.Add(-time.Hour), Limit: 10, Offset: 20}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res, err := ix.search(tc.filter, 1)
			if err != nil {
				t.Fatal(err)
			}
			if len(res.Docs) != 10 || res.Docs[0].Key != "obj-0020" || res.Docs[9].Key != "obj-0029" {
				t.Fatalf("page keys %d..: %v", len(res.Docs), keyNames(res.Docs))
			}
			next := tc.filter
			next.Offset = 0
			next.Token = res.NextToken
			res2, err := ix.search(next, 1)
			if err != nil {
				t.Fatal(err)
			}
			if len(res2.Docs) != 10 || res2.Docs[0].Key != "obj-0030" {
				t.Fatalf("next page keys: %v", keyNames(res2.Docs))
			}
		})
	}
}

func keyNames(docs []Doc) []string {
	out := make([]string, len(docs))
	for i := range docs {
		out[i] = docs[i].Key
	}
	return out
}
