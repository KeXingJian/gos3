package catalog

import (
	"bytes"
	"fmt"
	"testing"
	"time"
)

// 本文件专门验证 btreeIter 的三代实现的**语义正确性**。
// 之所以单独写：游标经历过大改（Pull2 → 下标步进 → 窗口批量），
// 窗口续扫最容易出现「重复一条」「漏一条」「续扫后顺序错」这类边界 bug，
// 而这类 bug 在业务测试里往往只会表现为「查询结果少一条」，很难定位。

// collectSeek 从 m.Seek(start) 起把全部元素收集成 (key, size) 列表。
func collectSeek(t *testing.T, m orderedMap, start []byte) []string {
	t.Helper()
	it := m.Seek(start)
	defer it.Release()
	var out []string
	n := 0
	for it.Valid() {
		out = append(out, fmt.Sprintf("%s=%d", it.Key(), it.Doc().Size))
		it.Next()
		n++
		if n > 100000 {
			t.Fatal("iterator did not terminate")
		}
	}
	return out
}

// buildBoth 用同样的键值填充跳表与 B+ 树。
func buildBoth(t *testing.T, n int) (orderedMap, orderedMap) {
	t.Helper()
	lsm, bt := newOmap(), newBtreeMap()
	for i := 0; i < n; i++ {
		k := primaryKey("b", fmt.Sprintf("k%05d", i), "null")
		d := &Doc{Key: fmt.Sprintf("k%05d", i), Size: int64(i)}
		lsm.Upsert(k, d)
		bt.Upsert(k, d)
	}
	return lsm, bt
}

// TestBtreeIterMatchesOmapAcrossWindow 跨越窗口边界（128）逐条比对：
// 全量遍历、从中段起遍历、从末尾起遍历、从不存在的位置起遍历，结果必须完全一致。
func TestBtreeIterMatchesOmapAcrossWindow(t *testing.T) {
	const n = 300 // > 2 个窗口，能覆盖多次 refill
	lsm, bt := buildBoth(t, n)

	starts := [][]byte{
		nil,
		primaryKey("b", "k00000", "null"),
		primaryKey("b", "k00127", "null"), // 恰好在第一个窗口末尾
		primaryKey("b", "k00128", "null"), // 第二个窗口第一条
		primaryKey("b", "k00150", "null"),
		primaryKey("b", "k00255", "null"), // 第三个窗口末尾
		primaryKey("b", "k00299", "null"), // 最后一条
		primaryKey("b", "k00300", "null"), // 越过末尾
		primaryKey("b", "k00000x", "null"),
	}
	for _, start := range starts {
		want := collectSeek(t, lsm, start)
		got := collectSeek(t, bt, start)
		if len(want) != len(got) {
			t.Fatalf("start=%q: len lsm=%d btree=%d", start, len(want), len(got))
		}
		for i := range want {
			if want[i] != got[i] {
				t.Fatalf("start=%q: item %d = %q, want %q", start, i, got[i], want[i])
			}
		}
	}
}

// TestBtreeIterNoDuplicateOnRefill 专门盯「续扫重复」：
// 逐条对比每次 Next 之后的 key 是否严格递增。
func TestBtreeIterNoDuplicateOnRefill(t *testing.T) {
	const n = 500
	_, bt := buildBoth(t, n)
	it := bt.Seek(nil)
	defer it.Release()
	var prev []byte
	count := 0
	for it.Valid() {
		k := it.Key()
		if prev != nil && bytes.Compare(prev, k) >= 0 {
			t.Fatalf("not strictly increasing at %d: %q >= %q", count, prev, k)
		}
		prev = append(prev[:0], k...)
		it.Next()
		count++
	}
	if count != n {
		t.Fatalf("iterated %d, want %d", count, n)
	}
}

// TestBtreeIterReleaseIdempotent Release 之后必须不可再取到数据（防止游标被复用）。
func TestBtreeIterReleaseIdempotent(t *testing.T) {
	_, bt := buildBoth(t, 10)
	it := bt.Seek(nil)
	if !it.Valid() {
		t.Fatal("should be valid")
	}
	it.Release()
	if it.Valid() {
		t.Fatal("valid after Release")
	}
	it.Release() // 重复 Release 不应 panic
	if it.Valid() {
		t.Fatal("valid after second Release")
	}
}

// TestBtreeIterInterleaved 两个游标同时打开，互不影响（窗口状态必须各自独立）。
func TestBtreeIterInterleaved(t *testing.T) {
	const n = 300
	_, bt := buildBoth(t, n)
	a := bt.Seek(primaryKey("b", "k00000", "null"))
	defer a.Release()
	b := bt.Seek(primaryKey("b", "k00200", "null"))
	defer b.Release()

	for i := 0; i < 50; i++ {
		if !a.Valid() || !b.Valid() {
			t.Fatalf("unexpected invalid at %d", i)
		}
		if got, want := string(a.Doc().Key), fmt.Sprintf("k%05d", i); got != want {
			t.Fatalf("a[%d] = %q, want %q", i, got, want)
		}
		if got, want := b.Doc().Key, fmt.Sprintf("k%05d", 200+i); got != want {
			t.Fatalf("b[%d] = %q, want %q", i, got, want)
		}
		a.Next()
		b.Next()
	}
}

// TestBtreeIterEarlyStop 提前停止（扫够即停）后 Release，不应泄漏或 panic；
// 这是查询层 ordered 快路径每次都会走的分支。
func TestBtreeIterEarlyStop(t *testing.T) {
	const n = 1000
	_, bt := buildBoth(t, n)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 20; i++ {
			it := bt.Seek(primaryKey("b", fmt.Sprintf("k%05d", i*10), "null"))
			for j := 0; j < 5 && it.Valid(); j++ {
				it.Next()
			}
			it.Release()
		}
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("early stop hangs")
	}
}
