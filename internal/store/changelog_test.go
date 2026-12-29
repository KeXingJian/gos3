package store

import (
	"os"
	"path/filepath"
	"testing"
)

func appendTestRecords(t *testing.T, cl *ChangeLog, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		if err := cl.Append(ChangeRecord{Op: ChangePut, Bucket: "b", Key: "k"}); err != nil {
			t.Fatal(err)
		}
	}
}

func segFiles(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, e := range entries {
		if len(e.Name()) == len("chg-000000.log") && e.Name()[:4] == "chg-" {
			out = append(out, e.Name())
		}
	}
	return out
}

func TestChangeLogRotationAndRetention(t *testing.T) {
	dir := filepath.Join(t.TempDir(), ".changelog")
	cl, err := NewChangeLog(ChangeLogConfig{Dir: dir, MaxRecords: 5, MaxSegments: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()

	appendTestRecords(t, cl, 25)
	files := segFiles(t, dir)
	if len(files) != 2 {
		t.Fatalf("segments = %v, want 2", files)
	}
	recs, err := cl.ReadSince(0)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 10 {
		t.Fatalf("records after retention = %d, want 10 (last 2 segments)", len(recs))
	}
	for i := 1; i < len(recs); i++ {
		if recs[i].Seq != recs[i-1].Seq+1 {
			t.Fatalf("seq gap in retained records: %d -> %d", recs[i-1].Seq, recs[i].Seq)
		}
	}
	if recs[len(recs)-1].Seq != 25 {
		t.Fatalf("last seq = %d, want 25", recs[len(recs)-1].Seq)
	}
}

func TestChangeLogTruncateBeforeAndRecover(t *testing.T) {
	dir := filepath.Join(t.TempDir(), ".changelog")
	cl, err := NewChangeLog(ChangeLogConfig{Dir: dir, MaxRecords: 100, MaxSegments: 10})
	if err != nil {
		t.Fatal(err)
	}
	appendTestRecords(t, cl, 150)

	if err := cl.TruncateBefore(100); err != nil {
		t.Fatal(err)
	}
	// 已封口的段 0 应被删除，只剩包含未消费记录的活动段。
	if got := len(segFiles(t, dir)); got != 1 {
		t.Fatalf("segments after truncate(100) = %d, want 1", got)
	}
	recs, err := cl.ReadSince(100)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 50 || recs[0].Seq != 101 || recs[len(recs)-1].Seq != 150 {
		t.Fatalf("records since 100 = %d [%d..%d], want 50 [101..150]", len(recs), recs[0].Seq, recs[len(recs)-1].Seq)
	}

	// 消费到日志末尾后，活动段应被滚动并回收，日志压成空文件。
	if err := cl.TruncateBefore(150); err != nil {
		t.Fatal(err)
	}
	if got := len(segFiles(t, dir)); got != 1 {
		t.Fatalf("segments after truncate(tail) = %d, want 1", got)
	}
	recs, err = cl.ReadSince(0)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 0 {
		t.Fatalf("records after truncate(tail) = %d, want 0", len(recs))
	}
	if err := cl.Close(); err != nil {
		t.Fatal(err)
	}

	// 重开：当前段为空，seq 必须从更早的段恢复，不能归零。
	cl, err = NewChangeLog(ChangeLogConfig{Dir: dir, MaxRecords: 100, MaxSegments: 10})
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if got := cl.Seq(); got != 150 {
		t.Fatalf("seq after reopen = %d, want 150", got)
	}
	appendTestRecords(t, cl, 1)
	recs, err = cl.ReadSince(150)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 1 || recs[0].Seq != 151 {
		t.Fatalf("records after reopen = %+v, want one record seq=151", recs)
	}
}
