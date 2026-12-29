package catalog

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// snapshotPath 返回指定 gen 的快照文件路径。
func snapshotPath(dir string, gen uint64) string {
	return filepath.Join(dir, fmt.Sprintf("snap-%d.sst", gen))
}

// writeSnapshotAtomic 把内存索引序列化为快照，原子写入（tmp + fsync + rename）。
// 返回写入的文档数与快照的 maxSeq（= 当时的 appliedSeq）。
func writeSnapshotAtomic(dir string, gen uint64, ix *memoryIndex) (docs int, maxSeq uint64, err error) {
	buf := make([]byte, 0, ix.Len()*128)
	it := ix.primary.Seek(nil)
	defer it.Release()
	for it.Valid() {
		buf = appendSnapRecord(buf, it.Doc().Seq, it.Doc())
		docs++
		it.Next()
	}
	maxSeq = ix.appliedSeq
	buf = appendSnapFooter(buf, uint64(docs), maxSeq)

	path := snapshotPath(dir, gen)
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return 0, 0, err
	}
	if _, err := f.Write(buf); err != nil {
		f.Close()
		return 0, 0, err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return 0, 0, err
	}
	if err := f.Close(); err != nil {
		return 0, 0, err
	}
	if err := os.Rename(tmp, path); err != nil {
		return 0, 0, err
	}
	return docs, maxSeq, nil
}

// snapFooterOf 只读快照尾部（最后 20 字节），返回文档数与 maxSeq。
//
// 常规恢复**不需要**快照内容：后端自己加载持久化结构（成本与文件数相关），
// WAL 只重放 maxSeq 之后的尾巴。快照内容只在「后端结构不可用」时用来物化索引。
//
// 只读尾部还有一个好处：不必把整个快照（可能几百 MB）读进内存。
func snapFooterOf(path string) (docs, maxSeq uint64, err error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, 0, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return 0, 0, err
	}
	if info.Size() < snapFooterLen {
		return 0, 0, errors.New("codec: snapshot shorter than footer")
	}
	var footer [snapFooterLen]byte
	if _, err := f.ReadAt(footer[:], info.Size()-snapFooterLen); err != nil {
		return 0, 0, err
	}
	docs = binary.LittleEndian.Uint64(footer[0:8])
	maxSeq = binary.LittleEndian.Uint64(footer[8:16])
	return docs, maxSeq, nil
}

// readSnapshotInto 读快照并把 Doc 灌进**给定**索引（不新建后端）。
//
// 只在「后端持久化结构不可用」时使用：把快照物化回同一个 store，
// 索引层与后端依旧是同一个实例。
func readSnapshotInto(path string, ix *memoryIndex) (docs, maxSeq uint64, err error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, 0, err
	}
	records, docs, maxSeq, err := verifySnapFooter(data)
	if err != nil {
		return 0, 0, err
	}
	var count uint64
	rest := records
	for len(rest) > 0 {
		_, doc, r, err := decodeSnapRecord(rest)
		if err != nil {
			return 0, 0, err
		}
		ix.load(doc)
		count++
		rest = r
	}
	if count != docs {
		return 0, 0, fmt.Errorf("snapshot: footer docs=%d but read %d records", docs, count)
	}
	ix.appliedSeq = maxSeq
	return docs, maxSeq, nil
}

func pruneSnapshots(dir, keep string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	var firstErr error
	for _, ent := range entries {
		if ent.IsDir() {
			continue
		}
		name := ent.Name()
		if !strings.HasPrefix(name, "snap-") || name == keep {
			continue
		}
		if !strings.HasSuffix(name, ".sst") && !strings.HasSuffix(name, ".sst.tmp") {
			continue
		}
		if err := os.Remove(filepath.Join(dir, name)); err != nil && !os.IsNotExist(err) && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
