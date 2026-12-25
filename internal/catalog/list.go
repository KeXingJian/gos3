package catalog

import (
	"bytes"
	"strings"

	"github.com/kxj/gos3/internal/store"
)

// List 从内存 LSM 索引列出 bucket 下指定前缀的对象（含 delimiter 分组与 marker 分页）。
// 语义对齐 store.ListObjects，但数据来自内存索引而非暴力遍历 sidecar 元数据文件，
// 供管理端 bucket 浏览页使用，避免每次列目录都全量扫描磁盘。
func (e *Engine) List(bucket string, opts store.ListOptions) store.ListObjectsResult {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.ix.list(bucket, opts)
}

// list 在主键索引上做前缀扫描。调用方必须持有 Engine 读锁。
// 反例优化：不再扫完整个 bucket+prefix 区间再截断，而是用 Marker/Offset 直接定位
// 起始位置，并按 limit+1 早停；delimiter 的 common prefix 去重在扫描中完成。
func (ix *memoryIndex) list(bucket string, opts store.ListOptions) store.ListObjectsResult {
	max := opts.MaxKeys
	if max <= 0 || max > 1000 {
		max = 1000
	}
	offset := opts.Offset
	if offset < 0 {
		offset = 0
	}
	prefix := keyPrefix(bucket, opts.Prefix)

	var result store.ListObjectsResult
	result.Objects = make([]store.ObjectInfo, 0, min(max, 16))
	result.CommonPrefixes = make([]string, 0, min(max, 16))

	start := prefix
	if opts.Marker != "" {
		if opts.Delimiter != "" && strings.HasSuffix(opts.Marker, opts.Delimiter) {
			// 游标是 common prefix：直接跳到该前缀之后，避免逐个跳过整棵子树。
			ub := prefixUpperBound(keyPrefix(bucket, opts.Marker))
			if ub == nil {
				return result
			}
			if bytes.Compare(ub, start) > 0 {
				start = ub
			}
		} else {
			// 游标是对象 key：跳到该 key 所有版本之后；key 更长（如 a/b）仍会被命中。
			mk := append(keyPrefix(bucket, opts.Marker), 0)
			if bytes.Compare(mk, start) > 0 {
				start = mk
			}
		}
	}

	seen := map[string]struct{}{}
	lastMarker := ""
	skipped := 0
	emit := func(sortKey string, info store.ObjectInfo, cp string, isPrefix bool) bool {
		if opts.Marker != "" && sortKey <= opts.Marker {
			return true
		}
		if skipped < offset {
			skipped++
			return true
		}
		if len(result.Objects)+len(result.CommonPrefixes) >= max {
			result.IsTruncated = true
			result.NextMarker = lastMarker
			return false
		}
		if isPrefix {
			result.CommonPrefixes = append(result.CommonPrefixes, cp)
		} else {
			result.Objects = append(result.Objects, info)
		}
		lastMarker = sortKey
		return true
	}

	// 主键索引按 key 有序，这里只触碰 bucket+prefix 范围内的文档。
	x := ix.primary.Seek(start)
	defer x.Release()
	for ; x.Valid(); x.Next() {
		if !bytes.HasPrefix(x.Key(), prefix) {
			break
		}
		d := x.Doc()
		if !d.IsLatest || d.DeleteMarker {
			continue
		}
		if opts.Delimiter == "" {
			if !emit(d.Key, docToObjectInfo(d), "", false) {
				break
			}
			continue
		}
		rest := d.Key[len(opts.Prefix):]
		idx := strings.Index(rest, opts.Delimiter)
		if idx < 0 {
			if !emit(d.Key, docToObjectInfo(d), "", false) {
				break
			}
			continue
		}
		cp := opts.Prefix + rest[:idx+len(opts.Delimiter)]
		if _, ok := seen[cp]; ok {
			continue
		}
		seen[cp] = struct{}{}
		if !emit(cp, store.ObjectInfo{}, cp, true) {
			break
		}
	}
	return result
}

// prefixUpperBound 返回所有以 p 为前缀的字节串之后的最小上界（把末字节加一）。
// 全 0xff 前缀无上界返回 nil。
func prefixUpperBound(p []byte) []byte {
	for i := len(p) - 1; i >= 0; i-- {
		if p[i] != 0xff {
			out := append([]byte(nil), p[:i+1]...)
			out[i]++
			return out
		}
	}
	return nil
}

// docToObjectInfo 把索引文档转成 store.ObjectInfo。
func docToObjectInfo(d *Doc) store.ObjectInfo {
	return store.ObjectInfo{
		Bucket: d.Bucket, Name: d.Key, VersionID: d.VersionID,
		DeleteMarker: d.DeleteMarker, Size: d.Size, ETag: d.ETag,
		ContentType: d.ContentType, UserMetadata: d.UserMeta, Tags: d.Tags,
		ModTime: d.ModTime,
	}
}
