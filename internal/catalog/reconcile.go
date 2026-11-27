package catalog

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/kxj/gos3/internal/store"
)

// 增量对账（incremental reconcile）。
//
// ## 为什么不用全量重建
//
// 原来的周期性 reconcile 每次都做一次**全量重建**：遍历 sidecar 全部对象，
// 重建整个内存索引。代价是 O(对象总数) —— 千万级对象下每轮都是分钟级扫描，
// 而且随对象数线性劣化。对象越多，对账越频繁地拖垮存储节点。
//
// ## 增量对账怎么做
//
// store 在每次元数据变更时往**变更日志**（changelog）追加一条摘要。
// 对账时只读「上次游标之后」的新增量，对其中每个对象回查 sidecar 拿权威值，
// 与索引里的现有值比对，只有真正不同的才写进索引。
//
//   - 代价：O(变更数)，与对象总数**无关**。
//   - 游标：记录已对账到的 changelog seq，持久化在 MANIFEST 里，
//     跨重启继续，不重复扫描。
//
// ## 兜底
//
// 变更日志是派生数据，可能丢失或被截断。此时增量对账会漏掉变更，
// 所以必须有兜底：
//   - **周期性全量校验**（默认 30 分钟一次，可配置）：代价高但频率低，
//     且只在增量对账发现「游标不连续」时立即触发。
//   - **人工 reindex**：管理端显式触发。

// reconcileState 是对账状态，持久化在 MANIFEST 里。
type reconcileState struct {
	// ChangeSeq 是已对账到的 changelog seq（含义：该 seq 之前的变更都已处理）。
	ChangeSeq uint64 `json:"changeSeq"`
	// LastFullScan 是上次全量校验的时间（Unix 纳秒）。
	LastFullScan int64 `json:"lastFullScan"`
}

// ReconcileSource 是增量对账的数据源：能提供变更日志并回查单个对象的权威元数据。
type ReconcileSource interface {
	// Changes 返回变更日志；返回 nil 表示该后端不支持增量对账。
	Changes() *store.ChangeLog
	// StatVersion 返回对象某版本的权威元数据；对象不存在时返回 error。
	StatVersion(ctx context.Context, bucket, object, versionID string) (store.ObjectInfo, error)
}

// Reconcile 做一次增量对账，返回补进索引的条目数。
//
// 流程：
//  1. 读变更日志的新增量（seq > 游标）；
//  2. 对每条变更，回查 sidecar 拿权威元数据；
//  3. 与索引里现有条目比对，不同才写入（幂等，不产生重复事件）；
//  4. 推进游标并持久化。
func (e *Engine) reconcileByChangeLog(ctx context.Context) (int, error) {
	src, ok := e.src.(ReconcileSource)
	if !ok {
		return 0, errors.New("catalog: incremental reconcile unsupported for this store")
	}
	cl := src.Changes()
	if cl == nil {
		return 0, errors.New("catalog: change log not enabled")
	}

	// 对账前排空 apply 队列：否则「队列里待 apply 的事件」与
	// 「对账补的事件」会乱序，索引状态不可预测。
	e.drainApply()

	e.mu.Lock()
	defer e.mu.Unlock()

	since := e.reconState.ChangeSeq
	recs, err := cl.ReadSince(since)
	if err != nil {
		return 0, fmt.Errorf("catalog: read change log: %w", err)
	}
	if len(recs) == 0 {
		return 0, nil
	}

	// 按 (bucket, key, versionID) 去重：同一对象的多次变更只回查一次。
	type key struct{ bucket, object, version string }
	latest := make(map[key]store.ChangeRecord)
	order := make([]key, 0, len(recs))
	for _, r := range recs {
		k := key{r.Bucket, r.Key, r.VersionID}
		if _, ok := latest[k]; !ok {
			order = append(order, k)
		}
		latest[k] = r
	}

	patched := 0
	var maxSeq uint64
	for _, k := range order {
		if err := ctx.Err(); err != nil {
			return patched, err
		}
		info, err := src.StatVersion(ctx, k.bucket, k.object, k.version)
		if err != nil {
			// 对象已被彻底删除（或版本已消失）：从索引里摘掉。
			if e.removeDoc(k.bucket, k.object, k.version) {
				patched++
			}
			continue
		}
		if e.upsertDocFromInfo(info) {
			patched++
		}
	}

	// 推进游标：本次读到的最大 seq 全部处理完毕。
	for _, r := range recs {
		if r.Seq > maxSeq {
			maxSeq = r.Seq
		}
	}
	e.reconState.ChangeSeq = maxSeq

	// 持久化游标（与索引状态一起落 MANIFEST，避免重启后重复扫描）。
	if err := e.writeManifestLocked(); err != nil {
		return patched, err
	}
	return patched, nil
}


// Reconcile 做一次对账，返回补进索引的条目数。
//
// 优先走**变更日志增量对账**（代价 O(变更数)，与对象总数无关）；
// 变更日志不可用时退回**扫描对账**（扫描量 O(对象总数)，仅补差异）。
//
// 之所以要有两条路径：变更日志是派生数据，可能被删除或截断；
// 扫描对账虽然贵，但能在日志缺失时仍然保证最终一致。
func (e *Engine) Reconcile(ctx context.Context) (int, error) {
	if _, ok := e.src.(ReconcileSource); ok {
		if cl := e.src.(ReconcileSource).Changes(); cl != nil {
			return e.reconcileByChangeLog(ctx)
		}
	}
	return e.reconcileByScan(ctx)
}


// reconcileByScan 是**扫描式对账**（兜底路径）。
//
// 遍历 sidecar 的每个版本，若索引里不存在该版本、或索引里的 ModTime
// 落后于 sidecar，就补一条 OpPut 事件。
//
// 注意：本路径的**扫描量是 O(对象总数)**，只是「补进索引的条目数」是
// O(变更数)。真正的 O(变更数) 路径是 reconcileByChangeLog。
// 之所以保留这条路径：变更日志是派生数据，可能被删除或截断；
// 扫描对账虽然贵，但能在日志缺失时仍然保证最终一致。
func (e *Engine) reconcileByScan(ctx context.Context) (int, error) {
	if e.rebuild == nil {
		return 0, errors.New("catalog: reconcile requires a rebuild source")
	}
	// 对账前排空 apply 队列，保证补丁事件按 seq 顺序叠加。
	e.drainApply()
	e.mu.Lock()
	defer e.mu.Unlock()

	patched := 0
	err := e.rebuild(func(ev Event) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if ev.Op != OpPut {
			return nil
		}
		d := ev.Doc
		pk := primaryKey(d.Bucket, d.Key, d.VersionID)
		old, ok := e.ix.primary.Get(pk)
		if ok && !old.ModTime.Before(d.ModTime) {
			// 索引里的这条不比 sidecar 旧，无需补。
			return nil
		}
		// 补一条：seq 递增、WAL 追加、索引 apply。
		e.seq++
		d.Seq = e.seq
		if err := e.wal.Append(e.seq, Event{Op: OpPut, Doc: d}); err != nil {
			return err
		}
		e.ix.apply(Event{Op: OpPut, Doc: d})
		e.walDocs++
		patched++
		return nil
	})
	if err != nil {
		return patched, err
	}
	return patched, nil
}

// removeDoc 从索引里删除一个版本；返回是否真的删掉了。
func (e *Engine) removeDoc(bucket, object, versionID string) bool {
	pk := primaryKey(bucket, object, versionID)
	if _, ok := e.ix.primary.Get(pk); !ok {
		return false
	}
	e.ix.apply(Event{Op: OpDel, Doc: Doc{Bucket: bucket, Key: object, VersionID: versionID, Seq: e.seq + 1}})
	e.seq++
	return true
}

// upsertDocFromInfo 用权威元数据更新索引；返回内容是否真的变了。
//
// 比对维度取「对查询有影响」的字段：ETag / Size / ContentType / ModTime /
// UserMeta / Tags / DeleteMarker。IsLatest 不比对——它由 sidecar 的版本顺序
// 决定，对账只补内容差异。
func (e *Engine) upsertDocFromInfo(info store.ObjectInfo) bool {
	versionID := info.VersionID
	if versionID == "" {
		versionID = store.NullVersionID
	}
	pk := primaryKey(info.Bucket, info.Name, versionID)
	old, ok := e.ix.primary.Get(pk)
	if ok && sameDocMeta(old, &info) {
		return false
	}
	d := docFromObjectInfo(info, old != nil && old.IsLatest)
	e.seq++
	d.Seq = e.seq
	e.ix.apply(Event{Op: OpPut, Doc: d})
	return true
}

// sameDocMeta 比较两个文档的「内容维度」是否一致。
func sameDocMeta(a *Doc, b *store.ObjectInfo) bool {
	if a.ETag != b.ETag || a.Size != b.Size || a.ContentType != b.ContentType {
		return false
	}
	if a.DeleteMarker != b.DeleteMarker {
		return false
	}
	if !a.ModTime.Equal(b.ModTime.UTC()) {
		return false
	}
	if len(a.UserMeta) != len(b.UserMetadata) {
		return false
	}
	for k, v := range a.UserMeta {
		if b.UserMetadata[k] != v {
			return false
		}
	}
	if len(a.Tags) != len(b.Tags) {
		return false
	}
	for k, v := range a.Tags {
		if b.Tags[k] != v {
			return false
		}
	}
	return true
}

// FullScanInterval 是周期性全量校验的默认间隔。
//
// 全量校验很贵（O(对象总数)），所以频率压得很低：它的作用是兜底
// 「变更日志丢失 / 被截断」的极端情况，而不是常规对账手段。
const FullScanInterval = 30 * time.Minute

// MaybeFullScan 判断是否到了做全量校验的时候；到了就做一次全量重建。
//
// 触发条件（满足其一）：
//   - 距上次全量校验超过 FullScanInterval；
//   - 增量对账失败（游标可能不连续，需要全量重来）。
func (e *Engine) MaybeFullScan(ctx context.Context, force bool) (bool, error) {
	e.mu.Lock()
	last := e.reconState.LastFullScan
	e.mu.Unlock()

	if !force && last != 0 && time.Since(time.Unix(0, last)) < FullScanInterval {
		return false, nil
	}
	if err := e.fullRebuild(); err != nil {
		return false, err
	}
	e.mu.Lock()
	e.reconState.LastFullScan = time.Now().UTC().UnixNano()
	e.reconState.ChangeSeq = 0
	_ = e.writeManifestLocked()
	e.mu.Unlock()
	return true, nil
}
