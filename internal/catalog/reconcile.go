package catalog

import (
	"context"
	"errors"
	"fmt"

	"github.com/kxj/gos3/internal/store"
)

// 增量对账（incremental reconcile）。
// ## 兜底
//   - **游标不连续时立即降级为扫描对账**：检测到 ErrCursorGap 触发，
//     不做周期性全量重建（千万级对象下会造成周期卡顿）。
//   - **人工 reindex / 致命错误**：管理端显式触发或索引结构损坏时全量重建。

// reconcileState 是对账状态，持久化在 MANIFEST 里。
type reconcileState struct {
	// ChangeSeq 是已对账到的 changelog seq（含义：该 seq 之前的变更都已处理）。
	ChangeSeq uint64 `json:"changeSeq"`
	// LastFullScan 是上次全量校验的时间（Unix 纳秒）。
	LastFullScan int64 `json:"lastFullScan"`
}

// ErrCursorGap 表示变更日志的 seq 不连续：中间有记录丢了
// （段被清理、文件被截断、日志被删）。此时增量对账必然漏变更，
// 必须退回全量扫描，不能继续推进游标。
var ErrCursorGap = errors.New("catalog: change log cursor gap")

// ReconcileSource 是增量对账的数据源：能提供变更日志并回查单个对象的权威元数据。
type ReconcileSource interface {
	// Changes 返回变更日志；返回 nil 表示该后端不支持增量对账。
	Changes() *store.ChangeLog
	// StatVersion 返回对象某版本的权威元数据；对象不存在时返回 error。
	StatVersion(ctx context.Context, bucket, object, versionID string) (store.VersionInfo, error)
}

// Reconcile 做一次增量对账，返回补进索引的条目数。
func (e *Engine) reconcileByChangeLog(ctx context.Context) (int, error) {
	src, ok := e.src.(ReconcileSource)
	if !ok {
		return 0, errors.New("catalog: incremental reconcile unsupported for this store")
	}
	cl := src.Changes()
	if cl == nil {
		return 0, errors.New("catalog: change log not enabled")
	}

	// 关写路径闸门并等在途 fsync，防止 drainApply 之后、加锁之前有新写入
	// 插入：否则「队列里待 apply 的事件」与「对账补的事件」会乱序，
	// 索引状态（appliedSeq）不可预测。
	e.writeGate.Lock()
	defer e.writeGate.Unlock()
	e.appendWG.Wait()

	// 对账前排空 apply 队列：此时已无新写入分配 seq，索引追上 WAL 后保持静止。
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

	// 游标连续性检查
	if recs[0].Seq != since+1 {
		return 0, fmt.Errorf("%w: expect seq %d, got %d", ErrCursorGap, since+1, recs[0].Seq)
	}
	for i := 1; i < len(recs); i++ {
		if recs[i].Seq != recs[i-1].Seq+1 {
			return 0, fmt.Errorf("%w: seq jump %d -> %d", ErrCursorGap, recs[i-1].Seq, recs[i].Seq)
		}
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
			// 版本已不存在（对象被彻底删除，或该版本被移除）：从索引里摘掉。
			if errors.Is(err, store.ErrObjectNotFound) || errors.Is(err, store.ErrNoSuchVersion) {
				removed, rerr := e.removeDoc(k.bucket, k.object, k.version)
				if rerr != nil {
					return patched, rerr
				}
				if removed {
					patched++
				}
				continue
			}
			// 其它错误（quorum 不足、盘不可用）：本轮不处理这条，游标**不推进**，下一轮重试。
			return patched, fmt.Errorf("catalog: stat version %s/%s: %w", k.bucket, k.object, err)
		}
		updated, uerr := e.upsertDocFromInfo(info)
		if uerr != nil {
			return patched, uerr
		}
		if updated {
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
// 变更日志不可用、或游标断裂（中间有记录丢失）时退回**扫描对账**
// （扫描量 O(对象总数)，仅补差异）。
//
// 之所以要有两条路径：变更日志是派生数据，可能被删除或截断；
// 扫描对账虽然贵，但能在日志缺失时仍然保证最终一致。
//
// 降级到扫描对账时会把游标重置为 0（ChangeSeq=0），并打日志说明原因，
// 便于运维发现「增量对账长期不生效」。
func (e *Engine) Reconcile(ctx context.Context) (int, error) {
	if src, ok := e.src.(ReconcileSource); ok {
		if cl := src.Changes(); cl != nil {
			n, err := e.reconcileByChangeLog(ctx)
			if err == nil {
				return n, nil
			}
			if !errors.Is(err, ErrCursorGap) {
				return n, err
			}
			// 游标断裂：增量对账会漏变更，必须退回全量扫描。
			// 重置游标，让下一轮从变更日志头部重新增量对账。
			e.logGap(err)
			e.resetCursor()
			return e.reconcileByScan(ctx)
		}
	}
	return e.reconcileByScan(ctx)
}

// logGap 记录游标断裂的降级事件（便于运维发现增量对账失效）。
func (e *Engine) logGap(err error) {
	e.log.Warn("[gos3: catalog-reconcile-degraded]",
		"reason", "cursor-gap", "error", err.Error(),
		"detail", "变更日志不连续，本轮退回全量扫描对账")
}

// resetCursor 把增量对账游标重置为 0（强制下一轮重新增量对账）。
func (e *Engine) resetCursor() {
	e.mu.Lock()
	e.reconState.ChangeSeq = 0
	_ = e.writeManifestLocked()
	e.mu.Unlock()
}

// reconcileByScan 是**扫描式对账**（兜底路径）。
func (e *Engine) reconcileByScan(ctx context.Context) (int, error) {
	if e.rebuild == nil {
		return 0, errors.New("catalog: reconcile requires a rebuild source")
	}
	// 关写路径闸门并等在途 fsync，防止 drainApply 之后、加锁之前有新写入
	// 插入，保证补丁事件按 seq 顺序叠加。
	e.writeGate.Lock()
	defer e.writeGate.Unlock()
	e.appendWG.Wait()

	// 对账前排空 apply 队列，此时已无新写入分配 seq。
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
//
// 删除事件同样要**先落 WAL**再改内存索引：游标推进后，
// 若这批补丁没进 WAL，崩溃重启就会「游标已推进、索引却没有补丁」——
// 补丁被永久跳过。对账补丁的持久化要求与写路径一致。
func (e *Engine) removeDoc(bucket, object, versionID string) (bool, error) {
	pk := primaryKey(bucket, object, versionID)
	if _, ok := e.ix.primary.Get(pk); !ok {
		return false, nil
	}
	e.seq++
	ev := Event{Op: OpDel, Doc: Doc{Bucket: bucket, Key: object, VersionID: versionID, Seq: e.seq}}
	if err := e.wal.AppendDurable(e.seq, ev); err != nil {
		e.seq--
		return false, fmt.Errorf("catalog: wal append del: %w", err)
	}
	e.ix.apply(ev)
	return true, nil
}

// upsertDocFromInfo 用权威元数据更新索引；返回内容是否真的变了。
//
// 比对维度取「对查询有影响」的字段：ETag / Size / ContentType / ModTime /
// UserMeta / Tags / DeleteMarker。
//
// IsLatest **以 sidecar 为准**（sidecar 的版本顺序决定谁是最新版本）：
// 增量对账不能沿用索引里的旧 IsLatest —— 那是上一轮的旧真相。
// 覆盖写会新增一个版本并把旧版本的 IsLatest 清掉，若沿用旧值，
// 索引里会同时存在两个 IsLatest=true 的版本，查询层按 IsLatest 过滤时
// 会把旧版本也列出来。
//
// 补丁事件同样先落 WAL（fsync）再改内存索引，理由同 removeDoc。
func (e *Engine) upsertDocFromInfo(info store.VersionInfo) (bool, error) {
	versionID := info.VersionID
	if versionID == "" {
		versionID = store.NullVersionID
	}
	pk := primaryKey(info.Bucket, info.Name, versionID)
	old, ok := e.ix.primary.Get(pk)
	if ok && sameDocMeta(old, &info.ObjectInfo) && old.IsLatest == info.IsLatest {
		return false, nil
	}
	d := docFromObjectInfo(info.ObjectInfo, info.IsLatest)
	e.seq++
	d.Seq = e.seq
	ev := Event{Op: OpPut, Doc: d}
	if err := e.wal.AppendDurable(e.seq, ev); err != nil {
		e.seq--
		return false, fmt.Errorf("catalog: wal append put: %w", err)
	}
	e.ix.apply(ev)
	return true, nil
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
