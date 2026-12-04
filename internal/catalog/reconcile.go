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

// ErrCursorGap 表示变更日志的 seq 不连续：中间有记录丢了
// （段被清理、文件被截断、日志被删）。此时增量对账必然漏变更，
// 必须退回全量扫描，不能继续推进游标。
var ErrCursorGap = errors.New("catalog: change log cursor gap")

// ReconcileSource 是增量对账的数据源：能提供变更日志并回查单个对象的权威元数据。
type ReconcileSource interface {
	// Changes 返回变更日志；返回 nil 表示该后端不支持增量对账。
	Changes() *store.ChangeLog
	// StatVersion 返回对象某版本的权威元数据；对象不存在时返回 error。
	//
	// 返回值带 IsLatest：sidecar 的版本顺序是「谁是最新版本」的唯一权威，
	// 对账必须按它来，不能靠索引里的旧值推断。
	StatVersion(ctx context.Context, bucket, object, versionID string) (store.VersionInfo, error)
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

	// 游标连续性检查：变更日志里的 seq 必须是 since+1 开始的连续序列。
	//
	// 不连续意味着中间有记录丢了（段被清理、文件被截断、日志被删）。
	// 此时增量对账**必然漏变更**，必须退回全量扫描，不能继续推进游标。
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
			//
			// 只有「对象整体消失」才摘；其它错误（如 quorum 不足）不能当成删除，
			// 否则一次读失败就会把索引里的对象误删。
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
			// 其它错误（quorum 不足、盘不可用）：本轮不处理这条，
			// 游标**不推进**，下一轮重试。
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

// FullScanInterval 是周期性全量校验的默认间隔。
//
// 全量校验很贵（O(对象总数)），所以频率压得很低：它的作用是兜底
// 「变更日志丢失 / 被截断」的极端情况，而不是常规对账手段。
const FullScanInterval = 30 * time.Minute

// MaybeFullScan 判断是否到了做全量校验的时候；到了就做一次全量重建。
//
// 触发条件：
//   - force=true（人工触发）；
//   - 距上次全量校验超过 FullScanInterval。
//
// 全量重建后游标必须**校准到变更日志的当前末尾**（而不是重置为 0）：
// 重建时 sidecar 已经是全部真相，日志里「游标之前」的变更都已被覆盖，
// 从头再对账一遍只是白做功；同时把游标置 0 会让下一轮增量对账
// 把历史变更全部重放一遍。
func (e *Engine) MaybeFullScan(ctx context.Context, force bool) (bool, error) {
	e.mu.Lock()
	last := e.reconState.LastFullScan
	e.mu.Unlock()

	if !force && last != 0 && time.Since(time.Unix(0, last)) < FullScanInterval {
		return false, nil
	}
	// fullRebuild 内部会自行加锁（它替换整个索引后端），这里不能持锁调用。
	if err := e.fullRebuild(); err != nil {
		return false, err
	}
	// 校准游标：对齐到变更日志当前末尾。
	var seq uint64
	if src, ok := e.src.(ReconcileSource); ok {
		if cl := src.Changes(); cl != nil {
			seq = cl.Seq()
		}
	}
	e.mu.Lock()
	e.reconState.LastFullScan = time.Now().UTC().UnixNano()
	e.reconState.ChangeSeq = seq
	if err := e.writeManifestLocked(); err != nil {
		e.mu.Unlock()
		return true, err
	}
	e.mu.Unlock()
	return true, nil
}
