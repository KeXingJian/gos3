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

type reconcileCandidate struct {
	bucket, object, version string
	info                    store.VersionInfo
	missing                 bool
}

// currentSeq 返回已分配的最大 seq。
func (e *Engine) currentSeq() uint64 {
	e.seqMu.Lock()
	defer e.seqMu.Unlock()
	return e.seq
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

	// 第一阶段不持写锁：读日志 + 回查 sidecar。
	// StatVersion 是慢 I/O（每个变更一次磁盘/quorum 读），绝不能放在 e.mu 里做，
	// 否则对账期间所有 PUT/查询都会被一起堵住（基准里表现为周期性长停顿）。
	e.mu.RLock()
	since := e.reconState.ChangeSeq
	e.mu.RUnlock()
	startSeq := e.currentSeq()

	recs, err := cl.ReadSince(since)
	if err != nil {
		return 0, fmt.Errorf("catalog: read change log: %w", err)
	}
	if len(recs) == 0 {
		// 日志被裁剪后可能没有任何保留记录：若游标仍落后于末尾，
		// 说明缺失的区间已不可读，必须按缺口处理。
		if since < cl.Seq() {
			return 0, fmt.Errorf("%w: cursor %d behind head %d with no retained records", ErrCursorGap, since, cl.Seq())
		}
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
	seen := make(map[key]struct{}, len(recs))
	order := make([]key, 0, len(recs))
	for _, r := range recs {
		k := key{r.Bucket, r.Key, r.VersionID}
		if _, ok := seen[k]; ok {
			continue
		}
		seen[k] = struct{}{}
		order = append(order, k)
	}

	// 在锁外收集权威元数据。
	cands := make([]reconcileCandidate, 0, len(order))
	for _, k := range order {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		info, err := src.StatVersion(ctx, k.bucket, k.object, k.version)
		if err != nil {
			if errors.Is(err, store.ErrObjectNotFound) || errors.Is(err, store.ErrNoSuchVersion) {
				cands = append(cands, reconcileCandidate{bucket: k.bucket, object: k.object, version: k.version, missing: true})
				continue
			}
			// 其它错误（quorum 不足、盘不可用）：本轮不处理这条，游标**不推进**，下一轮重试。
			return 0, fmt.Errorf("catalog: stat version %s/%s: %w", k.bucket, k.object, err)
		}
		cands = append(cands, reconcileCandidate{bucket: k.bucket, object: k.object, version: k.version, info: info})
	}

	var maxSeq uint64
	for _, r := range recs {
		if r.Seq > maxSeq {
			maxSeq = r.Seq
		}
	}

	// 第二阶段：先等索引追平当前已分配的写入（不持锁、不阻塞 PUT），
	// 再逐条比对；只有真正缺失/不一致的候选才进入写补丁路径。
	if target := e.currentSeq(); target > 0 {
		e.WaitApplied(target)
	}

	patched := 0
	ownPatches := 0
	var maxPatchSeq uint64
	for _, c := range cands {
		if err := ctx.Err(); err != nil {
			return patched, err
		}
		if !e.candidateNeedsPatch(c) {
			continue
		}
		// 补丁在 writeGate 内重新回查 sidecar 后追加到 WAL/apply 队列：
		// 与 PUT 互斥保证不会用旧快照覆盖并发写入，同时补丁本身也走正常
		// apply 顺序，不再在持锁状态下直接改内存索引。
		did, seq, err := e.applyReconcilePatch(ctx, src, c.bucket, c.object, c.version, &c, startSeq, ownPatches)
		if err != nil {
			return patched, err
		}
		if did {
			ownPatches++
			patched++
			if seq > maxPatchSeq {
				maxPatchSeq = seq
			}
		}
	}
	if maxPatchSeq > 0 {
		e.WaitApplied(maxPatchSeq)
	}

	// 推进游标：本次读到的最大 seq 全部处理完毕。
	e.mu.Lock()
	e.reconState.ChangeSeq = maxSeq
	merr := e.writeManifestLocked()
	e.mu.Unlock()
	if merr != nil {
		return patched, merr
	}
	e.protectChangeLog(maxSeq)
	e.truncateChangeLog(maxSeq)
	return patched, nil
}

// candidateNeedsPatch 用当前索引状态判断候选是否仍需要补丁。
// 只在短读锁内检查，不阻塞 PUT（Append 不再依赖 e.mu）。
func (e *Engine) candidateNeedsPatch(c reconcileCandidate) bool {
	pk := primaryKey(c.bucket, c.object, c.version)
	e.mu.RLock()
	old, exists := e.ix.primary.Get(pk)
	e.mu.RUnlock()
	if c.missing {
		return exists
	}
	if !exists {
		return true
	}
	return !(sameDocMeta(old, &c.info.ObjectInfo) && old.IsLatest == c.info.IsLatest)
}

// applyReconcilePatch 在写闸门内回查权威元数据并追加一条补丁事件。
//
// 关键约束：
//   - StatVersion 是慢 I/O，只在确实需要补丁时执行（正常路径 0 次）。
//   - writeGate 与 PUT 的 Append 互斥，且 sidecar 写入先于 catalogue Append，
//     因此在闸门内回查 → 追加，不会出现「按旧 sidecar 删掉刚写入的新对象」。
//   - 补丁走 seq 分配 + WAL 追加 + applyQ 入队，与正常写入共享顺序和持久化语义；
//     durable 等待放在释放 writeGate 之后，避免 fsync 阻塞其它 PUT。
func (e *Engine) applyReconcilePatch(ctx context.Context, src ReconcileSource, bucket, object, version string, cached *reconcileCandidate, startSeq uint64, ownPatches int) (bool, uint64, error) {
	e.writeGate.Lock()
	var info store.VersionInfo
	missing := false
	if cached != nil && (src == nil || e.currentSeq() == startSeq+uint64(ownPatches)) {
		// 与第一阶段之间没有任何新的 catalog 写入：第一阶段回查到的权威值仍然有效。
		// （并发 PUT 的 sidecar 先写、catalog 后追加；若其追加还没发生，它会在本次
		// 补丁之后分配更大的 seq 并覆盖补丁，因此不会用旧值覆盖新写入。）
		info = cached.info
		missing = cached.missing
	} else if src != nil {
		vi, err := src.StatVersion(ctx, bucket, object, version)
		if err != nil && !errors.Is(err, store.ErrObjectNotFound) && !errors.Is(err, store.ErrNoSuchVersion) {
			e.writeGate.Unlock()
			return false, 0, fmt.Errorf("catalog: stat version %s/%s: %w", bucket, object, err)
		}
		if err != nil {
			missing = true
		} else {
			info = vi
		}
	} else {
		e.writeGate.Unlock()
		return false, 0, errors.New("catalog: reconcile patch requires authoritative metadata")
	}

	var ev Event
	need := false
	if missing {
		// sidecar 中已不存在该版本：只有索引里仍残留时才需要删。
		pk := primaryKey(bucket, object, version)
		e.mu.RLock()
		_, exists := e.ix.primary.Get(pk)
		e.mu.RUnlock()
		if exists {
			ev = Event{Op: OpDel, Doc: Doc{Bucket: bucket, Key: object, VersionID: version}}
			need = true
		}
	} else {
		vid := info.VersionID
		if vid == "" {
			vid = store.NullVersionID
		}
		pk := primaryKey(info.Bucket, info.Name, vid)
		e.mu.RLock()
		old, exists := e.ix.primary.Get(pk)
		e.mu.RUnlock()
		if !exists || !sameDocMeta(old, &info.ObjectInfo) || old.IsLatest != info.IsLatest {
			d := docFromObjectInfo(info.ObjectInfo, info.IsLatest)
			ev = Event{Op: OpPut, Doc: d}
			if d.IsLatest {
				if lister, ok := e.src.(versionLister); ok {
					ev.OldVersions = oldVersionsOf(ctx, lister, bucket, object, d.VersionID)
				}
			}
			need = true
		}
	}
	if !need {
		e.writeGate.Unlock()
		return false, 0, nil
	}

	wal := e.wal
	seq, err := e.appendEventUnderGate(ev)
	if err != nil {
		e.writeGate.Unlock()
		return false, 0, err
	}
	e.writeGate.Unlock()

	if err := wal.WaitDurable(seq); err != nil {
		e.appendWG.Done()
		return false, seq, fmt.Errorf("catalog: wal append patch: %w", err)
	}
	e.appendWG.Done()
	return true, seq, nil
}

// appendEventUnderGate 在已持有 writeGate 时追加一条事件（不等待 fsync）。
// 调用方负责在释放闸门后调用 wal.WaitDurable(seq) 与 appendWG.Done()。
func (e *Engine) appendEventUnderGate(ev Event) (uint64, error) {
	e.seqMu.Lock()
	e.seq++
	ev.Doc.Seq = e.seq
	seq := e.seq
	if err := e.wal.Append(seq, ev); err != nil {
		e.seqMu.Unlock()
		return 0, err
	}
	e.appendWG.Add(1)
	e.seqMu.Unlock()
	// 入队仍在 writeGate 内，保证 apply 顺序 = seq 顺序。
	e.applyQ <- ev
	return seq, nil
}

// Reconcile 做一次对账，返回补进索引的条目数。
//
// 优先走**变更日志增量对账**（代价 O(变更数)，与对象总数无关）；
// 变更日志不可用、或游标断裂（中间有记录丢失）时退回**扫描对账**
// （扫描量 O(对象总数)，仅补差异）。
//
// 之所以要有两条路径：变更日志是派生数据，可能被删除或截断；
// 扫描对账虽然贵，但能在日志缺失时仍然保证最终一致。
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
			e.logGap(err)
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

// reconcileByScan 是**扫描式对账**（兜底路径）。
//
// 扫描（走 sidecar 元数据文件）耗时与对象总数成正比，绝不能在持有
// writeGate/e.mu 的情况下做：这里只逐条在短读锁内比对索引、收集需要
// 补丁的候选，扫描结束后再按候选逐条补丁。健康路径候选为 0，不产生写锁。
func (e *Engine) reconcileByScan(ctx context.Context) (int, error) {
	if e.rebuild == nil {
		return 0, errors.New("catalog: reconcile requires a rebuild source")
	}
	src, _ := e.src.(ReconcileSource)

	// 扫描开始前记录 changelog 尾部：扫描期间并发写入产生的变更序号更大，
	// 留给下一轮增量对账处理；本轮最多确认消费到这里，避免把并发变更误判为已覆盖。
	tail := e.changeLogSeq()
	startSeq := e.currentSeq()

	cands := make([]reconcileCandidate, 0, 64)
	err := e.rebuild(func(ev Event) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if ev.Op != OpPut {
			return nil
		}
		d := ev.Doc
		pk := primaryKey(d.Bucket, d.Key, d.VersionID)
		e.mu.RLock()
		old, ok := e.ix.primary.Get(pk)
		e.mu.RUnlock()
		if ok && !old.ModTime.Before(d.ModTime) {
			// 索引里的这条不比 sidecar 旧，无需补。
			return nil
		}
		cands = append(cands, reconcileCandidate{
			bucket: d.Bucket, object: d.Key, version: d.VersionID,
			info: store.VersionInfo{
				ObjectInfo: store.ObjectInfo{
					Bucket: d.Bucket, Name: d.Key, VersionID: d.VersionID,
					DeleteMarker: d.DeleteMarker, Size: d.Size, ETag: d.ETag,
					ContentType: d.ContentType, UserMetadata: d.UserMeta,
					Tags: d.Tags, ModTime: d.ModTime,
				},
				IsLatest: d.IsLatest,
			},
		})
		return nil
	})
	if err != nil {
		return 0, err
	}

	patched := 0
	ownPatches := 0
	var maxPatchSeq uint64
	for _, c := range cands {
		if err := ctx.Err(); err != nil {
			return patched, err
		}
		var did bool
		var seq uint64
		cached := c
		did, seq, err = e.applyReconcilePatch(ctx, src, c.bucket, c.object, c.version, &cached, startSeq, ownPatches)
		if err != nil {
			return patched, err
		}
		if did {
			ownPatches++
			patched++
			if seq > maxPatchSeq {
				maxPatchSeq = seq
			}
		}
	}
	if maxPatchSeq > 0 {
		e.WaitApplied(maxPatchSeq)
	}

	e.mu.Lock()
	e.reconState.ChangeSeq = tail
	merr := e.writeManifestLocked()
	e.mu.Unlock()
	if merr != nil {
		return patched, merr
	}
	e.protectChangeLog(tail)
	e.truncateChangeLog(tail)
	return patched, nil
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
