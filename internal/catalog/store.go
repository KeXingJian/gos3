package catalog

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kxj/gos3/internal/store"
)

// Indexed 是 store.Store 的装饰器：**写路径同步建索引**，未覆盖的方法原样透传（内嵌 Store）。
//
// 写路径语义（v2，从 write-behind 改为 write-through）：
//
//	对象写入 sidecar 成功 → 同步追加 WAL（等到 fsync）→ 同步 apply 到索引
//
// 于是「对象已落盘」蕴含「索引条目已落 WAL」，崩溃后两者不会分叉：
//   - 对象落盘但索引未落 WAL：崩溃后索引缺这条 → 靠增量对账补齐；
//   - 索引落 WAL 但对象未落盘：不可能发生（顺序反了）。
//
// 之前「异步队列 + 队列满丢事件 + 周期全量重建」的组合，会让
// 「PUT 返回成功」与「索引里有这条」之间存在无界窗口；同步路径消除了这个窗口。
type Indexed struct {
	store.Store
	eng               *Engine
	log               *slog.Logger
	reconcileInterval time.Duration
	stop              chan struct{}
	done              chan struct{}
	reconcileDone     chan struct{}
	reconcileMu       sync.Mutex
	// indexErr 记录最近一次索引写入失败（对象已落盘但索引未跟上）。
	// 置位后状态为 dirty，由增量对账修复。
	indexErr atomic.Pointer[error]
	// indexFailures 累计索引写入失败次数。
	indexFailures atomic.Uint64
	// replicator 把本节点产生的索引事件同步复制到集群其他节点（单机模式为 nil）。
	replMu     sync.RWMutex
	replicator Replicator
}

// Replicator 把一条索引事件同步复制到集群其他节点。
//
// 在集群模式下，sidecar 元数据通过 writeMetaAll 写到所有节点，因此每个节点
// 都拥有完整的权威元数据；Catalog 索引也必须同步写到所有节点，否则其他节点
// 查询会看不到这次变更。复制失败必须作为事务失败返回给调用方。
type Replicator interface {
	Replicate(ctx context.Context, ev Event) error
}

// New 构建 Catalog：创建引擎（含全量重建源）并用 Indexed 包装底层 store。
// 返回的 *Indexed 实现 store.Store，可直接替换底层 store 使用。
func New(st store.Store, cfg Config, log *slog.Logger) (*Indexed, error) {
	if log == nil {
		log = slog.Default()
	}
	// 把底层 store 传给引擎：增量对账要用它的变更日志 + 权威元数据回查。
	cfg.Logger = log
	eng, err := NewEngine(cfg, rebuildFromStore(context.Background(), st))
	if err != nil {
		return nil, err
	}
	eng.src = st
	eng.protectChangeLog(eng.reconState.ChangeSeq)
	indexed := NewIndexed(st, eng, 0, log)
	interval := cfg.ReconcileInterval
	if interval <= 0 {
		interval = 5 * time.Minute
	}
	indexed.reconcileInterval = interval
	indexed.reconcileDone = make(chan struct{})
	go indexed.reconcileLoop()
	return indexed, nil
}

// NewIndexed 用指定引擎包装底层 store。
//
// queueSize 参数已废弃（写路径不再走队列），保留是为了兼容既有调用方。
func NewIndexed(st store.Store, eng *Engine, queueSize int, log *slog.Logger) *Indexed {
	if log == nil {
		log = slog.Default()
	}
	return &Indexed{Store: st, eng: eng, log: log, stop: make(chan struct{})}
}

// reconcileLoop 周期性做**增量**对账：只把 sidecar 里「比索引新的」对象补进索引，
func (s *Indexed) reconcileLoop() {
	defer close(s.reconcileDone)
	ticker := time.NewTicker(s.reconcileInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			s.reconcileMu.Lock()
			n, err := s.eng.Reconcile(context.Background())
			if err != nil {
				s.log.Warn("[gos3: catalog-reconcile-failed]", "error", err.Error())
			} else {
				s.indexErr.Store(nil)
				s.log.Info("[gos3: catalog-reconciled]", "docs", s.eng.Status().Docs, "patched", n)
			}
			s.reconcileMu.Unlock()
		case <-s.stop:
			return
		}
	}
}

// index 把一条事件写进引擎：同步落 WAL（保证与对象存储一致）+ 异步构建索引。
//
// 失败时**不把错误返回给调用方**：对象已经落盘 sidecar，此时让 PUT 失败会
// 让客户端误以为没写成功（实际数据已在），造成重复写入与语义歧义。
// 正确做法是：标记 dirty，由增量对账补齐。
//
// 注意：只有 WAL 落盘失败才需要记 dirty —— 那意味着「变更没进 WAL」，
// 崩溃后会丢。索引 apply 失败（WAL 已落盘）则不算数据不一致，
// 重启重放会补上，只是当前进程索引暂时缺这条。
//
// 集群模式例外：其他节点的 sidecar 也已经写入，若索引同步失败，其他节点
// 的索引会与 sidecar 永久分叉（它们的本地 changelog 不含这次变更）。因此
// 有 replicator 时，索引写入/复制失败必须返回错误，由调用方按事务失败处理。
func (s *Indexed) index(ctx context.Context, ev Event) error {
	localErr := s.eng.Append(ev)
	if localErr != nil {
		s.indexFailures.Add(1)
		s.indexErr.Store(&localErr)
		s.log.Warn("[gos3: catalog-index-failed]", "error", localErr.Error(),
			"bucket", ev.Doc.Bucket, "key", ev.Doc.Key)
	}
	r := s.getReplicator()
	if r == nil {
		// 单机模式保持原有语义：对象已落盘，失败只标记 dirty 交给对账。
		return nil
	}
	if localErr != nil {
		return fmt.Errorf("catalog: index local event: %w", localErr)
	}
	if err := r.Replicate(ctx, ev); err != nil {
		s.indexFailures.Add(1)
		s.indexErr.Store(&err)
		s.log.Warn("[gos3: catalog-replicate-failed]", "error", err.Error(),
			"bucket", ev.Doc.Bucket, "key", ev.Doc.Key)
		return fmt.Errorf("catalog: replicate event: %w", err)
	}
	return nil
}

// ApplyCatalogEventJSON 接收对端节点推送的索引事件并同步写入本地引擎。
// 供 peer 控制面（PeerService.ApplyCatalog）调用：返回成功时事件已 fsync 进 WAL。
func (s *Indexed) ApplyCatalogEventJSON(ctx context.Context, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var ev Event
	if err := json.Unmarshal(data, &ev); err != nil {
		return fmt.Errorf("catalog: decode remote event: %w", err)
	}
	if err := s.eng.Append(ev); err != nil {
		s.indexFailures.Add(1)
		s.indexErr.Store(&err)
		s.log.Warn("[gos3: catalog-remote-apply-failed]", "error", err.Error(),
			"bucket", ev.Doc.Bucket, "key", ev.Doc.Key)
		return err
	}
	return nil
}

// Close 停止对账，关闭引擎。
func (s *Indexed) Close() {
	close(s.stop)
	if s.reconcileDone != nil {
		<-s.reconcileDone
	}
	_ = s.eng.Close()
}

// Engine 返回底层引擎（供查询层/状态接口使用）。
func (s *Indexed) Engine() *Engine { return s.eng }

// SetReplicator 注入跨节点索引复制器（单机模式不注入，保持 nil）。
func (s *Indexed) SetReplicator(r Replicator) {
	s.replMu.Lock()
	s.replicator = r
	s.replMu.Unlock()
}

func (s *Indexed) getReplicator() Replicator {
	s.replMu.RLock()
	defer s.replMu.RUnlock()
	return s.replicator
}

// Dropped 返回索引写入失败次数（写路径已改为同步，正常情况恒为 0）。
//
// 保留这个方法是为了兼容既有指标采集（dropped gauge）；语义已从
// 「队列满丢事件」变成「同步索引写失败」。
func (s *Indexed) Dropped() uint64 { return s.indexFailures.Load() }

// Status 返回引擎 + 队列的运行状态，供 /gos3/admin/catalog/status 使用。
func (s *Indexed) Status() Status {
	st := s.eng.Status()
	st.Dropped = s.indexFailures.Load()
	if st.Dropped > 0 {
		st.State = "lagging"
	}
	return st
}

// ApplyStatus 返回轻量级 apply 进度（供压测端等待 apply 队列排空）。
func (s *Indexed) ApplyStatus() ApplyStatus { return s.eng.ApplyStatus() }

// Rebuild 触发一次全量重建（管理端 reindex）。重建以 sidecar 为真相，
// 成功后可清空累计 dropped 计数，让 status 从 lagging 回到 ready。
func (s *Indexed) Rebuild() error {
	if s.reconcileDone != nil {
		s.reconcileMu.Lock()
		defer s.reconcileMu.Unlock()
	}
	if err := s.eng.fullRebuild(); err != nil {
		return err
	}
	s.indexFailures.Store(0)
	s.indexErr.Store(nil)
	return nil
}

// Search 查询索引。
func (s *Indexed) Search(f Filter) (SearchResult, error) { return s.eng.Search(f) }

// Stats 聚合查询索引。
func (s *Indexed) Stats(opts StatsOptions) (StatsResult, error) { return s.eng.Stats(opts) }

// List 从内存索引列出对象（管理端 bucket 浏览用），避免暴力遍历 sidecar。
func (s *Indexed) List(bucket string, opts store.ListOptions) store.ListObjectsResult {
	return s.eng.List(bucket, opts)
}

// ---- 覆盖写路径 ----

func (s *Indexed) PutObject(ctx context.Context, bucket, object string, data io.Reader, size int64, contentType string, userMeta map[string]string) (store.ObjectInfo, error) {
	info, err := s.Store.PutObject(ctx, bucket, object, data, size, contentType, userMeta)
	if err == nil {
		// 对象已落盘 → 同步建索引（WAL fsync + apply）。
		d := docFromObjectInfo(info, true)
		ev := Event{Op: OpPut, Doc: d, OldVersions: s.oldVersions(ctx, bucket, object, d.VersionID)}
		if ierr := s.index(ctx, ev); ierr != nil {
			return info, ierr
		}
	}
	return info, err
}

func (s *Indexed) DeleteObject(ctx context.Context, bucket, object, versionID string) (store.DeleteResult, error) {
	res, err := s.Store.DeleteObject(ctx, bucket, object, versionID)
	if err == nil {
		if ierr := s.indexDelete(ctx, bucket, object, res); ierr != nil {
			return res, ierr
		}
	}
	return res, err
}

// DeleteObjects 逐个调用底层 DeleteObject 以拿到真实的删除结果。
// 不能复用请求里的 VersionID：非版本化删除的主键是 "null"、版本化删除会生成
// 删除标记，直接按请求参数入索引会写错主键或丢掉删除标记。
func (s *Indexed) DeleteObjects(ctx context.Context, bucket string, objects []store.ObjectToDelete) []error {
	errs := make([]error, len(objects))
	for i, obj := range objects {
		res, err := s.Store.DeleteObject(ctx, bucket, obj.Object, obj.VersionID)
		if err != nil {
			errs[i] = err
			continue
		}
		if ierr := s.indexDelete(ctx, bucket, obj.Object, res); ierr != nil {
			errs[i] = ierr
		}
	}
	return errs
}

// indexDelete 按底层删除的真实结果同步写入索引。
func (s *Indexed) indexDelete(ctx context.Context, bucket, object string, res store.DeleteResult) error {
	if res.VersionID == "" {
		res.VersionID = store.NullVersionID
	}
	if res.DeleteMarker {
		d := Doc{
			Bucket: bucket, Key: object, VersionID: res.VersionID,
			DeleteMarker: true, IsLatest: true, ModTime: time.Now().UTC(),
		}
		return s.index(ctx, Event{Op: OpPut, Doc: d, OldVersions: s.oldVersions(ctx, bucket, object, res.VersionID)})
	}
	return s.index(ctx, Event{Op: OpDel, Doc: Doc{Bucket: bucket, Key: object, VersionID: res.VersionID}})
}

func (s *Indexed) PutObjectTagging(ctx context.Context, bucket, object, versionID string, tags map[string]string) error {
	if err := s.Store.PutObjectTagging(ctx, bucket, object, versionID, tags); err != nil {
		return err
	}
	return s.indexTagVersion(ctx, bucket, object, versionID)
}
func (s *Indexed) DeleteObjectTagging(ctx context.Context, bucket, object, versionID string) error {
	if err := s.Store.DeleteObjectTagging(ctx, bucket, object, versionID); err != nil {
		return err
	}
	return s.indexTagVersion(ctx, bucket, object, versionID)
}

// indexTagVersion 把受影响版本的最新元数据同步写进索引。
//
// versionID 为空表示「操作的是当前最新版本」：此时按 IsLatest 匹配，
// 不能先归一化成 "null" —— 版本化桶的最新版本号是随机串而不是 "null"，
// 归一化后永远匹配不上，标签就再也进不了索引。
func (s *Indexed) indexTagVersion(ctx context.Context, bucket, object, versionID string) error {
	res, err := s.Store.ListVersionsOfObject(ctx, bucket, object)
	if err != nil {
		if errors.Is(err, store.ErrObjectNotFound) {
			return nil
		}
		return err
	}
	for _, v := range res.Versions {
		if versionID != v.VersionID && !(versionID == "" && v.IsLatest) {
			continue
		}
		d := docFromObjectInfo(v.ObjectInfo, v.IsLatest)
		ev := Event{Op: OpPut, Doc: d}
		if d.IsLatest {
			ev.OldVersions = oldVersionsOfVersions(res.Versions, d.VersionID)
		}
		return s.index(ctx, ev)
	}
	return nil
}

func (s *Indexed) CompleteMultipartUpload(ctx context.Context, bucket, object, uploadID string, parts []store.CompletePart) (store.ObjectInfo, error) {
	info, err := s.Store.CompleteMultipartUpload(ctx, bucket, object, uploadID, parts)
	if err == nil {
		d := docFromObjectInfo(info, true)
		ev := Event{Op: OpPut, Doc: d, OldVersions: s.oldVersions(ctx, bucket, object, d.VersionID)}
		if ierr := s.index(ctx, ev); ierr != nil {
			return info, ierr
		}
	}
	return info, err
}

// ---- 工具 ----

// versionLister 是 sidecar 的单对象版本查询能力（store.Store 都实现）。
type versionLister interface {
	ListVersionsOfObject(ctx context.Context, bucket, object string) (store.ListVersionsResult, error)
}

// oldVersions 从 sidecar 取该对象除 exceptVersionID 外的所有版本号。
// 查询失败返回 nil，让索引侧回退到按前缀扫描，保证不会漏清 IsLatest；
// 对象没有旧版本时返回非 nil 空切片，索引侧可直接跳过 clearLatest。
func (s *Indexed) oldVersions(ctx context.Context, bucket, object, exceptVersionID string) []string {
	return oldVersionsOf(ctx, s.Store, bucket, object, exceptVersionID)
}

func oldVersionsOf(ctx context.Context, st versionLister, bucket, object, exceptVersionID string) []string {
	res, err := st.ListVersionsOfObject(ctx, bucket, object)
	if err != nil {
		return nil
	}
	return oldVersionsOfVersions(res.Versions, exceptVersionID)
}

func oldVersionsOfVersions(versions []store.VersionInfo, exceptVersionID string) []string {
	out := make([]string, 0, len(versions))
	for _, v := range versions {
		vid := v.VersionID
		if vid == "" {
			vid = store.NullVersionID
		}
		if vid != exceptVersionID {
			out = append(out, vid)
		}
	}
	return out
}

func docFromObjectInfo(info store.ObjectInfo, latest bool) Doc {
	// store 在非版本化 PUT 返回的 ObjectInfo.VersionID 为空串，但 sidecar 存的是 "null"，
	// 归一化到 null，保证写路径与重建路径的主键一致。
	if info.VersionID == "" {
		info.VersionID = store.NullVersionID
	}
	return Doc{
		Bucket: info.Bucket, Key: info.Name, VersionID: info.VersionID,
		IsLatest: latest, DeleteMarker: info.DeleteMarker,
		Size: info.Size, ETag: info.ETag, ContentType: info.ContentType,
		UserMeta: info.UserMetadata, Tags: info.Tags, ModTime: info.ModTime,
	}
}

// rebuildFromStore 从底层 store 的 sidecar 元数据全量重建（作为引擎的 rebuild 源）。
//
// WalkVersions 对每个 key 是「最新版本在前」，而引擎按 emit 顺序递增分配 Seq。
// 为了让「最后写入的版本 Seq 最大」，这里按 key 缓冲后倒序 emit（旧版本先出），
// 否则重建后删除最新版本时 promoteLatest 会选错下一个版本。
func rebuildFromStore(ctx context.Context, st store.Store) RebuildFunc {
	return func(emit func(Event) error) error {
		buckets, err := st.ListBuckets(ctx)
		if err != nil {
			return err
		}
		for _, b := range buckets {
			pending := make([]Doc, 0, 4)
			curKey := ""
			flush := func() error {
				for i := len(pending) - 1; i >= 0; i-- {
					if err := emit(Event{Op: OpPut, Doc: pending[i]}); err != nil {
						return err
					}
				}
				pending = nil
				return nil
			}

			err := st.WalkVersions(ctx, b.Name, func(v store.VersionInfo) error {
				if v.Name != curKey {
					if err := flush(); err != nil {
						return err
					}
					curKey = v.Name
				}
				pending = append(pending, docFromObjectInfo(v.ObjectInfo, v.IsLatest))
				return nil
			})
			if err != nil {
				return err
			}
			if err := flush(); err != nil {
				return err
			}
		}
		return nil
	}
}
