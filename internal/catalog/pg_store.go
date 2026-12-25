package catalog

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kxj/gos3/internal/metrics"
)

// PostgreSQL 后端：用真实数据库的 B+ 树索引承载 Catalog 的有序 KV 键空间。
//
// 表结构刻意保持最小：
//
//	catalog_kv(ks smallint, k bytea, v bytea, PRIMARY KEY (ks, k))
//
// 这样对比的是「PostgreSQL 的 B-tree 索引 + 页缓存 + WAL」与 gos3 LSM，
// 而不是某种手写树实现。文档编码复用仓库里的 encodeDoc/decodeDoc。
//
// 服务端时间口径：
//   - 每条 SQL 内用 clock_timestamp() 包裹实际执行区间，返回 db_ms；
//   - 客户端只把 db_ms（不含 gos3<->PG 的 socket/TCP 往返等待）记入
//     catalog_backend 指标；这样比较的是数据库服务端执行时间。
//   - 读路径的 Seek 采用 keyset 懒预取：首批只取少量行（避免点查/小查询也
//     白付 512 行扫描与解码成本），耗尽后按需扩张，上限 pgBatchSize。

const (
	// pgBatchInitial 是 Seek 首批预取行数：小查询通常只消费前几条。
	pgBatchInitial = 32
	// pgBatchSize 是单次预取上限，避免大范围扫描产生过多网络往返。
	pgBatchSize = 512
)

type pgStore struct {
	pool *pgxpool.Pool
	tx   pgx.Tx // apply 批处理期间的非空事务（只在持有 Engine 写锁时存在）
	dir  string
	cfg  Config
	gen  uint64

	// pendingSeq 是当前事务提交时要一并持久化的 applied_seq。
	pendingSeq uint64
	// batchWrites 是当前事务里执行的 kv 写入语句数，用于把提交成本摊到每次写入。
	batchWrites uint64
}

type pgQuerier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

func (s *pgStore) conn() pgQuerier {
	if s.tx != nil {
		return s.tx
	}
	return s.pool
}

// BeginBatch 开启一个事务，把一次 apply 的多次 kv 写入合并成一次 commit/fsync。
func (s *pgStore) BeginBatch() error {
	if s.tx != nil {
		return nil
	}
	tx, err := s.pool.Begin(context.Background())
	if err != nil {
		return err
	}
	s.tx = tx
	s.batchWrites = 0
	return nil
}

// CommitBatch 提交 apply 批次。
func (s *pgStore) CommitBatch() error {
	if s.tx == nil {
		return nil
	}
	tx := s.tx
	start := time.Now()
	if s.pendingSeq > 0 {
		if _, err := tx.Exec(context.Background(), `INSERT INTO catalog_meta (id, applied_seq) VALUES (1, $1)
			ON CONFLICT (id) DO UPDATE SET applied_seq = EXCLUDED.applied_seq`, int64(s.pendingSeq)); err != nil {
			return err
		}
	}
	s.tx = nil
	if err := tx.Commit(context.Background()); err != nil {
		return err
	}
	// 事务提交（含 catalog_meta 更新与 WAL fsync）才是 PG 写 B+tree 的持久化成本，
	// 之前只统计单条 SQL，提交耗时完全漏记。按 op=commit 单独观测，并记录本次
	// 提交包含的 kv 写入数，便于计算「每次写入分摊的提交/fsync 成本」。
	writes := s.batchWrites
	s.batchWrites = 0
	pgObserveCommit(time.Since(start), writes)
	return nil
}

func (s *pgStore) LoadAppliedSeq() (uint64, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var seq int64
	err := s.pool.QueryRow(ctx, "SELECT applied_seq FROM catalog_meta WHERE id = 1").Scan(&seq)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if seq < 0 {
		return 0, nil
	}
	return uint64(seq), nil
}

func (s *pgStore) SetAppliedSeq(seq uint64) {
	s.pendingSeq = seq
}

func (s *pgStore) HasData() (bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var ok bool
	if err := s.pool.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM catalog_kv LIMIT 1)").Scan(&ok); err != nil {
		return false, err
	}
	return ok, nil
}

func newPGStore(cfg Config) (kvStore, error) {
	dsn := strings.TrimSpace(cfg.PGDSN)
	if dsn == "" {
		return nil, errors.New("catalog: pg engine requires -catalog-pg-dsn (or GOS3_CATALOG_PG_DSN)")
	}
	pc, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("catalog: parse pg dsn: %w", err)
	}
	if pc.MaxConns < 64 {
		pc.MaxConns = 64
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool, err := pgxpool.NewWithConfig(ctx, pc)
	if err != nil {
		return nil, fmt.Errorf("catalog: connect pg: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("catalog: ping pg: %w", err)
	}
	if _, err := pool.Exec(ctx, `CREATE TABLE IF NOT EXISTS catalog_kv (
		ks smallint NOT NULL,
		k  bytea    NOT NULL,
		v  bytea    NOT NULL,
		PRIMARY KEY (ks, k)
	)`); err != nil {
		pool.Close()
		return nil, fmt.Errorf("catalog: init pg schema: %w", err)
	}
	if _, err := pool.Exec(ctx, `CREATE TABLE IF NOT EXISTS catalog_meta (
		id          smallint PRIMARY KEY,
		applied_seq bigint   NOT NULL
	)`); err != nil {
		pool.Close()
		return nil, fmt.Errorf("catalog: init pg meta schema: %w", err)
	}
	return &pgStore{pool: pool, dir: cfg.Dir, cfg: cfg, gen: cfg.Gen}, nil
}

func (s *pgStore) ks(k Keyspace) ksHandle { return &pgKS{store: s, ks: k} }

func pgObserve(op, ks string, dbMs float64, extra time.Duration) {
	if dbMs < 0 {
		return
	}
	d := time.Duration(dbMs*float64(time.Millisecond)) + extra
	metrics.Observe("catalog_backend", map[string]string{"op": op, "ks": ks}, d)
}

// pgObserveCommit 记录一次事务提交（含 COMMIT 的 WAL flush/fsync）耗时，
// 并把本批 kv 写入数作为计数器一并上报，避免用大事务批把 fsync 摊薄后
// 只看到单条 SQL 的执行时间。
func pgObserveCommit(d time.Duration, writes uint64) {
	tags := map[string]string{"op": "commit", "ks": "all"}
	metrics.Observe("catalog_backend", tags, d)
	if writes > 0 {
		metrics.Add("catalog_backend", tags, "writes", writes)
	}
}

type pgKS struct {
	store *pgStore
	ks    Keyspace
}

const pgGetSQL = `
WITH t0 AS MATERIALIZED (SELECT clock_timestamp() AS ts),
     r AS MATERIALIZED (SELECT v FROM catalog_kv, t0 WHERE ks = $1 AND k = $2)
SELECT (SELECT v FROM r LIMIT 1),
       EXISTS(SELECT 1 FROM r),
       CAST(EXTRACT(EPOCH FROM (clock_timestamp() - (SELECT ts FROM t0))) * 1000.0 AS float8)`

func (h *pgKS) Get(key []byte) (*Doc, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var raw []byte
	var ok bool
	var dbMs float64
	err := h.store.conn().QueryRow(ctx, pgGetSQL, int16(h.ks), key).Scan(&raw, &ok, &dbMs)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, false
		}
		pgObserve("get", h.ks.String(), -1, 0)
		return nil, false
	}
	var doc *Doc
	var decodeDur time.Duration
	if ok && len(raw) > 0 {
		ds := time.Now()
		if d, derr := decodeDoc(raw); derr == nil {
			doc = d
		}
		decodeDur = time.Since(ds)
	}
	pgObserve("get", h.ks.String(), dbMs, decodeDur)
	if !ok {
		return nil, false
	}
	return doc, true
}

const pgUpsertSQL = `
WITH t0 AS MATERIALIZED (SELECT clock_timestamp() AS ts),
     old AS MATERIALIZED (SELECT v FROM catalog_kv, t0 WHERE ks = $1 AND k = $2),
     up AS (INSERT INTO catalog_kv (ks, k, v) SELECT $1, $2, $3 FROM t0
            ON CONFLICT (ks, k) DO UPDATE SET v = EXCLUDED.v
            RETURNING 1)
SELECT (SELECT v FROM old LIMIT 1),
       EXISTS(SELECT 1 FROM old),
       (SELECT count(*) FROM up),
       CAST(EXTRACT(EPOCH FROM (clock_timestamp() - (SELECT ts FROM t0))) * 1000.0 AS float8)`

func (h *pgKS) Upsert(key []byte, doc *Doc) (*Doc, bool) {
	if h.store.tx != nil {
		h.store.batchWrites++
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var oldRaw []byte
	var existed bool
	var n int64
	var dbMs float64
	err := h.store.conn().QueryRow(ctx, pgUpsertSQL, int16(h.ks), key, encodeDoc(doc)).Scan(&oldRaw, &existed, &n, &dbMs)
	if err != nil {
		pgObserve("upsert", h.ks.String(), -1, 0)
		return nil, false
	}
	var old *Doc
	var decodeDur time.Duration
	if existed && len(oldRaw) > 0 {
		ds := time.Now()
		if d, derr := decodeDoc(oldRaw); derr == nil {
			old = d
		}
		decodeDur = time.Since(ds)
	}
	pgObserve("upsert", h.ks.String(), dbMs, decodeDur)
	if !existed {
		return nil, false
	}
	return old, true
}

const pgDeleteSQL = `
WITH t0 AS MATERIALIZED (SELECT clock_timestamp() AS ts),
     del AS (DELETE FROM catalog_kv
             WHERE ks = $1 AND k = $2 AND (SELECT true FROM t0)
             RETURNING v)
SELECT (SELECT v FROM del LIMIT 1),
       EXISTS(SELECT 1 FROM del),
       CAST(EXTRACT(EPOCH FROM (clock_timestamp() - (SELECT ts FROM t0))) * 1000.0 AS float8)`

func (h *pgKS) Delete(key []byte) (*Doc, bool) {
	if h.store.tx != nil {
		h.store.batchWrites++
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var oldRaw []byte
	var existed bool
	var dbMs float64
	err := h.store.conn().QueryRow(ctx, pgDeleteSQL, int16(h.ks), key).Scan(&oldRaw, &existed, &dbMs)
	if err != nil {
		pgObserve("delete", h.ks.String(), -1, 0)
		return nil, false
	}
	var old *Doc
	var decodeDur time.Duration
	if existed && len(oldRaw) > 0 {
		ds := time.Now()
		if d, derr := decodeDoc(oldRaw); derr == nil {
			old = d
		}
		decodeDur = time.Since(ds)
	}
	pgObserve("delete", h.ks.String(), dbMs, decodeDur)
	if !existed {
		return nil, false
	}
	return old, true
}

const pgLenSQL = `
WITH t0 AS MATERIALIZED (SELECT clock_timestamp() AS ts),
     c AS (SELECT count(*) AS n FROM catalog_kv, t0 WHERE ks = $1)
SELECT (SELECT n FROM c),
       CAST(EXTRACT(EPOCH FROM (clock_timestamp() - (SELECT ts FROM t0))) * 1000.0 AS float8)`

func (h *pgKS) Len() int {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var n int64
	var dbMs float64
	if err := h.store.conn().QueryRow(ctx, pgLenSQL, int16(h.ks)).Scan(&n, &dbMs); err != nil {
		pgObserve("len", h.ks.String(), -1, 0)
		return 0
	}
	pgObserve("len", h.ks.String(), dbMs, 0)
	return int(n)
}

// 用一次性 InitPlan 强制在扫描前采样 t0，替代 FROM catalog_kv, t0 的
// 逐行交叉连接（原写法会输出 512 次 CTE Scan on t0）。
const pgSeekSQL = `
WITH t0 AS MATERIALIZED (SELECT clock_timestamp() AS ts),
     r AS MATERIALIZED (
       SELECT k, v FROM catalog_kv
       WHERE ks = $1 AND k >= $2 AND (SELECT ts FROM t0) IS NOT NULL
       ORDER BY k LIMIT $3
     )
SELECT k, v,
       CAST(EXTRACT(EPOCH FROM (clock_timestamp() - (SELECT ts FROM t0))) * 1000.0 AS float8)
FROM r ORDER BY k`

const pgNextBatchSQL = `
WITH t0 AS MATERIALIZED (SELECT clock_timestamp() AS ts),
     r AS MATERIALIZED (
       SELECT k, v FROM catalog_kv
       WHERE ks = $1 AND k > $2 AND (SELECT ts FROM t0) IS NOT NULL
       ORDER BY k LIMIT $3
     )
SELECT k, v,
       CAST(EXTRACT(EPOCH FROM (clock_timestamp() - (SELECT ts FROM t0))) * 1000.0 AS float8)
FROM r ORDER BY k`

type pgIter struct {
	store   *pgStore
	ks      Keyspace
	ksName  string
	rows    []pgEntry
	pos     int
	nextKey []byte
	strict  bool
	started bool
	done    bool
	// batch 是下一次预取的行数，首批 pgBatchInitial，后续按需扩张至 pgBatchSize。
	batch int
}

type pgEntry struct {
	key []byte
	doc *Doc
}

func (h *pgKS) Seek(start []byte) iterator {
	it := &pgIter{
		store:   h.store,
		ks:      h.ks,
		ksName:  h.ks.String(),
		nextKey: append([]byte(nil), start...),
		batch:   pgBatchInitial,
	}
	it.fetch("seek")
	return it
}

func (it *pgIter) fetch(op string) {
	if it.done {
		return
	}
	if it.batch <= 0 {
		it.batch = pgBatchInitial
	}
	limit := it.batch
	var decodeDur time.Duration
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	sql := pgSeekSQL
	if it.strict {
		sql = pgNextBatchSQL
	}
	rows, err := it.store.conn().Query(ctx, sql, int16(it.ks), it.nextKey, limit)
	if err != nil {
		it.done = true
		pgObserve(op, it.ksName, -1, 0)
		return
	}
	defer rows.Close()
	out := make([]pgEntry, 0, limit)
	var dbMs float64
	for rows.Next() {
		var k, v []byte
		if err := rows.Scan(&k, &v, &dbMs); err != nil {
			continue
		}
		ds := time.Now()
		doc, derr := decodeDoc(v)
		decodeDur += time.Since(ds)
		if derr != nil {
			continue
		}
		out = append(out, pgEntry{key: append([]byte(nil), k...), doc: doc})
	}
	it.rows = out
	it.pos = 0
	it.started = true
	if len(out) > 0 {
		it.nextKey = append(it.nextKey[:0], out[len(out)-1].key...)
		it.strict = true
		// 只有当前批次取满才说明后面可能还有数据，此时按 3 倍扩张预取窗口
		// （32→96→288→512），比翻倍更少往返，又不会像直接取 512 那样浪费小查询。
		if len(out) >= limit && it.batch < pgBatchSize {
			it.batch *= 3
			if it.batch > pgBatchSize {
				it.batch = pgBatchSize
			}
		}
	} else {
		it.done = true
	}
	pgObserve(op, it.ksName, dbMs, decodeDur)
}

func (it *pgIter) Valid() bool { return !it.done && it.pos < len(it.rows) }
func (it *pgIter) Key() []byte {
	if it.pos < len(it.rows) {
		return it.rows[it.pos].key
	}
	return nil
}
func (it *pgIter) Doc() *Doc {
	if it.pos < len(it.rows) {
		return it.rows[it.pos].doc
	}
	return nil
}
func (it *pgIter) Next() {
	if !it.Valid() {
		return
	}
	it.pos++
	if it.pos >= len(it.rows) {
		it.fetch("next")
	}
}
func (it *pgIter) Release() { it.rows = nil; it.pos = 0; it.done = true }

// Flush 让 PostgreSQL 自己完成持久化（WAL/checkpoint）；返回非空清单以便上层
// MANIFEST 认为后端有持久化文件。
func (s *pgStore) Flush() ([]string, error) {
	// 每条写入都在事务提交时已由 PostgreSQL 持久化；这里无需额外 CHECKPOINT，
	// 返回非空清单以便上层 MANIFEST 认为后端有持久化文件。
	return []string{"catalog-pg"}, nil
}

// Recover 确保表结构存在；数据由 PostgreSQL 自身持久化。
func (s *pgStore) Recover(files []string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := s.pool.Exec(ctx, `CREATE TABLE IF NOT EXISTS catalog_kv (
		ks smallint NOT NULL,
		k  bytea    NOT NULL,
		v  bytea    NOT NULL,
		PRIMARY KEY (ks, k)
	)`)
	return err
}

func (s *pgStore) Reset(gen uint64) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := s.pool.Exec(ctx, "TRUNCATE TABLE catalog_kv"); err != nil {
		return err
	}
	if _, err := s.pool.Exec(ctx, "DELETE FROM catalog_meta"); err != nil {
		return err
	}
	s.pendingSeq = 0
	s.gen = gen
	return nil
}

func (s *pgStore) Close() error {
	if s.pool != nil {
		s.pool.Close()
	}
	return nil
}

func (s *pgStore) Stats() StoreStats {
	st := StoreStats{Levels: 1, Files: 1}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var size int64
	if err := s.pool.QueryRow(ctx, "SELECT COALESCE(pg_total_relation_size('catalog_kv'), 0)").Scan(&size); err == nil {
		st.DiskBytes = size
	}
	return st
}
