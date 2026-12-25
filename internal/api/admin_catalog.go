package api

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/kxj/gos3/internal/catalog"
	"github.com/kxj/gos3/internal/metrics"
)

// catalogReady 确认元数据检索已启用；未启用时返回 503。
func (h *Handler) catalogReady(w http.ResponseWriter) bool {
	if h.Catalog == nil {
		writeJSONStatus(w, http.StatusServiceUnavailable,
			map[string]string{"error": "catalog is not enabled (start server with -catalog)"})
		return false
	}
	return true
}

// adminCatalogSearch 查询对象元数据。GET /gos3/admin/catalog/search
func (h *Handler) adminCatalogSearch(w http.ResponseWriter, r *http.Request) {
	if !h.catalogReady(w) {
		return
	}
	f, err := parseCatalogFilter(r.URL.Query())
	if err != nil {
		writeCatalogError(w, err)
		return
	}
	start := time.Now()
	res, err := h.Catalog.Search(f)
	tags := map[string]string{"op": "catalog_search"}
	metrics.Observe("gos3_http", tags, time.Since(start))
	if err != nil {
		metrics.Add("gos3_http", tags, "errors", 1)
		writeCatalogError(w, err)
		return
	}
	w.Header().Set("X-Gos3-Catalog-Gen", strconv.FormatUint(res.Gen, 10))
	w.Header().Set("X-Gos3-Catalog-Scan", res.Scan)
	writeJSONStatus(w, http.StatusOK, res)
}

// adminCatalogStats 按 contentType / sizeBucket / bucket 聚合。GET /gos3/admin/catalog/stats
func (h *Handler) adminCatalogStats(w http.ResponseWriter, r *http.Request) {
	if !h.catalogReady(w) {
		return
	}
	opts, err := parseCatalogStats(r.URL.Query())
	if err != nil {
		writeCatalogError(w, err)
		return
	}
	start := time.Now()
	res, err := h.Catalog.Stats(opts)
	tags := map[string]string{"op": "catalog_stats"}
	metrics.Observe("gos3_http", tags, time.Since(start))
	if err != nil {
		metrics.Add("gos3_http", tags, "errors", 1)
		writeCatalogError(w, err)
		return
	}
	w.Header().Set("X-Gos3-Catalog-Gen", strconv.FormatUint(res.Gen, 10))
	writeJSONStatus(w, http.StatusOK, res)
}

// adminCatalogSQL 执行受限 SQL 查询。POST /gos3/admin/catalog/sql
func (h *Handler) adminCatalogSQL(w http.ResponseWriter, r *http.Request) {
	if !h.catalogReady(w) {
		return
	}
	var req struct {
		Query string `json:"query"`
	}
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10))
	if err := decoder.Decode(&req); err != nil || strings.TrimSpace(req.Query) == "" {
		writeJSONStatus(w, http.StatusBadRequest, map[string]string{"error": "invalid SQL request"})
		return
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		writeJSONStatus(w, http.StatusBadRequest, map[string]string{"error": "invalid SQL request"})
		return
	}
	query, err := catalog.ParseSQL(req.Query)
	if err != nil {
		writeCatalogError(w, err)
		return
	}
	filters := query.Alternatives
	if len(filters) == 0 {
		filters = []catalog.Filter{query.Filter}
	}
	for i := range filters {
		filters[i].Tag = mergeStringMaps(filters[i].Tag, query.RequiredTags)
		filters[i].Meta = mergeStringMaps(filters[i].Meta, query.RequiredMeta)
		filters[i].Limit = catalog.MaxLimit
	}
	seen := make(map[string]struct{})
	docs := make([]catalog.Doc, 0, max(query.Filter.Limit, 16))
	var gen uint64
	var scan string
	sqlTags := map[string]string{"op": "catalog_sql"}
	sqlStart := time.Now()
	for _, f := range filters {
		res, err := h.Catalog.Search(f)
		if err != nil {
			metrics.Observe("gos3_http", sqlTags, time.Since(sqlStart))
			metrics.Add("gos3_http", sqlTags, "errors", 1)
			writeCatalogError(w, err)
			return
		}
		gen, scan = res.Gen, res.Scan
		for _, d := range res.Docs {
			id := d.Bucket + "\x00" + d.Key + "\x00" + d.VersionID
			if _, ok := seen[id]; ok {
				continue
			}
			seen[id] = struct{}{}
			docs = append(docs, d)
		}
	}
	metrics.Observe("gos3_http", sqlTags, time.Since(sqlStart))
	sort.Slice(docs, func(i, j int) bool {
		if docs[i].Bucket != docs[j].Bucket {
			return docs[i].Bucket < docs[j].Bucket
		}
		if docs[i].Key != docs[j].Key {
			return docs[i].Key < docs[j].Key
		}
		return docs[i].VersionID < docs[j].VersionID
	})
	if len(docs) > query.Filter.Limit+1 {
		docs = docs[:query.Filter.Limit+1]
	}
	truncated := len(docs) > query.Filter.Limit
	if truncated {
		docs = docs[:query.Filter.Limit]
	}
	rows := make([]map[string]any, 0, len(docs))
	for _, d := range docs {
		row := make(map[string]any)
		if query.Count {
			continue
		}
		for _, col := range query.Columns {
			switch {
			case col == "*":
				row = map[string]any{"bucket": d.Bucket, "key": d.Key, "versionId": d.VersionID, "size": d.Size, "etag": d.ETag, "contentType": d.ContentType, "modTime": d.ModTime, "isLatest": d.IsLatest, "deleteMarker": d.DeleteMarker}
			case strings.EqualFold(col, "bucket"):
				row["bucket"] = d.Bucket
			case strings.EqualFold(col, "key"):
				row[col] = d.Key
			case strings.EqualFold(col, "size"):
				row["size"] = d.Size
			case strings.EqualFold(col, "etag"):
				row["etag"] = d.ETag
			case strings.EqualFold(col, "contenttype"):
				row["contentType"] = d.ContentType
			case strings.EqualFold(col, "modtime"):
				row["modTime"] = d.ModTime
			case strings.EqualFold(col, "versionid"):
				row["versionId"] = d.VersionID
			case strings.EqualFold(col, "islatest"):
				row["isLatest"] = d.IsLatest
			case strings.EqualFold(col, "deletemarker"):
				row["deleteMarker"] = d.DeleteMarker
			case strings.HasPrefix(strings.ToLower(col), "meta."):
				row[col] = d.UserMeta[col[5:]]
			case strings.HasPrefix(strings.ToLower(col), "tag."):
				row[col] = d.Tags[col[4:]]
			}
		}
		rows = append(rows, row)
	}
	var result any = map[string]any{"gen": gen, "scan": scan, "columns": query.Columns, "rows": rows, "count": len(docs), "truncated": truncated}
	if query.Count {
		result = map[string]any{"gen": gen, "scan": scan, "count": len(docs), "truncated": truncated}
	}
	w.Header().Set("X-Gos3-Catalog-Gen", strconv.FormatUint(gen, 10))
	w.Header().Set("X-Gos3-Catalog-Scan", scan)
	writeJSONStatus(w, http.StatusOK, result)
}

// adminCatalogStatus 索引运行状态。GET /gos3/admin/catalog/status
func (h *Handler) adminCatalogStatus(w http.ResponseWriter, r *http.Request) {
	if !h.catalogReady(w) {
		return
	}
	if r.URL.Query().Get("light") == "1" {
		writeJSONStatus(w, http.StatusOK, h.Catalog.ApplyStatus())
		return
	}
	writeJSONStatus(w, http.StatusOK, h.Catalog.Status())
}

// adminCatalogReindex 从 sidecar 全量重建索引。POST /gos3/admin/catalog/reindex
func (h *Handler) adminCatalogReindex(w http.ResponseWriter, r *http.Request) {
	if !h.catalogReady(w) {
		return
	}
	if err := h.Catalog.Rebuild(); err != nil {
		writeCatalogError(w, err)
		return
	}
	if h.Logger != nil {
		h.Logger.Info("[gos3: catalog-rebuild]")
	}
	writeJSONStatus(w, http.StatusOK, map[string]string{"status": "ok"})
}

func parseCatalogFilter(q url.Values) (catalog.Filter, error) {
	f := catalog.Filter{
		Bucket:      q.Get("bucket"),
		Prefix:      q.Get("prefix"),
		Key:         q.Get("key"),
		ContentType: q.Get("contentType"),
		Token:       q.Get("token"),
	}

	if s := q.Get("minSize"); s != "" {
		n, err := parseNonNegativeInt(s)
		if err != nil {
			return f, err
		}
		f.MinSize, f.MinSizeSet = n, true
	}
	if s := q.Get("maxSize"); s != "" {
		n, err := parseNonNegativeInt(s)
		if err != nil {
			return f, err
		}
		f.MaxSize, f.MaxSizeSet = n, true
	}
	if s := q.Get("after"); s != "" {
		t, err := parseCatalogTime(s)
		if err != nil {
			return f, err
		}
		f.After = t
	}
	if s := q.Get("before"); s != "" {
		t, err := parseCatalogTime(s)
		if err != nil {
			return f, err
		}
		f.Before = t
	}
	if s := q.Get("limit"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 0 {
			return f, catalog.ErrInvalidFilter
		}
		f.Limit = n
	}
	if s := q.Get("offset"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 0 {
			return f, catalog.ErrInvalidFilter
		}
		f.Offset = n
	}

	var err error
	if f.AllVersions, err = parseCatalogBool(q.Get("versions")); err != nil {
		return f, err
	}
	if f.IncludeDeleteMarkers, err = parseCatalogBool(q.Get("deleteMarkers")); err != nil {
		return f, err
	}

	for k, vals := range q {
		if len(vals) == 0 {
			continue
		}
		switch {
		case strings.HasPrefix(k, "meta."):
			key := normalizeMetaKey(strings.TrimPrefix(k, "meta."))
			if key == "" {
				return f, catalog.ErrInvalidFilter
			}
			if f.Meta == nil {
				f.Meta = make(map[string]string)
			}
			f.Meta[key] = vals[0]
		case strings.HasPrefix(k, "tag."):
			key := strings.TrimSpace(strings.TrimPrefix(k, "tag."))
			if key == "" {
				return f, catalog.ErrInvalidFilter
			}
			if f.Tag == nil {
				f.Tag = make(map[string]string)
			}
			f.Tag[key] = vals[0]
		}
	}
	return f, nil
}

func parseCatalogStats(q url.Values) (catalog.StatsOptions, error) {
	opts := catalog.StatsOptions{
		Bucket:  q.Get("bucket"),
		GroupBy: q.Get("groupBy"),
	}
	var err error
	if opts.AllVersions, err = parseCatalogBool(q.Get("versions")); err != nil {
		return opts, err
	}
	return opts, nil
}

func parseNonNegativeInt(s string) (int64, error) {
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n < 0 {
		return 0, catalog.ErrInvalidFilter
	}
	return n, nil
}

func parseCatalogBool(s string) (bool, error) {
	if s == "" {
		return false, nil
	}
	v, err := strconv.ParseBool(s)
	if err != nil {
		return false, catalog.ErrInvalidFilter
	}
	return v, nil
}

// parseCatalogTime 支持 RFC3339（含纳秒）与 Unix 秒。
func parseCatalogTime(s string) (time.Time, error) {
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return t, nil
	}
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t, nil
	}
	if n, err := strconv.ParseInt(s, 10, 64); err == nil {
		return time.Unix(n, 0).UTC(), nil
	}
	return time.Time{}, catalog.ErrInvalidFilter
}

// normalizeMetaKey 把 x-amz-meta-Owner 归一化为 owner，与 PutObject 侧一致。
func normalizeMetaKey(k string) string {
	k = strings.ToLower(strings.TrimSpace(k))
	return strings.TrimPrefix(k, "x-amz-meta-")
}

func mergeStringMaps(a, b map[string]string) map[string]string {
	if len(b) == 0 {
		return a
	}
	out := make(map[string]string, len(a)+len(b))
	for k, v := range a {
		out[k] = v
	}
	for k, v := range b {
		out[k] = v
	}
	return out
}

func writeCatalogError(w http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	switch {
	case errors.Is(err, catalog.ErrInvalidFilter), errors.Is(err, catalog.ErrInvalidToken):
		status = http.StatusBadRequest
	case errors.Is(err, catalog.ErrRestartQuery):
		status = http.StatusConflict
	}
	writeJSONStatus(w, status, map[string]string{"error": err.Error()})
}
