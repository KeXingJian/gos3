package api

import (
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/kxj/gos3/internal/metrics"
	"github.com/kxj/gos3/internal/sign"
	"github.com/kxj/gos3/internal/store"
)

const maxPresignExpiry = 7 * 24 * 3600

// adminPresign 生成对象下载的预签名 URL（使用当前登录身份的凭据签名）。
// GET /gos3/admin/presign?bucket=&object=[&expires=秒][&versionId=xxx]
// expires 默认 3600，范围 1..maxPresignExpiry（7 天）
// versionId 非空时签发指向该历史版本的 URL（与 S3 的 versionId 语义一致）。
// 响应：200 JSON {"url": "...", "expires": N}
func (h *Handler) adminPresign(w http.ResponseWriter, r *http.Request, sess adminSession) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	q := r.URL.Query()
	bucket := q.Get("bucket")
	object := q.Get("object")
	if bucket == "" || object == "" {
		writeJSONStatus(w, http.StatusBadRequest, map[string]string{"error": "bucket and object are required"})
		return
	}
	// 预签名 URL 的权限等同于当前身份的 s3:GetObject；普通用户只能签自己有权读的对象。
	resource := "arn:aws:s3:::" + bucket + "/" + object
	if !h.IAM.IsAllowed(sess.AccessKey, "s3:GetObject", resource) {
		h.Logger.Warn("[gos3: admin-presign-denied]", "access-key", sess.AccessKey, "resource", resource)
		WriteError(w, r, ErrAccessDenied)
		return
	}
	expires := 3600
	if v := q.Get("expires"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			expires = n
		}
	}
	if expires < 1 {
		expires = 3600
	}
	if expires > maxPresignExpiry {
		expires = maxPresignExpiry
	}
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	// 指定版本时把 versionId 一起写进查询串并参与签名，否则下载到的是最新版本。
	versionID := q.Get("versionId")
	extra := url.Values{}
	if versionID != "" {
		extra.Set("versionId", versionID)
	}
	link := sign.PresignGetURLWithQuery(scheme, r.Host, "/"+bucket+"/"+object, extra, sess.Credentials, h.Region, time.Now(), time.Duration(expires)*time.Second)
	writeJSONStatus(w, http.StatusOK, map[string]any{"url": link, "expires": expires})
}

// adminListBuckets 列出全部 bucket（管理端控制台用）。
func (h *Handler) adminListBuckets(w http.ResponseWriter, r *http.Request) {
	buckets, err := h.Store.ListBuckets(r.Context())
	if err != nil {
		writeAdminError(w, err)
		return
	}
	type bucketView struct {
		Name    string `json:"name"`
		Created string `json:"created"`
	}
	out := make([]bucketView, 0, len(buckets))
	for _, b := range buckets {
		out = append(out, bucketView{Name: b.Name, Created: b.Created.UTC().Format(time.RFC3339)})
	}
	writeJSONStatus(w, http.StatusOK, out)
}

// adminCreateBucket 创建 bucket。PUT /buckets?name=
func (h *Handler) adminCreateBucket(w http.ResponseWriter, r *http.Request) {
	if err := h.Store.MakeBucket(r.Context(), r.URL.Query().Get("name")); err != nil {
		writeAdminError(w, err)
		return
	}
	writeJSONStatus(w, http.StatusOK, map[string]string{"status": "ok"})
}

// adminDeleteBucket 删除 bucket。DELETE /buckets/{bucket}
func (h *Handler) adminDeleteBucket(w http.ResponseWriter, r *http.Request, bucket string) {
	if err := h.Store.DeleteBucket(r.Context(), bucket); err != nil {
		writeAdminError(w, err)
		return
	}
	writeJSONStatus(w, http.StatusOK, map[string]string{"status": "ok"})
}

// adminListObjects 列出 bucket 下的对象；?versions=true 时列出全部版本。
func (h *Handler) adminListObjects(w http.ResponseWriter, r *http.Request, bucket string) {
	q := r.URL.Query()
	maxKeys := 100
	if v := q.Get("limit"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			maxKeys = n
			if maxKeys > 1000 {
				maxKeys = 1000
			}
		}
	}
	opts := store.ListOptions{
		Prefix:    q.Get("prefix"),
		Delimiter: q.Get("delimiter"),
		Marker:    q.Get("marker"),
		MaxKeys:   maxKeys,
		// 版本游标：与 marker 配合，从同一 key 内的下一个版本继续。
		VersionIDMarker: q.Get("versionIdMarker"),
	}
	if s := q.Get("offset"); s != "" {
		if n, err := strconv.Atoi(s); err == nil && n > 0 {
			opts.Offset = n
		}
	}
	// ?versions=true 时列出对象的所有版本（含删除标记），供 UI 展示版本历史。
	if allVersions, err := strconv.ParseBool(q.Get("versions")); err == nil && allVersions {
		h.adminListVersions(w, r, bucket, opts)
		return
	}
	// 优先走内存 LSM 索引（catalog 启用时），否则退回暴力遍历 sidecar。
	var res store.ListObjectsResult
	if h.Catalog != nil {
		res = h.Catalog.List(bucket, opts)
	} else {
		var err error
		res, err = h.Store.ListObjects(r.Context(), bucket, opts)
		if err != nil {
			writeAdminError(w, err)
			return
		}
	}
	type objectView struct {
		Key       string            `json:"key"`
		Size      int64             `json:"size"`
		ETag      string            `json:"etag"`
		Tags      map[string]string `json:"tags,omitempty"`
		Modified  string            `json:"modified"`
		VersionID string            `json:"versionId"`
	}
	out := struct {
		Objects     []objectView `json:"objects"`
		Prefixes    []string     `json:"prefixes"`
		IsTruncated bool         `json:"isTruncated"`
		NextMarker  string       `json:"nextMarker,omitempty"`
	}{Objects: make([]objectView, 0, len(res.Objects)), Prefixes: res.CommonPrefixes, IsTruncated: res.IsTruncated, NextMarker: res.NextMarker}
	for _, o := range res.Objects {
		out.Objects = append(out.Objects, objectView{
			Key: o.Name, Size: o.Size, ETag: o.ETag, Tags: o.Tags,
			Modified: o.ModTime.UTC().Format(time.RFC3339), VersionID: o.VersionID,
		})
	}
	writeJSONStatus(w, http.StatusOK, out)
}

// adminGetObject 下载对象；带 ?tagging 时读取对象标签。
func (h *Handler) adminGetObject(w http.ResponseWriter, r *http.Request, bucket, object string) {
	// "/objects/" 与 "/objects" 等价，都表示列举 bucket 内对象。
	if object == "" {
		h.adminListObjects(w, r, bucket)
		return
	}
	if r.URL.Query().Has("tagging") {
		h.adminObjectTagging(w, r, bucket, object)
		return
	}
	versionID := r.URL.Query().Get("versionId")
	rc, info, err := h.Store.GetObject(r.Context(), bucket, object, versionID)
	if err != nil {
		h.writeStoreError(w, r, err)
		return
	}
	defer rc.Close()
	w.Header().Set("Content-Type", info.ContentType)
	w.Header().Set("ETag", quoteETag(info.ETag))
	w.Header().Set("Content-Length", strconv.FormatInt(info.Size, 10))
	if info.VersionID != "" {
		w.Header().Set("x-amz-version-id", info.VersionID)
	}
	_, _ = io.Copy(w, rc)
}

// adminPutObject 上传对象；带 ?tagging 时覆盖对象标签。
// 可选 ?modTime=RFC3339：指定对象修改时间（压测生成可控的更新时间，普通写入不传）。
func (h *Handler) adminPutObject(w http.ResponseWriter, r *http.Request, bucket, object string) {
	if object == "" {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if r.URL.Query().Has("tagging") {
		h.adminObjectTagging(w, r, bucket, object)
		return
	}
	ctx := r.Context()
	if v := r.URL.Query().Get("modTime"); v != "" {
		t, err := time.Parse(time.RFC3339Nano, v)
		if err != nil {
			writeJSONStatus(w, http.StatusBadRequest, map[string]string{"error": "invalid modTime (expect RFC3339)"})
			return
		}
		ctx = store.WithModTime(ctx, t)
	}
	start := time.Now()
	info, err := h.Store.PutObject(ctx, bucket, object, r.Body, r.ContentLength, objectContentType(r), userMetadata(r))
	tags := map[string]string{"op": "put_object"}
	metrics.Observe("gos3_http", tags, time.Since(start))
	if err != nil {
		metrics.Add("gos3_http", tags, "errors", 1)
		h.writeStoreError(w, r, err)
		return
	}
	metrics.Add("gos3_http", tags, "bytes", uint64(info.Size))
	writeJSONStatus(w, http.StatusOK, map[string]string{"etag": info.ETag, "versionId": info.VersionID})
}

// adminDeleteObject 删除对象；带 ?tagging 时清空对象标签。
func (h *Handler) adminDeleteObject(w http.ResponseWriter, r *http.Request, bucket, object string) {
	if object == "" {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if r.URL.Query().Has("tagging") {
		h.adminObjectTagging(w, r, bucket, object)
		return
	}
	versionID := r.URL.Query().Get("versionId")
	res, err := h.Store.DeleteObject(r.Context(), bucket, object, versionID)
	if err != nil {
		h.writeStoreError(w, r, err)
		return
	}
	writeJSONStatus(w, http.StatusOK, map[string]string{"status": "ok", "versionId": res.VersionID})
}

// adminObjectTagging 管理端的对象标签子资源（控制台「编辑标签」用）。
//
//	GET    /gos3/admin/buckets/{bucket}/objects/{object}?tagging[&versionId=]
//	PUT    同上，请求体 {"tags":{"key":"value",...}}
//	DELETE 同上
//
// 权限分别对应 s3:GetObjectTagging / s3:PutObjectTagging / s3:DeleteObjectTagging。
// versionId 为空表示作用于最新版本（与 S3 一致）。
func (h *Handler) adminObjectTagging(w http.ResponseWriter, r *http.Request, bucket, object string) {
	q := r.URL.Query()
	versionID := q.Get("versionId")
	resource := "arn:aws:s3:::" + bucket + "/" + object

	switch r.Method {
	case http.MethodGet:
		if !h.IAM.IsAllowed(h.adminAccessKey(r), "s3:GetObjectTagging", resource) {
			h.adminTaggingDenied(w, r, "s3:GetObjectTagging", resource)
			return
		}
		tags, err := h.Store.GetObjectTagging(r.Context(), bucket, object, versionID)
		if err != nil {
			h.writeStoreError(w, r, err)
			return
		}
		if tags == nil {
			tags = map[string]string{}
		}
		writeJSONStatus(w, http.StatusOK, map[string]any{"tags": tags, "versionId": versionID})
	case http.MethodPut:
		if !h.IAM.IsAllowed(h.adminAccessKey(r), "s3:PutObjectTagging", resource) {
			h.adminTaggingDenied(w, r, "s3:PutObjectTagging", resource)
			return
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, 64<<10))
		if err != nil {
			writeJSONStatus(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		var in struct {
			Tags map[string]string `json:"tags"`
		}
		if err := json.Unmarshal(body, &in); err != nil {
			writeJSONStatus(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body"})
			return
		}
		if err := h.Store.PutObjectTagging(r.Context(), bucket, object, versionID, in.Tags); err != nil {
			h.writeStoreError(w, r, err)
			return
		}
		h.Logger.Info("[gos3: admin-tagging-put]",
			"access-key", h.adminAccessKey(r), "bucket", bucket, "object", object,
			"version-id", versionID, "tags", len(in.Tags))
		writeJSONStatus(w, http.StatusOK, map[string]any{"status": "ok", "tags": in.Tags, "versionId": versionID})
	case http.MethodDelete:
		if !h.IAM.IsAllowed(h.adminAccessKey(r), "s3:DeleteObjectTagging", resource) {
			h.adminTaggingDenied(w, r, "s3:DeleteObjectTagging", resource)
			return
		}
		if err := h.Store.DeleteObjectTagging(r.Context(), bucket, object, versionID); err != nil {
			h.writeStoreError(w, r, err)
			return
		}
		h.Logger.Info("[gos3: admin-tagging-delete]",
			"access-key", h.adminAccessKey(r), "bucket", bucket, "object", object, "version-id", versionID)
		writeJSONStatus(w, http.StatusOK, map[string]any{"status": "ok", "versionId": versionID})
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

// adminAccessKey 取当前管理端会话的 access key（用于鉴权与审计日志）。
func (h *Handler) adminAccessKey(r *http.Request) string {
	sess, ok := h.adminSession(r)
	if !ok {
		return ""
	}
	return sess.AccessKey
}

// adminTaggingDenied 记录标签操作被拒的日志并返回 403。
func (h *Handler) adminTaggingDenied(w http.ResponseWriter, r *http.Request, action, resource string) {
	h.Logger.Warn("[gos3: admin-tagging-denied]",
		"access-key", h.adminAccessKey(r), "action", action, "resource", resource)
	WriteError(w, r, ErrAccessDenied)
}

// adminObjectVersions 列出单个对象的所有历史版本（含删除标记）。
// GET /gos3/admin/versions?bucket=&object=
// 权限：s3:ListBucketVersions（与 S3 的 ListObjectVersions 一致）
// 响应：200 JSON {"bucket":"...","object":"...","versions":[{versionId,size,etag,modified,isLatest,deleteMarker}]}
func (h *Handler) adminObjectVersions(w http.ResponseWriter, r *http.Request, sess adminSession) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	q := r.URL.Query()
	bucket := q.Get("bucket")
	object := q.Get("object")
	if bucket == "" || object == "" {
		writeJSONStatus(w, http.StatusBadRequest, map[string]string{"error": "bucket and object are required"})
		return
	}
	// 查看历史版本需要 s3:ListBucketVersions，避免只有 s3:ListBucket 的用户翻出旧版本。
	if !h.IAM.IsAllowed(sess.AccessKey, "s3:ListBucketVersions", "arn:aws:s3:::"+bucket) {
		h.Logger.Warn("[gos3: admin-versions-denied]", "access-key", sess.AccessKey, "bucket", bucket, "object", object)
		WriteError(w, r, ErrAccessDenied)
		return
	}
	res, err := h.Store.ListVersionsOfObject(r.Context(), bucket, object)
	if err != nil {
		h.writeStoreError(w, r, err)
		return
	}
	type versionView struct {
		VersionID    string            `json:"versionId"`
		Size         int64             `json:"size"`
		ETag         string            `json:"etag"`
		Tags         map[string]string `json:"tags,omitempty"`
		Modified     string            `json:"modified"`
		ContentType  string            `json:"contentType"`
		IsLatest     bool              `json:"isLatest"`
		DeleteMarker bool              `json:"deleteMarker"`
	}
	out := struct {
		Bucket   string        `json:"bucket"`
		Object   string        `json:"object"`
		Versions []versionView `json:"versions"`
	}{Bucket: bucket, Object: object, Versions: make([]versionView, 0, len(res.Versions))}
	for _, v := range res.Versions {
		out.Versions = append(out.Versions, versionView{
			VersionID:    v.VersionID,
			Size:         v.Size,
			ETag:         v.ETag,
			Tags:         v.Tags,
			Modified:     v.ModTime.UTC().Format(time.RFC3339),
			ContentType:  v.ContentType,
			IsLatest:     v.IsLatest,
			DeleteMarker: v.DeleteMarker,
		})
	}
	writeJSONStatus(w, http.StatusOK, out)
}

// adminListVersions 列出 bucket 下对象的所有版本（含删除标记）。
// GET /gos3/admin/buckets/{bucket}/objects?versions=true
// 响应：200 JSON {"objects":[{key,size,etag,modified,versionId,isLatest,deleteMarker}], ...}
// 翻页需同时带上 nextMarker（key 游标）与 nextVersionIdMarker（key 内版本游标），
// 只给 key 游标会让同一个 key 的其余版本被整段跳过。
func (h *Handler) adminListVersions(w http.ResponseWriter, r *http.Request, bucket string, opts store.ListOptions) {
	res, err := h.Store.ListObjectVersions(r.Context(), bucket, opts)
	if err != nil {
		writeAdminError(w, err)
		return
	}
	type versionView struct {
		Key          string            `json:"key"`
		Size         int64             `json:"size"`
		ETag         string            `json:"etag"`
		Tags         map[string]string `json:"tags,omitempty"`
		Modified     string            `json:"modified"`
		VersionID    string            `json:"versionId"`
		IsLatest     bool              `json:"isLatest"`
		DeleteMarker bool              `json:"deleteMarker"`
	}
	out := struct {
		Objects             []versionView `json:"objects"`
		Prefixes            []string      `json:"prefixes"`
		IsTruncated         bool          `json:"isTruncated"`
		NextMarker          string        `json:"nextMarker,omitempty"`
		NextVersionIDMarker string        `json:"nextVersionIdMarker,omitempty"`
	}{Objects: make([]versionView, 0, len(res.Versions)), Prefixes: res.CommonPrefixes, IsTruncated: res.IsTruncated, NextMarker: res.NextKeyMarker, NextVersionIDMarker: res.NextVersionIDMarker}
	for _, v := range res.Versions {
		out.Objects = append(out.Objects, versionView{
			Key: v.Name, Size: v.Size, ETag: v.ETag, Tags: v.Tags,
			Modified:     v.ModTime.UTC().Format(time.RFC3339),
			VersionID:    v.VersionID,
			IsLatest:     v.IsLatest,
			DeleteMarker: v.DeleteMarker,
		})
	}
	writeJSONStatus(w, http.StatusOK, out)
}
