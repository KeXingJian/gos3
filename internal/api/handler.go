package api

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/kxj/gos3/internal/catalog"
	"github.com/kxj/gos3/internal/health"
	"github.com/kxj/gos3/internal/iam"
	"github.com/kxj/gos3/internal/lifecycle"
	"github.com/kxj/gos3/internal/metrics"
	"github.com/kxj/gos3/internal/store"
)

// HealthReporter 提供集群健康视图（实现见 internal/health.Cluster）。
// 为 nil 时所有健康检查都按「健康」处理（例如单盘 FS 模式）。
type HealthReporter interface {
	Snapshot() health.Snapshot
	// Readable 表示在线盘数达到读法定人数。
	Readable() bool
	// Ready 表示在线盘数达到写法定人数。
	Ready() bool
}

// IAMReplicator 把本地 IAM 变更复制到集群其他节点（实现见 internal/iamsync）。
// 为 nil 时表示单机模式，不需要复制。
type IAMReplicator interface {
	Replicate(ctx context.Context)
}

// CatalogService 是元数据检索服务（实现见 internal/catalog.Indexed）。
// 为 nil 时表示未启用 -catalog，相关管理接口返回 503。
type CatalogService interface {
	Search(catalog.Filter) (catalog.SearchResult, error)
	Stats(catalog.StatsOptions) (catalog.StatsResult, error)
	Status() catalog.Status
	ApplyStatus() catalog.ApplyStatus
	Rebuild() error
	// List 从内存索引列出对象（管理端 bucket 浏览用），语义对齐 store.ListObjects。
	List(bucket string, opts store.ListOptions) store.ListObjectsResult
}

type Handler struct {
	Store         store.Store
	Catalog       CatalogService
	IAM           *iam.Store
	IAMReplicator IAMReplicator
	ClusterHealth HealthReporter
	Region        string
	OwnerID       string
	RootUser      string
	RootPass      string
	Logger        *slog.Logger
}

// Health 是存活检查（公开，无需鉴权）：GET /healthz、/minio/health/live。
// 响应：200 纯文本 "ok\n"（不依赖磁盘/peer，进程活着就返回 ok）。
func (h *Handler) Health(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain")
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, "ok\n")
}

// HealthReady 是就绪检查：GET /minio/health/ready。
// 在线盘数达到写法定人数才算就绪，否则 503（负载均衡/容器编排据此摘流量）。
func (h *Handler) HealthReady(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain")
	if h.ClusterHealth == nil || h.ClusterHealth.Ready() {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok\n")
		return
	}
	snap := h.ClusterHealth.Snapshot()
	w.WriteHeader(http.StatusServiceUnavailable)
	_, _ = io.WriteString(w, fmt.Sprintf("not ready: online drives %d < write quorum %d\n", snap.Online, snap.WriteQuorum))
}

// HealthCluster 返回集群健康详情：GET /minio/health/cluster。
// 在线盘数达到读法定人数返回 200，否则 503；响应头带法定人数与在线盘数，响应体是 JSON 快照。
func (h *Handler) HealthCluster(w http.ResponseWriter, r *http.Request) {
	if h.ClusterHealth == nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"onlineDrives":0,"readQuorum":0,"writeQuorum":0}`+"\n")
		return
	}
	snap := h.ClusterHealth.Snapshot()
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Gos3-Online-Drives", strconv.Itoa(snap.Online))
	w.Header().Set("X-Gos3-Total-Drives", strconv.Itoa(snap.Total))
	w.Header().Set("X-Gos3-Read-Quorum", strconv.Itoa(snap.ReadQuorum))
	w.Header().Set("X-Gos3-Write-Quorum", strconv.Itoa(snap.WriteQuorum))
	w.Header().Set("X-Gos3-Pending-Heals", strconv.Itoa(snap.PendingHeal))
	status := http.StatusOK
	if !h.ClusterHealth.Readable() {
		status = http.StatusServiceUnavailable
	}
	w.WriteHeader(status)
	data, err := json.Marshal(snap)
	if err != nil {
		return
	}
	_, _ = w.Write(append(data, '\n'))
}

// owner 返回 S3 响应中统一的 owner 信息（固定显示名 gos3）。
func (h *Handler) owner() Owner {
	return Owner{ID: h.OwnerID, DisplayName: "gos3"}
}

// ListBuckets 列出当前账号下的所有 bucket。
// GET /
// 权限：s3:ListAllMyBuckets
// 响应：200 XML ListAllMyBucketsResult
func (h *Handler) ListBuckets(w http.ResponseWriter, r *http.Request) {
	buckets, err := h.Store.ListBuckets(r.Context())
	if err != nil {
		h.writeStoreError(w, r, err)
		return
	}
	out := listAllMyBucketsResult{Xmlns: s3Namespace, Owner: h.owner(), Buckets: make([]bucketEntry, 0, len(buckets))}
	for _, b := range buckets {
		out.Buckets = append(out.Buckets, bucketEntry{
			Name:         b.Name,
			CreationDate: b.Created.UTC().Format(time.RFC3339),
		})
	}
	writeXML(w, http.StatusOK, out)
}

// CreateBucket 创建 bucket。
// PUT /{bucket}
// 权限：s3:CreateBucket
// 响应：200，Location 头为 /{bucket}
func (h *Handler) CreateBucket(w http.ResponseWriter, r *http.Request, bucket string) {
	_, _ = io.Copy(io.Discard, r.Body)
	if err := h.Store.MakeBucket(r.Context(), bucket); err != nil {
		h.writeStoreError(w, r, err)
		return
	}
	w.Header().Set("Location", "/"+bucket)
	w.WriteHeader(http.StatusOK)
}

// HeadBucket 判断 bucket 是否存在。
// HEAD /{bucket}
// 权限：s3:ListBucket
// 响应：200（存在，带 x-amz-bucket-region）；不存在返回 404 NoSuchBucket
func (h *Handler) HeadBucket(w http.ResponseWriter, r *http.Request, bucket string) {
	created, ok, err := h.Store.BucketExists(r.Context(), bucket)
	if err != nil {
		h.writeStoreError(w, r, err)
		return
	}
	if !ok {
		WriteError(w, r, ErrNoSuchBucket)
		return
	}
	w.Header().Set("x-amz-bucket-region", h.Region)
	w.Header().Set("Last-Modified", created.UTC().Format(http.TimeFormat))
	w.WriteHeader(http.StatusOK)
}

// DeleteBucket 删除空 bucket。
// DELETE /{bucket}
// 权限：s3:DeleteBucket
// 响应：204；bucket 非空返回 409 BucketNotEmpty
func (h *Handler) DeleteBucket(w http.ResponseWriter, r *http.Request, bucket string) {
	if err := h.Store.DeleteBucket(r.Context(), bucket); err != nil {
		h.writeStoreError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// GetBucketLocation 返回 bucket 所在区域。
// GET /{bucket}?location
// 权限：s3:GetBucketLocation
// 响应：200 XML LocationConstraint
func (h *Handler) GetBucketLocation(w http.ResponseWriter, r *http.Request, bucket string) {
	writeXML(w, http.StatusOK, locationConstraint{Xmlns: s3Namespace, Value: h.Region})
}

// GetBucketVersioning 返回 bucket 的版本控制状态。
// GET /{bucket}?versioning
// 权限：s3:GetBucketVersioning
// 响应：200 XML VersioningConfiguration
func (h *Handler) GetBucketVersioning(w http.ResponseWriter, r *http.Request, bucket string) {
	status, err := h.Store.GetBucketVersioning(r.Context(), bucket)
	if err != nil {
		h.writeStoreError(w, r, err)
		return
	}
	writeXML(w, http.StatusOK, versioningConfiguration{Xmlns: s3Namespace, Status: status})
}

// ListObjects 列出 bucket 内对象。
// GET /{bucket}
//
//	支持 prefix/delimiter/max-keys/continuation-token/marker/start-after 分页参数。
//
// 响应：200 XML ListBucketResult
//
// 注意：bucket 级子资源（?location / ?versioning / ?lifecycle / ?versions / ?uploads）
// 由路由层分发到各自独立的接口，不在本方法内判断查询参数。
func (h *Handler) ListObjects(w http.ResponseWriter, r *http.Request, bucket string) {
	q := r.URL.Query()
	opts := store.ListOptions{
		Prefix:    q.Get("prefix"),
		Delimiter: q.Get("delimiter"),
		MaxKeys:   1000,
	}
	if v := q.Get("max-keys"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			opts.MaxKeys = n
		}
	}
	if opts.MaxKeys <= 0 || opts.MaxKeys > 1000 {
		opts.MaxKeys = 1000
	}
	contToken := q.Get("continuation-token")
	marker := q.Get("marker")
	if contToken != "" {
		if m := decodeToken(contToken); m != "" {
			marker = m
		}
	}
	if marker == "" {
		marker = q.Get("start-after")
	}
	opts.Marker = marker

	res, err := h.Store.ListObjects(r.Context(), bucket, opts)
	if err != nil {
		h.writeStoreError(w, r, err)
		return
	}

	out := listBucketResult{
		Xmlns:             s3Namespace,
		Name:              bucket,
		Prefix:            opts.Prefix,
		Delimiter:         opts.Delimiter,
		MaxKeys:           opts.MaxKeys,
		IsTruncated:       res.IsTruncated,
		Marker:            q.Get("marker"),
		ContinuationToken: contToken,
		StartAfter:        q.Get("start-after"),
		Contents:          make([]objectEntry, 0, len(res.Objects)),
		CommonPrefixes:    make([]commonPrefix, 0, len(res.CommonPrefixes)),
	}
	for _, o := range res.Objects {
		out.Contents = append(out.Contents, objectEntry{
			Key:          o.Name,
			LastModified: o.ModTime.UTC().Format(time.RFC3339),
			ETag:         quoteETag(o.ETag),
			Size:         o.Size,
			StorageClass: "STANDARD",
		})
	}
	for _, p := range res.CommonPrefixes {
		out.CommonPrefixes = append(out.CommonPrefixes, commonPrefix{Prefix: p})
	}
	out.KeyCount = len(out.Contents) + len(out.CommonPrefixes)
	if res.IsTruncated && res.NextMarker != "" {
		out.NextMarker = res.NextMarker
		out.NextContinuationToken = encodeToken(res.NextMarker)
	}
	writeXML(w, http.StatusOK, out)
}

// PutObject 上传（或覆盖）对象。
// PUT /{bucket}/{object}
// 请求体：对象内容；Content-Type 作为对象类型；X-Amz-Meta-* 作为用户元数据
// 权限：s3:PutObject
// 响应：200，ETag 头；开启版本控制时带 x-amz-version-id
func (h *Handler) PutObject(w http.ResponseWriter, r *http.Request, bucket, object string) {
	start := time.Now()
	info, err := h.Store.PutObject(r.Context(), bucket, object, r.Body, r.ContentLength, objectContentType(r), userMetadata(r))
	tags := map[string]string{"op": "put_object"}
	metrics.Observe("gos3_http", tags, time.Since(start))
	if err != nil {
		metrics.Add("gos3_http", tags, "errors", 1)
		h.writeStoreError(w, r, err)
		return
	}
	metrics.Add("gos3_http", tags, "bytes", uint64(info.Size))
	w.Header().Set("ETag", quoteETag(info.ETag))
	if info.VersionID != "" {
		w.Header().Set("x-amz-version-id", info.VersionID)
	}
	w.WriteHeader(http.StatusOK)
}

// GetObject 下载对象。
// GET /{bucket}/{object}[?versionId=xxx]
// 权限：s3:GetObject
// 响应：200 对象内容，支持 Range（http.ServeContent）；返回 Content-Type、ETag 等头
func (h *Handler) GetObjectTagging(w http.ResponseWriter, r *http.Request, bucket, object string) {
	tags, err := h.Store.GetObjectTagging(r.Context(), bucket, object, r.URL.Query().Get("versionId"))
	if err != nil {
		h.writeStoreError(w, r, err)
		return
	}
	out := tagging{Xmlns: s3Namespace, TagSet: make([]objectTag, 0, len(tags))}
	for k, v := range tags {
		out.TagSet = append(out.TagSet, objectTag{Key: k, Value: v})
	}
	writeXML(w, http.StatusOK, out)
}
func (h *Handler) PutObjectTagging(w http.ResponseWriter, r *http.Request, bucket, object string) {
	var in tagging
	decoder := xml.NewDecoder(io.LimitReader(r.Body, 64<<10))
	if err := decoder.Decode(&in); err != nil {
		WriteError(w, r, ErrInvalidArgument)
		return
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		WriteError(w, r, ErrInvalidArgument)
		return
	}
	if len(in.TagSet) > 10 {
		WriteError(w, r, ErrInvalidArgument)
		return
	}
	tags := make(map[string]string, len(in.TagSet))
	for _, t := range in.TagSet {
		if t.Key == "" || len(t.Key) > 128 || len(t.Value) > 256 {
			WriteError(w, r, ErrInvalidArgument)
			return
		}
		if _, ok := tags[t.Key]; ok {
			WriteError(w, r, ErrInvalidArgument)
			return
		}
		tags[t.Key] = t.Value
	}
	if err := h.Store.PutObjectTagging(r.Context(), bucket, object, r.URL.Query().Get("versionId"), tags); err != nil {
		h.writeStoreError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusOK)
}
func (h *Handler) DeleteObjectTagging(w http.ResponseWriter, r *http.Request, bucket, object string) {
	if err := h.Store.DeleteObjectTagging(r.Context(), bucket, object, r.URL.Query().Get("versionId")); err != nil {
		h.writeStoreError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *Handler) GetObject(w http.ResponseWriter, r *http.Request, bucket, object string) {
	versionID := r.URL.Query().Get("versionId")
	rc, info, err := h.Store.GetObject(r.Context(), bucket, object, versionID)
	if err != nil {
		h.writeObjectError(w, r, err)
		return
	}
	defer rc.Close()
	h.setObjectHeaders(w, info)
	if info.VersionID != "" {
		w.Header().Set("x-amz-version-id", info.VersionID)
	}
	http.ServeContent(w, r, "", info.ModTime, rc)
}

// HeadObject 获取对象元信息（不返回内容）。
// HEAD /{bucket}/{object}[?versionId=xxx]
// 权限：s3:GetObject
// 响应：200，带 Content-Type、ETag、Content-Length、Last-Modified 等头
func (h *Handler) HeadObject(w http.ResponseWriter, r *http.Request, bucket, object string) {
	versionID := r.URL.Query().Get("versionId")
	info, err := h.Store.StatObject(r.Context(), bucket, object, versionID)
	if err != nil {
		h.writeObjectError(w, r, err)
		return
	}
	h.setObjectHeaders(w, info)
	if info.VersionID != "" {
		w.Header().Set("x-amz-version-id", info.VersionID)
	}
	w.Header().Set("Content-Length", strconv.FormatInt(info.Size, 10))
	w.Header().Set("Last-Modified", info.ModTime.UTC().Format(http.TimeFormat))
	w.WriteHeader(http.StatusOK)
}

// DeleteObject 删除对象或某个版本。
// DELETE /{bucket}/{object}[?versionId=xxx]
// 权限：s3:DeleteObject
// 响应：204；若产生删除标记则带 x-amz-delete-marker 头
func (h *Handler) DeleteObject(w http.ResponseWriter, r *http.Request, bucket, object string) {
	versionID := r.URL.Query().Get("versionId")
	res, err := h.Store.DeleteObject(r.Context(), bucket, object, versionID)
	if err != nil {
		h.writeStoreError(w, r, err)
		return
	}
	if res.VersionID != "" {
		w.Header().Set("x-amz-version-id", res.VersionID)
	}
	if res.DeleteMarker {
		w.Header().Set("x-amz-delete-marker", "true")
	}
	w.WriteHeader(http.StatusNoContent)
}

// DeleteObjects 批量删除对象（S3 批量删除）。
// POST /{bucket}?delete
// 请求体：XML Delete（可含 Quiet、Object/Key/VersionID 列表）
// 权限：s3:DeleteObject
// 响应：200 XML DeleteResult（逐项 Deleted/Error）
func (h *Handler) DeleteObjects(w http.ResponseWriter, r *http.Request, bucket string) {
	var req deleteRequest
	if err := xml.NewDecoder(r.Body).Decode(&req); err != nil {
		WriteError(w, r, ErrInvalidArgument)
		return
	}
	specs := make([]store.ObjectToDelete, 0, len(req.Objects))
	for _, o := range req.Objects {
		specs = append(specs, store.ObjectToDelete{Object: o.Key, VersionID: o.VersionID})
	}
	errs := h.Store.DeleteObjects(r.Context(), bucket, specs)
	out := deleteResult{
		Xmlns:   s3Namespace,
		Errors:  make([]deleteError, 0, len(specs)),
		Deleted: make([]deletedObject, 0, len(specs)),
	}
	for i, spec := range specs {
		if errs != nil && i < len(errs) && errs[i] != nil {
			out.Errors = append(out.Errors, deleteError{Key: spec.Object, Code: "InternalError", Message: errs[i].Error()})
			continue
		}
		if !req.Quiet {
			out.Deleted = append(out.Deleted, deletedObject{Key: spec.Object})
		}
	}
	writeXML(w, http.StatusOK, out)
}

// CreateMultipartUpload 初始化分片上传，返回 uploadId。
// POST /{bucket}/{object}?uploads
// 权限：s3:PutObject
// 响应：200 XML InitiateMultipartUploadResult（含 UploadId）
func (h *Handler) CreateMultipartUpload(w http.ResponseWriter, r *http.Request, bucket, object string) {
	uploadID, err := h.Store.NewMultipartUpload(r.Context(), bucket, object, objectContentType(r), userMetadata(r))
	if err != nil {
		h.writeStoreError(w, r, err)
		return
	}
	writeXML(w, http.StatusOK, initiateMultipartUploadResult{
		Xmlns:    s3Namespace,
		Bucket:   bucket,
		Key:      object,
		UploadID: uploadID,
	})
}

// UploadPart 上传一个分片。
// PUT /{bucket}/{object}?uploadId=xxx&partNumber=N
// 请求体：分片内容
// 权限：s3:PutObject
// 响应：200，ETag 头为该分片校验值
func (h *Handler) UploadPart(w http.ResponseWriter, r *http.Request, bucket, object string) {
	uploadID := r.URL.Query().Get("uploadId")
	partNumber, err := strconv.Atoi(r.URL.Query().Get("partNumber"))
	if err != nil {
		WriteError(w, r, ErrInvalidArgument)
		return
	}
	part, err := h.Store.PutObjectPart(r.Context(), bucket, object, uploadID, partNumber, r.Body)
	if err != nil {
		h.writeStoreError(w, r, err)
		return
	}
	w.Header().Set("ETag", quoteETag(part.ETag))
	w.WriteHeader(http.StatusOK)
}

// ListParts 列出某次分片上传已上传的分片。
// GET /{bucket}/{object}?uploadId=xxx
// 权限：s3:ListMultipartUploadParts
// 响应：200 XML ListPartsResult
func (h *Handler) ListParts(w http.ResponseWriter, r *http.Request, bucket, object string) {
	uploadID := r.URL.Query().Get("uploadId")
	parts, err := h.Store.ListObjectParts(r.Context(), bucket, object, uploadID)
	if err != nil {
		h.writeStoreError(w, r, err)
		return
	}
	out := listPartsResult{
		Xmlns:        s3Namespace,
		Bucket:       bucket,
		Key:          object,
		UploadID:     uploadID,
		Initiator:    h.owner(),
		Owner:        h.owner(),
		StorageClass: "STANDARD",
		MaxParts:     1000,
		Parts:        make([]partXML, 0, len(parts)),
	}
	for _, p := range parts {
		out.Parts = append(out.Parts, partXML{
			PartNumber:   p.PartNumber,
			LastModified: p.LastModified.UTC().Format(time.RFC3339),
			ETag:         quoteETag(p.ETag),
			Size:         p.Size,
		})
	}
	writeXML(w, http.StatusOK, out)
}

// CompleteMultipartUpload 合并所有分片为最终对象。
// POST /{bucket}/{object}?uploadId=xxx
// 请求体：XML CompleteMultipartUpload（分片号与 ETag 列表）
// 权限：s3:PutObject
// 响应：200 XML CompleteMultipartUploadResult；开启版本控制时带 x-amz-version-id
func (h *Handler) CompleteMultipartUpload(w http.ResponseWriter, r *http.Request, bucket, object string) {
	uploadID := r.URL.Query().Get("uploadId")
	var req completeMultipartUploadRequest
	if err := xml.NewDecoder(r.Body).Decode(&req); err != nil {
		WriteError(w, r, ErrInvalidArgument)
		return
	}
	if len(req.Parts) == 0 {
		WriteError(w, r, ErrInvalidPart)
		return
	}
	parts := make([]store.CompletePart, 0, len(req.Parts))
	for _, p := range req.Parts {
		parts = append(parts, store.CompletePart{PartNumber: p.PartNumber, ETag: p.ETag})
	}
	info, err := h.Store.CompleteMultipartUpload(r.Context(), bucket, object, uploadID, parts)
	if err != nil {
		h.writeStoreError(w, r, err)
		return
	}
	if info.VersionID != "" {
		w.Header().Set("x-amz-version-id", info.VersionID)
	}
	writeXML(w, http.StatusOK, completeMultipartUploadResult{
		Xmlns:    s3Namespace,
		Location: "/" + bucket + "/" + object,
		Bucket:   bucket,
		Key:      object,
		ETag:     quoteETag(info.ETag),
	})
}

// AbortMultipartUpload 取消分片上传并清理已上传的分片。
// DELETE /{bucket}/{object}?uploadId=xxx
// 权限：s3:AbortMultipartUpload
// 响应：204
func (h *Handler) AbortMultipartUpload(w http.ResponseWriter, r *http.Request, bucket, object string) {
	uploadID := r.URL.Query().Get("uploadId")
	if err := h.Store.AbortMultipartUpload(r.Context(), bucket, object, uploadID); err != nil {
		h.writeStoreError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// ListMultipartUploads 列出 bucket 内进行中的分片上传。
// GET /{bucket}?uploads[&prefix=xxx]
// 权限：s3:ListBucketMultipartUploads
// 响应：200 XML ListMultipartUploadsResult
func (h *Handler) ListMultipartUploads(w http.ResponseWriter, r *http.Request, bucket string) {
	uploads, err := h.Store.ListMultipartUploads(r.Context(), bucket)
	if err != nil {
		h.writeStoreError(w, r, err)
		return
	}
	out := listMultipartUploadsResult{
		Xmlns:      s3Namespace,
		Bucket:     bucket,
		Prefix:     r.URL.Query().Get("prefix"),
		MaxUploads: 1000,
		Uploads:    make([]uploadXML, 0, len(uploads)),
	}
	for _, u := range uploads {
		out.Uploads = append(out.Uploads, uploadXML{
			Key:       u.Object,
			UploadID:  u.UploadID,
			Initiated: u.Initiated.UTC().Format(time.RFC3339),
		})
	}
	writeXML(w, http.StatusOK, out)
}

// SetBucketVersioning 设置 bucket 的版本控制状态。
// PUT /{bucket}?versioning
// 请求体：XML VersioningConfiguration（Status: Enabled/Suspended）
// 权限：s3:PutBucketVersioning
// 响应：200
func (h *Handler) SetBucketVersioning(w http.ResponseWriter, r *http.Request, bucket string) {
	var req versioningConfigurationRequest
	if err := xml.NewDecoder(r.Body).Decode(&req); err != nil {
		WriteError(w, r, ErrInvalidArgument)
		return
	}
	if err := h.Store.SetBucketVersioning(r.Context(), bucket, req.Status); err != nil {
		h.writeStoreError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusOK)
}

// ListObjectVersions 列出对象的所有版本（含删除标记）。
// GET /{bucket}?versions[&prefix=&delimiter=&key-marker=&version-id-marker=&max-keys=]
// 权限：s3:ListBucketVersions
// 响应：200 XML ListVersionsResult
func (h *Handler) ListObjectVersions(w http.ResponseWriter, r *http.Request, bucket string) {
	q := r.URL.Query()
	opts := store.ListOptions{
		Prefix:    q.Get("prefix"),
		Delimiter: q.Get("delimiter"),
		Marker:    q.Get("key-marker"),
		MaxKeys:   normalizeMax(q.Get("max-keys")),
		// 版本游标：与 key-marker 配合，从同一 key 内的下一个版本继续。
		VersionIDMarker: q.Get("version-id-marker"),
	}
	res, err := h.Store.ListObjectVersions(r.Context(), bucket, opts)
	if err != nil {
		h.writeStoreError(w, r, err)
		return
	}
	out := listVersionsResult{
		Xmlns:               s3Namespace,
		Name:                bucket,
		Prefix:              opts.Prefix,
		KeyMarker:           q.Get("key-marker"),
		VersionIDMarker:     q.Get("version-id-marker"),
		MaxKeys:             opts.MaxKeys,
		IsTruncated:         res.IsTruncated,
		NextKeyMarker:       res.NextKeyMarker,
		NextVersionIDMarker: res.NextVersionIDMarker,
		DeleteMarkers:       make([]deleteMarkerEntry, 0, len(res.Versions)),
		Versions:            make([]versionEntry, 0, len(res.Versions)),
		CommonPrefixes:      make([]commonPrefix, 0, len(res.CommonPrefixes)),
	}
	for _, v := range res.Versions {
		if v.DeleteMarker {
			out.DeleteMarkers = append(out.DeleteMarkers, deleteMarkerEntry{
				Key:          v.Name,
				VersionID:    v.VersionID,
				IsLatest:     v.IsLatest,
				LastModified: v.ModTime.UTC().Format(time.RFC3339),
			})
			continue
		}
		out.Versions = append(out.Versions, versionEntry{
			Key:          v.Name,
			VersionID:    v.VersionID,
			IsLatest:     v.IsLatest,
			LastModified: v.ModTime.UTC().Format(time.RFC3339),
			ETag:         quoteETag(v.ETag),
			Size:         v.Size,
			StorageClass: "STANDARD",
		})
	}
	for _, p := range res.CommonPrefixes {
		out.CommonPrefixes = append(out.CommonPrefixes, commonPrefix{Prefix: p})
	}
	writeXML(w, http.StatusOK, out)
}

// GetBucketLifecycle 获取 bucket 的生命周期规则配置。
// GET /{bucket}?lifecycle
// 权限：s3:GetLifecycleConfiguration
// 响应：200 XML LifecycleConfiguration；未配置返回 404 NoSuchLifecycleConfiguration
func (h *Handler) GetBucketLifecycle(w http.ResponseWriter, r *http.Request, bucket string) {
	cfg, err := h.Store.GetBucketLifecycle(r.Context(), bucket)
	if err != nil {
		if errors.Is(err, store.ErrNoLifecycleConfig) {
			WriteError(w, r, ErrNoSuchLifecycleConfiguration)
			return
		}
		h.writeStoreError(w, r, err)
		return
	}
	cfg.Xmlns = s3Namespace
	writeXML(w, http.StatusOK, cfg)
}

// SetBucketLifecycle 设置 bucket 的生命周期规则配置。
// PUT /{bucket}?lifecycle
// 请求体：XML LifecycleConfiguration
// 权限：s3:PutLifecycleConfiguration
// 响应：200；规则非法返回 400 InvalidLifecycle
func (h *Handler) SetBucketLifecycle(w http.ResponseWriter, r *http.Request, bucket string) {
	var cfg lifecycle.Configuration
	if err := xml.NewDecoder(r.Body).Decode(&cfg); err != nil {
		WriteError(w, r, ErrInvalidLifecycle)
		return
	}
	if err := h.Store.SetBucketLifecycle(r.Context(), bucket, cfg); err != nil {
		if errors.Is(err, lifecycle.ErrInvalidExpiration) {
			WriteError(w, r, ErrInvalidLifecycle)
			return
		}
		h.writeStoreError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusOK)
}

// DeleteBucketLifecycle 删除 bucket 的生命周期规则配置。
// DELETE /{bucket}?lifecycle
// 权限：s3:PutLifecycleConfiguration
// 响应：204；未配置返回 404 NoSuchLifecycleConfiguration
func (h *Handler) DeleteBucketLifecycle(w http.ResponseWriter, r *http.Request, bucket string) {
	if err := h.Store.DeleteBucketLifecycle(r.Context(), bucket); err != nil {
		if errors.Is(err, store.ErrNoLifecycleConfig) {
			WriteError(w, r, ErrNoSuchLifecycleConfiguration)
			return
		}
		h.writeStoreError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func normalizeMax(value string) int {
	n, err := strconv.Atoi(value)
	if err != nil || n <= 0 || n > 1000 {
		return 1000
	}
	return n
}

func objectContentType(r *http.Request) string {
	if ct := r.Header.Get("Content-Type"); ct != "" {
		return ct
	}
	return "application/octet-stream"
}

func userMetadata(r *http.Request) map[string]string {
	meta := make(map[string]string)
	for k, vals := range r.Header {
		if !strings.HasPrefix(k, "X-Amz-Meta-") || len(vals) == 0 {
			continue
		}
		meta[strings.ToLower(strings.TrimPrefix(k, "X-Amz-Meta-"))] = vals[0]
	}
	return meta
}

func (h *Handler) setObjectHeaders(w http.ResponseWriter, info store.ObjectInfo) {
	w.Header().Set("Content-Type", info.ContentType)
	w.Header().Set("ETag", quoteETag(info.ETag))
	w.Header().Set("Accept-Ranges", "bytes")
	for k, v := range info.UserMetadata {
		w.Header().Set("X-Amz-Meta-"+k, v)
	}
}

func (h *Handler) writeObjectError(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(err, store.ErrDeleteMarker) {
		w.Header().Set("x-amz-delete-marker", "true")
		WriteError(w, r, ErrMethodNotAllowed)
		return
	}
	h.writeStoreError(w, r, err)
}

func (h *Handler) writeStoreError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, store.ErrBucketNotFound):
		WriteError(w, r, ErrNoSuchBucket)
	case errors.Is(err, store.ErrObjectNotFound):
		WriteError(w, r, ErrNoSuchKey)
	case errors.Is(err, store.ErrDeleteMarker):
		WriteError(w, r, ErrNoSuchVersion)
	case errors.Is(err, store.ErrBucketExists):
		WriteError(w, r, ErrBucketAlreadyOwnedByYou)
	case errors.Is(err, store.ErrBucketNotEmpty):
		WriteError(w, r, ErrBucketNotEmpty)
	case errors.Is(err, store.ErrInvalidBucketName):
		WriteError(w, r, ErrInvalidBucketName)
	case errors.Is(err, store.ErrInvalidObjectName), errors.Is(err, store.ErrInvalidObjectTags):
		WriteError(w, r, ErrInvalidArgument)
	case errors.Is(err, store.ErrUploadNotFound), errors.Is(err, store.ErrInvalidUploadID):
		WriteError(w, r, ErrNoSuchUpload)
	case errors.Is(err, store.ErrInvalidPart):
		WriteError(w, r, ErrInvalidPart)
	case errors.Is(err, store.ErrInvalidPartOrder):
		WriteError(w, r, ErrInvalidPartOrder)
	case errors.Is(err, store.ErrNoSuchVersion):
		WriteError(w, r, ErrNoSuchVersion)
	case errors.Is(err, store.ErrInvalidVersioning):
		WriteError(w, r, ErrInvalidVersioning)
	case errors.Is(err, store.ErrWriteQuorum):
		WriteError(w, r, ErrWriteQuorum)
	case errors.Is(err, store.ErrReadQuorum):
		WriteError(w, r, ErrReadQuorum)
	case errors.Is(err, store.ErrLockTimeout):
		WriteError(w, r, ErrLockTimeout)
	default:
		h.Logger.Error("[gos3: internal-error]", "path", r.URL.Path, "error", err.Error())
		WriteError(w, r, ErrInternalError)
	}
}

func quoteETag(etag string) string {
	if etag == "" {
		return etag
	}
	return "\"" + etag + "\""
}

func encodeToken(s string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(s))
}

func decodeToken(s string) string {
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return ""
	}
	return string(b)
}
