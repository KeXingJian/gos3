package store

import (
	"context"
	"errors"
	"io"
	"strings"
	"time"

	"github.com/kxj/gos3/internal/lifecycle"
)

var (
	ErrBucketNotFound    = errors.New("bucket not found")
	ErrObjectNotFound    = errors.New("object not found")
	ErrBucketExists      = errors.New("bucket already exists")
	ErrBucketNotEmpty    = errors.New("bucket not empty")
	ErrInvalidBucketName = errors.New("invalid bucket name")
	ErrInvalidObjectName = errors.New("invalid object name")

	ErrUploadNotFound   = errors.New("multipart upload not found")
	ErrInvalidUploadID  = errors.New("invalid upload id")
	ErrInvalidPart      = errors.New("invalid part")
	ErrInvalidPartOrder = errors.New("parts not in ascending order")

	ErrNoSuchVersion     = errors.New("no such version")
	ErrDeleteMarker      = errors.New("object is a delete marker")
	ErrInvalidVersioning = errors.New("invalid versioning status")
	ErrNoLifecycleConfig = errors.New("no lifecycle configuration")

	// ErrWriteQuorum 表示写入未达到写法定人数：本次修改没有生效，旧数据仍然可用。
	ErrWriteQuorum = errors.New("write quorum not reached")
	// ErrReadQuorum 表示读取未达到读法定人数：无法判定权威数据，宁可报错也不返回可疑结果。
	ErrReadQuorum = errors.New("read quorum not reached")
	// ErrLockTimeout 表示命名空间锁没拿到（锁法定人数不足），调用方应重试。
	ErrLockTimeout       = errors.New("namespace lock not acquired")
	ErrInvalidObjectTags = errors.New("invalid object tags")
)

const (
	VersioningDisabled  = ""
	VersioningEnabled   = "Enabled"
	VersioningSuspended = "Suspended"

	NullVersionID = "null"

	// DefaultVersioning 是新建 bucket 的默认版本控制状态：默认开启版本控制。
	DefaultVersioning = VersioningEnabled
)

// Option 是存储后端的可选配置。
type Option func(*options)

type options struct {
	versioningDefault string
	// changeLogDir 是元数据变更日志的目录；为空 = 不启用变更日志。
	//
	// 变更日志供 Catalog 增量对账使用：有了它，对账只需读增量，
	// 代价 O(变更数) 而不是 O(对象总数)。
	changeLogDir string
}

// WithVersioningDefault 设置新建 bucket 的默认版本控制状态
// （Enabled / Suspended / Disabled）。不传时使用 DefaultVersioning（默认开启版本控制）。
func WithVersioningDefault(status string) Option {
	return func(o *options) { o.versioningDefault = status }
}

// WithChangeLogDir 启用元数据变更日志，目录为 dir。
//
// 变更日志是**派生数据**：它只加速对账，丢失不影响数据正确性
// （对账会退回全量扫描）。因此它不进纠删码布局，只写本地。
func WithChangeLogDir(dir string) Option {
	return func(o *options) { o.changeLogDir = dir }
}

// newOptions 汇总可选配置，缺省值即 DefaultVersioning。
func newOptions(opts []Option) options {
	o := options{versioningDefault: DefaultVersioning}
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	return o
}

// modTimeCtxKey 是 PutObject 上下文中覆盖 ModTime 的键（压测/管理接口用）。
type modTimeCtxKey struct{}

// WithModTime 让本次 PutObject 使用指定的修改时间，而不是服务端当前时间。
// 仅管理端压测等内部路径使用；未设置时服务端仍取 time.Now()。
func WithModTime(ctx context.Context, t time.Time) context.Context {
	return context.WithValue(ctx, modTimeCtxKey{}, t)
}

func modTimeFromContext(ctx context.Context) (time.Time, bool) {
	t, ok := ctx.Value(modTimeCtxKey{}).(time.Time)
	if !ok || t.IsZero() {
		return time.Time{}, false
	}
	return t.UTC(), true
}

// NormalizeVersioning 把外部输入的版本控制状态归一化到内部常量。
// 额外接受 Disabled/off/false 等写法，便于命令行直接使用。
func NormalizeVersioning(s string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "disabled", "off", "false", "none":
		return VersioningDisabled, nil
	case strings.ToLower(VersioningEnabled):
		return VersioningEnabled, nil
	case strings.ToLower(VersioningSuspended):
		return VersioningSuspended, nil
	default:
		return "", ErrInvalidVersioning
	}
}

type BucketInfo struct {
	Name    string
	Created time.Time
}

type ObjectInfo struct {
	Bucket       string
	Name         string
	VersionID    string
	DeleteMarker bool
	Size         int64
	ETag         string
	ContentType  string
	UserMetadata map[string]string
	Tags         map[string]string
	ModTime      time.Time
}

type VersionInfo struct {
	ObjectInfo
	IsLatest bool
}

type MultipartInfo struct {
	Bucket    string
	Object    string
	UploadID  string
	Initiated time.Time
}

type PartInfo struct {
	PartNumber   int
	ETag         string
	Size         int64
	LastModified time.Time
}

type CompletePart struct {
	PartNumber int
	ETag       string
}

type ObjectToDelete struct {
	Object    string
	VersionID string
}

type DeleteResult struct {
	VersionID    string
	DeleteMarker bool
}

type ListOptions struct {
	Prefix    string
	Delimiter string
	Marker    string
	MaxKeys   int
	// Offset 是跳页游标：跳过前 Offset 个列表项（对象与 common prefix 都计入），
	// 与 Marker 互斥使用；供 UI 页码跳转在无法构造 marker 时定位目标页。
	Offset int
	// VersionIDMarker 与 Marker 配合使用：列出对象版本时，Marker 是 key 游标，
	// VersionIDMarker 是同一 key 内的版本游标。两者都非空时，从该版本的下一个版本继续。
	// 只给 Marker 时跳过整个 key（与 S3 的 key-marker 语义一致）。
	VersionIDMarker string
}

type ListObjectsResult struct {
	Objects        []ObjectInfo
	CommonPrefixes []string
	IsTruncated    bool
	NextMarker     string
}

type ListVersionsResult struct {
	Versions            []VersionInfo
	CommonPrefixes      []string
	IsTruncated         bool
	NextKeyMarker       string
	NextVersionIDMarker string
}

type Store interface {
	MakeBucket(ctx context.Context, bucket string) error
	DeleteBucket(ctx context.Context, bucket string) error
	BucketExists(ctx context.Context, bucket string) (time.Time, bool, error)
	ListBuckets(ctx context.Context) ([]BucketInfo, error)

	GetBucketVersioning(ctx context.Context, bucket string) (string, error)
	SetBucketVersioning(ctx context.Context, bucket, status string) error

	GetBucketLifecycle(ctx context.Context, bucket string) (lifecycle.Configuration, error)
	SetBucketLifecycle(ctx context.Context, bucket string, cfg lifecycle.Configuration) error
	DeleteBucketLifecycle(ctx context.Context, bucket string) error

	PutObject(ctx context.Context, bucket, object string, data io.Reader, size int64, contentType string, userMeta map[string]string) (ObjectInfo, error)
	GetObject(ctx context.Context, bucket, object, versionID string) (io.ReadSeekCloser, ObjectInfo, error)
	StatObject(ctx context.Context, bucket, object, versionID string) (ObjectInfo, error)
	GetObjectTagging(ctx context.Context, bucket, object, versionID string) (map[string]string, error)
	PutObjectTagging(ctx context.Context, bucket, object, versionID string, tags map[string]string) error
	DeleteObjectTagging(ctx context.Context, bucket, object, versionID string) error
	DeleteObject(ctx context.Context, bucket, object, versionID string) (DeleteResult, error)
	DeleteObjects(ctx context.Context, bucket string, objects []ObjectToDelete) []error
	ListObjects(ctx context.Context, bucket string, opts ListOptions) (ListObjectsResult, error)
	ListObjectVersions(ctx context.Context, bucket string, opts ListOptions) (ListVersionsResult, error)

	// ListVersionsOfObject 列出单个对象的所有版本（含删除标记），按版本时间倒序。
	// 与 ListObjectVersions 的区别：后者按 key 分页遍历整个 bucket，
	// 这里只读一个对象的 sidecar 元数据，供控制台「查看该对象的历史版本」使用。
	ListVersionsOfObject(ctx context.Context, bucket, object string) (ListVersionsResult, error)

	// WalkVersions 遍历 bucket 下所有对象的所有版本，逐个回调（供元数据索引全量重建）。
	// 不排序、不分页，返回的是 sidecar 的权威元数据。
	WalkVersions(ctx context.Context, bucket string, fn func(VersionInfo) error) error

	NewMultipartUpload(ctx context.Context, bucket, object, contentType string, userMeta map[string]string) (string, error)
	PutObjectPart(ctx context.Context, bucket, object, uploadID string, partNumber int, data io.Reader) (PartInfo, error)
	ListObjectParts(ctx context.Context, bucket, object, uploadID string) ([]PartInfo, error)
	CompleteMultipartUpload(ctx context.Context, bucket, object, uploadID string, parts []CompletePart) (ObjectInfo, error)
	AbortMultipartUpload(ctx context.Context, bucket, object, uploadID string) error
	ListMultipartUploads(ctx context.Context, bucket string) ([]MultipartInfo, error)
	CleanupStaleUploads(ctx context.Context, olderThan time.Duration) (int, error)
}
