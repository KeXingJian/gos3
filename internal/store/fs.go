package store

import (
	"context"
	"crypto/md5"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/kxj/gos3/internal/lifecycle"
)

const (
	metaDir      = ".meta"
	dataDir      = ".data"
	tmpDir       = ".tmp"
	multipartDir = ".multipart"

	bucketConfigFile = ".bucket.json"
)

type fsVersion struct {
	VersionID    string            `json:"versionId"`
	DeleteMarker bool              `json:"deleteMarker,omitempty"`
	Size         int64             `json:"size"`
	ETag         string            `json:"etag"`
	ContentType  string            `json:"contentType"`
	UserMetadata map[string]string `json:"userMetadata,omitempty"`
	Tags         map[string]string `json:"tags,omitempty"`
	ModTime      time.Time         `json:"modTime"`
	// DataID 是该版本分片数据的存储键。纠删码后端每次写入都会分配一个新的 DataID，
	// 这样即使是「null」版本的覆盖写，「先写新、提交后再删旧」也不会出现同路径覆盖窗口；
	// 历史数据没有该字段时回退到 VersionID。
	DataID string `json:"dataId,omitempty"`
	// Parts 记录对象由哪些 part 组成（普通 PUT 只有一个 part）。
	// 为空表示历史/FS 布局：整个对象是一块分片文件；非空时数据目录下是 part.<n> 文件。
	Parts []fsPartRef `json:"parts,omitempty"`
}

// fsPartRef 是对象内一个 part 的描述：分片文件名 part.<Number>，Size/ETag 用于读时校验与复合 ETag。
type fsPartRef struct {
	Number int    `json:"number"`
	Size   int64  `json:"size"`
	ETag   string `json:"etag"`
}

// dataKey 返回该版本数据文件的存储键。
func (v fsVersion) dataKey() string {
	if v.DataID != "" {
		return v.DataID
	}
	return v.VersionID
}

type fsMeta struct {
	Name     string      `json:"name"`
	Versions []fsVersion `json:"versions"`
}

type fsBucketConfig struct {
	Versioning string `json:"versioning"`
}

type fsUploadMeta struct {
	Bucket            string            `json:"bucket"`
	Object            string            `json:"object"`
	UploadID          string            `json:"uploadId"`
	ContentType       string            `json:"contentType"`
	UserMetadata      map[string]string `json:"userMetadata,omitempty"`
	Initiated         time.Time         `json:"initiated"`
	VersioningEnabled bool              `json:"versioningEnabled"`
}

type fsPartMeta struct {
	PartNumber int       `json:"partNumber"`
	ETag       string    `json:"etag"`
	Size       int64     `json:"size"`
	ModTime    time.Time `json:"modTime"`
	// DataID 是该 part 分片在暂存目录里的存储键（每次写入生成新的）：
	// 分片文件名形如 part.<Number>.<DataID>，完成上传时被 rename 到对象数据目录。
	DataID string `json:"dataId,omitempty"`
}

// toInfo 把内部版本记录 fsVersion 转换为对外返回的 ObjectInfo。
func (v fsVersion) toInfo(bucket, object string) ObjectInfo {
	return ObjectInfo{
		Bucket:       bucket,
		Name:         object,
		VersionID:    v.VersionID,
		DeleteMarker: v.DeleteMarker,
		Size:         v.Size,
		ETag:         v.ETag,
		ContentType:  v.ContentType,
		UserMetadata: v.UserMetadata,
		Tags:         v.Tags,
		ModTime:      v.ModTime,
	}
}

type FS struct {
	root string
	log  *slog.Logger
	// versioningDefault 是新建 bucket 的默认版本控制状态（默认开启版本控制）。
	versioningDefault string
	// changes 是元数据变更日志（供 Catalog 增量对账）；为 nil 时不记录。
	changes *ChangeLog
}

// NewFS 创建文件系统后端。opts 可用于覆盖新建 bucket 的默认版本控制状态。
func NewFS(root string, log *slog.Logger, opts ...Option) (*FS, error) {
	if root == "" {
		return nil, errors.New("data directory is required")
	}
	abs, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(abs, 0o755); err != nil {
		return nil, err
	}
	o := newOptions(opts)
	f := &FS{root: abs, log: log, versioningDefault: o.versioningDefault}
	// 变更日志放在 <root>/.changelog：与 Catalog 索引同理，是可重建的派生数据，
	// 不进纠删码布局。
	if o.changeLogDir != "" {
		cl, err := NewChangeLog(ChangeLogConfig{Dir: o.changeLogDir, Logger: log})
		if err != nil {
			return nil, err
		}
		f.changes = cl
	}
	log.Info("[gos3: storage-ready]", "root", abs)
	return f, nil
}

func (f *FS) dataPath(bucket, object, versionID string) string {
	return filepath.Join(f.root, dataDir, bucket, filepath.FromSlash(object), versionID)
}

func (f *FS) metaPath(bucket, object string) string {
	return filepath.Join(f.root, metaDir, bucket, filepath.FromSlash(object)+".json")
}

func (f *FS) bucketMetaDir(bucket string) string {
	return filepath.Join(f.root, metaDir, bucket)
}

func (f *FS) bucketConfigPath(bucket string) string {
	return filepath.Join(f.bucketMetaDir(bucket), bucketConfigFile)
}

func (f *FS) tempDir() string {
	return filepath.Join(f.root, tmpDir)
}

func (f *FS) uploadDir(bucket, uploadID string) string {
	return filepath.Join(f.root, multipartDir, bucket, uploadID)
}

func (f *FS) uploadMetaPath(bucket, uploadID string) string {
	return filepath.Join(f.uploadDir(bucket, uploadID), "meta.json")
}

func (f *FS) partPath(bucket, uploadID string, partNumber int) string {
	return filepath.Join(f.uploadDir(bucket, uploadID), fmt.Sprintf("part.%d", partNumber))
}

func (f *FS) partMetaPath(bucket, uploadID string, partNumber int) string {
	return filepath.Join(f.uploadDir(bucket, uploadID), fmt.Sprintf("part.%d.json", partNumber))
}

// MakeBucket 创建 bucket，并写入默认版本控制配置。
// 默认开启版本控制（fs.versioningDefault），因此新建 bucket 立刻具备版本化语义。
func (f *FS) MakeBucket(ctx context.Context, bucket string) error {
	if !validBucketName(bucket) {
		return ErrInvalidBucketName
	}
	dir := f.bucketMetaDir(bucket)
	if _, err := os.Stat(dir); err == nil {
		return ErrBucketExists
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	// 先落版本控制配置，再对外宣告 bucket 存在：避免出现「bucket 已可见但仍是未版本化」的窗口。
	// 配置写失败则回滚目录，保持「MakeBucket 要么成功要么没建」的原子性。
	if err := writeJSONFile(f.bucketConfigPath(bucket), fsBucketConfig{Versioning: f.versioningDefault}); err != nil {
		_ = os.RemoveAll(dir)
		return err
	}
	f.log.Info("[gos3: make-bucket]", "bucket", bucket, "versioning", f.versioningDefault)
	return nil
}

func (f *FS) DeleteBucket(ctx context.Context, bucket string) error {
	if !validBucketName(bucket) {
		return ErrInvalidBucketName
	}
	dir := f.bucketMetaDir(bucket)
	if _, err := os.Stat(dir); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return ErrBucketNotFound
		}
		return err
	}
	empty, err := f.bucketEmpty(bucket)
	if err != nil {
		return err
	}
	if !empty {
		return ErrBucketNotEmpty
	}
	if err := os.RemoveAll(dir); err != nil {
		return err
	}
	_ = os.RemoveAll(filepath.Join(f.root, dataDir, bucket))
	_ = os.RemoveAll(filepath.Join(f.root, multipartDir, bucket))
	f.log.Info("[gos3: delete-bucket]", "bucket", bucket)
	return nil
}

func (f *FS) BucketExists(ctx context.Context, bucket string) (time.Time, bool, error) {
	if !validBucketName(bucket) {
		return time.Time{}, false, ErrInvalidBucketName
	}
	fi, err := os.Stat(f.bucketMetaDir(bucket))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return time.Time{}, false, nil
		}
		return time.Time{}, false, err
	}
	if !fi.IsDir() {
		return time.Time{}, false, nil
	}
	return fi.ModTime(), true, nil
}

func (f *FS) ListBuckets(ctx context.Context) ([]BucketInfo, error) {
	entries, err := os.ReadDir(filepath.Join(f.root, metaDir))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	buckets := make([]BucketInfo, 0, len(entries))
	for _, e := range entries {
		if !e.IsDir() || !validBucketName(e.Name()) {
			continue
		}
		info, err := e.Info()
		if err != nil {
			continue
		}
		buckets = append(buckets, BucketInfo{Name: e.Name(), Created: info.ModTime()})
	}
	sort.Slice(buckets, func(i, j int) bool { return buckets[i].Name < buckets[j].Name })
	return buckets, nil
}

func (f *FS) bucketEmpty(bucket string) (bool, error) {
	empty := true
	err := filepath.WalkDir(f.bucketMetaDir(bucket), func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		name := d.Name()
		if strings.HasPrefix(name, ".") || !strings.HasSuffix(name, ".json") {
			return nil
		}
		empty = false
		return fs.SkipAll
	})
	if err != nil {
		return false, err
	}
	return empty, nil
}

// GetBucketVersioning 返回 bucket 的版本控制状态。
// 没有配置文件说明该 bucket 从未被显式设置过版本控制（例如升级前建的旧桶），
// 此时按服务端默认状态（默认开启版本控制）处理，而不是回落到「关闭」。
func (f *FS) GetBucketVersioning(ctx context.Context, bucket string) (string, error) {
	if !validBucketName(bucket) {
		return "", ErrInvalidBucketName
	}
	if _, ok, err := f.BucketExists(ctx, bucket); err != nil {
		return "", err
	} else if !ok {
		return "", ErrBucketNotFound
	}
	var cfg fsBucketConfig
	if err := readJSONFile(f.bucketConfigPath(bucket), &cfg); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return f.versioningDefault, nil
		}
		return "", err
	}
	return cfg.Versioning, nil
}

func (f *FS) SetBucketVersioning(ctx context.Context, bucket, status string) error {
	if status != VersioningEnabled && status != VersioningSuspended {
		return ErrInvalidVersioning
	}
	if _, ok, err := f.BucketExists(ctx, bucket); err != nil {
		return err
	} else if !ok {
		return ErrBucketNotFound
	}
	if err := writeJSONFile(f.bucketConfigPath(bucket), fsBucketConfig{Versioning: status}); err != nil {
		return err
	}
	f.log.Info("[gos3: set-bucket-versioning]", "bucket", bucket, "status", status)
	return nil
}

func (f *FS) lifecyclePath(bucket string) string {
	return filepath.Join(f.bucketMetaDir(bucket), ".lifecycle.json")
}

func (f *FS) GetBucketLifecycle(ctx context.Context, bucket string) (lifecycle.Configuration, error) {
	if !validBucketName(bucket) {
		return lifecycle.Configuration{}, ErrInvalidBucketName
	}
	if _, ok, err := f.BucketExists(ctx, bucket); err != nil {
		return lifecycle.Configuration{}, err
	} else if !ok {
		return lifecycle.Configuration{}, ErrBucketNotFound
	}
	var cfg lifecycle.Configuration
	if err := readJSONFile(f.lifecyclePath(bucket), &cfg); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return lifecycle.Configuration{}, ErrNoLifecycleConfig
		}
		return lifecycle.Configuration{}, err
	}
	return cfg, nil
}

func (f *FS) SetBucketLifecycle(ctx context.Context, bucket string, cfg lifecycle.Configuration) error {
	if _, ok, err := f.BucketExists(ctx, bucket); err != nil {
		return err
	} else if !ok {
		return ErrBucketNotFound
	}
	if err := cfg.Validate(); err != nil {
		return err
	}
	if err := writeJSONFile(f.lifecyclePath(bucket), cfg); err != nil {
		return err
	}
	f.log.Info("[gos3: set-bucket-lifecycle]", "bucket", bucket, "rules", len(cfg.Rules))
	return nil
}

func (f *FS) DeleteBucketLifecycle(ctx context.Context, bucket string) error {
	if _, ok, err := f.BucketExists(ctx, bucket); err != nil {
		return err
	} else if !ok {
		return ErrBucketNotFound
	}
	err := os.Remove(f.lifecyclePath(bucket))
	if errors.Is(err, os.ErrNotExist) {
		return ErrNoLifecycleConfig
	}
	return err
}

func (f *FS) PutObject(ctx context.Context, bucket, object string, data io.Reader, size int64, contentType string, userMeta map[string]string) (ObjectInfo, error) {
	if !validBucketName(bucket) {
		return ObjectInfo{}, ErrInvalidBucketName
	}
	if !validObjectName(object) {
		return ObjectInfo{}, ErrInvalidObjectName
	}
	if _, ok, err := f.BucketExists(ctx, bucket); err != nil {
		return ObjectInfo{}, err
	} else if !ok {
		return ObjectInfo{}, ErrBucketNotFound
	}
	if err := ctx.Err(); err != nil {
		return ObjectInfo{}, err
	}
	state, err := f.GetBucketVersioning(ctx, bucket)
	if err != nil {
		return ObjectInfo{}, err
	}
	versionID, err := assignVersionID(state)
	if err != nil {
		return ObjectInfo{}, err
	}

	if err := os.MkdirAll(f.tempDir(), 0o700); err != nil {
		return ObjectInfo{}, err
	}
	tmp, err := os.CreateTemp(f.tempDir(), "put-*")
	if err != nil {
		return ObjectInfo{}, err
	}
	tmpName := tmp.Name()
	defer func() {
		if tmpName != "" {
			_ = os.Remove(tmpName)
		}
	}()

	hash := md5.New()
	written, err := io.Copy(io.MultiWriter(tmp, hash), data)
	if err != nil {
		_ = tmp.Close()
		return ObjectInfo{}, err
	}
	if err := tmp.Close(); err != nil {
		return ObjectInfo{}, err
	}

	modTime := time.Now().UTC()
	if t, ok := modTimeFromContext(ctx); ok {
		modTime = t
	}
	version := fsVersion{
		VersionID:    versionID,
		Size:         written,
		ETag:         hex.EncodeToString(hash.Sum(nil)),
		ContentType:  contentType,
		UserMetadata: userMeta,
		ModTime:      modTime,
	}
	if err := f.commitVersion(bucket, object, version, tmpName, versionID == NullVersionID); err != nil {
		return ObjectInfo{}, err
	}
	tmpName = ""
	f.recordChange(ChangePut, bucket, object, version)
	f.log.Info("[gos3: put-object]", "bucket", bucket, "object", object, "version", versionID, "size", written)
	if state == VersioningDisabled {
		version.VersionID = ""
	}
	return version.toInfo(bucket, object), nil
}

func (f *FS) commitVersion(bucket, object string, version fsVersion, tmpPath string, replaceNull bool) error {
	meta, err := f.readObjectMeta(bucket, object)
	if err != nil && !errors.Is(err, ErrObjectNotFound) {
		return err
	}
	if replaceNull {
		meta = f.dropVersion(bucket, object, meta, NullVersionID)
	}
	if tmpPath != "" {
		dst := f.dataPath(bucket, object, version.VersionID)
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			return err
		}
		if err := os.Rename(tmpPath, dst); err != nil {
			return err
		}
	}
	meta.Name = object
	meta.Versions = append([]fsVersion{version}, meta.Versions...)
	return f.writeObjectMeta(bucket, object, meta)
}

func (f *FS) GetObject(ctx context.Context, bucket, object, versionID string) (io.ReadSeekCloser, ObjectInfo, error) {
	if !validBucketName(bucket) {
		return nil, ObjectInfo{}, ErrInvalidBucketName
	}
	if !validObjectName(object) {
		return nil, ObjectInfo{}, ErrInvalidObjectName
	}
	meta, err := f.readObjectMeta(bucket, object)
	if err != nil {
		return nil, ObjectInfo{}, err
	}
	version, _, ok := resolveVersion(meta, versionID)
	if !ok {
		return nil, ObjectInfo{}, ErrNoSuchVersion
	}
	if version.DeleteMarker {
		return nil, ObjectInfo{}, ErrDeleteMarker
	}
	file, err := os.Open(f.dataPath(bucket, object, version.VersionID))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, ObjectInfo{}, ErrObjectNotFound
		}
		return nil, ObjectInfo{}, err
	}
	return file, version.toInfo(bucket, object), nil
}

func (f *FS) StatObject(ctx context.Context, bucket, object, versionID string) (ObjectInfo, error) {
	if !validBucketName(bucket) {
		return ObjectInfo{}, ErrInvalidBucketName
	}
	if !validObjectName(object) {
		return ObjectInfo{}, ErrInvalidObjectName
	}
	meta, err := f.readObjectMeta(bucket, object)
	if err != nil {
		return ObjectInfo{}, err
	}
	version, _, ok := resolveVersion(meta, versionID)
	if !ok {
		return ObjectInfo{}, ErrNoSuchVersion
	}
	if version.DeleteMarker {
		return ObjectInfo{}, ErrDeleteMarker
	}
	return version.toInfo(bucket, object), nil
}

// StatVersion 返回对象**指定版本**的权威元数据（供 Catalog 增量对账回查 sidecar）。
//
// 与 StatObject 的区别：
//   - StatObject 对删除标记返回 ErrDeleteMarker；
//   - StatVersion 对删除标记**正常返回**（DeleteMarker=true），
//     因为删除标记本身也是索引里的一条 Doc，必须能被对账看到。
//
// versionID 为空表示取最新版本（与 resolveVersion 的语义一致）。
// 返回值带 IsLatest：sidecar 的版本顺序（Versions[0]）是「谁是最新版本」的唯一权威。
func (f *FS) StatVersion(ctx context.Context, bucket, object, versionID string) (VersionInfo, error) {
	if !validBucketName(bucket) {
		return VersionInfo{}, ErrInvalidBucketName
	}
	if !validObjectName(object) {
		return VersionInfo{}, ErrInvalidObjectName
	}
	meta, err := f.readObjectMeta(bucket, object)
	if err != nil {
		return VersionInfo{}, err
	}
	version, i, ok := resolveVersion(meta, versionID)
	if !ok {
		return VersionInfo{}, ErrNoSuchVersion
	}
	return VersionInfo{ObjectInfo: version.toInfo(bucket, object), IsLatest: i == 0}, nil
}

func (f *FS) GetObjectTagging(ctx context.Context, bucket, object, versionID string) (map[string]string, error) {
	if !validBucketName(bucket) {
		return nil, ErrInvalidBucketName
	}
	if !validObjectName(object) {
		return nil, ErrInvalidObjectName
	}
	if _, exists, err := f.BucketExists(ctx, bucket); err != nil {
		return nil, err
	} else if !exists {
		return nil, ErrBucketNotFound
	}
	meta, err := f.readObjectMeta(bucket, object)
	if err != nil {
		return nil, err
	}
	version, _, ok := resolveVersion(meta, versionID)
	if !ok {
		return nil, ErrNoSuchVersion
	}
	if version.DeleteMarker {
		return nil, ErrDeleteMarker
	}
	tags := make(map[string]string, len(version.Tags))
	for k, v := range version.Tags {
		tags[k] = v
	}
	return tags, nil
}

func (f *FS) PutObjectTagging(ctx context.Context, bucket, object, versionID string, tags map[string]string) error {
	if !validBucketName(bucket) {
		return ErrInvalidBucketName
	}
	if !validObjectName(object) {
		return ErrInvalidObjectName
	}
	if _, exists, err := f.BucketExists(ctx, bucket); err != nil {
		return err
	} else if !exists {
		return ErrBucketNotFound
	}
	if len(tags) > 10 {
		return ErrInvalidObjectTags
	}
	for k, v := range tags {
		if k == "" || len(k) > 128 || len(v) > 256 {
			return ErrInvalidObjectTags
		}
	}
	meta, err := f.readObjectMeta(bucket, object)
	if err != nil {
		return err
	}
	_, i, ok := resolveVersion(meta, versionID)
	if !ok {
		return ErrNoSuchVersion
	}
	if meta.Versions[i].DeleteMarker {
		return ErrDeleteMarker
	}
	meta.Versions[i].Tags = cloneTags(tags)
	if err := f.writeObjectMeta(bucket, object, meta); err != nil {
		return err
	}
	f.recordChange(ChangePut, bucket, object, meta.Versions[i])
	return nil
}

func (f *FS) DeleteObjectTagging(ctx context.Context, bucket, object, versionID string) error {
	return f.PutObjectTagging(ctx, bucket, object, versionID, nil)
}

func cloneTags(tags map[string]string) map[string]string {
	if len(tags) == 0 {
		return nil
	}
	out := make(map[string]string, len(tags))
	for k, v := range tags {
		out[k] = v
	}
	return out
}

func (f *FS) DeleteObject(ctx context.Context, bucket, object, versionID string) (DeleteResult, error) {
	if !validBucketName(bucket) {
		return DeleteResult{}, ErrInvalidBucketName
	}
	if !validObjectName(object) {
		return DeleteResult{}, ErrInvalidObjectName
	}
	if versionID != "" {
		return f.deleteVersion(bucket, object, versionID)
	}
	state, err := f.GetBucketVersioning(ctx, bucket)
	if err != nil {
		return DeleteResult{}, err
	}
	switch state {
	case VersioningEnabled:
		id, err := newVersionID()
		if err != nil {
			return DeleteResult{}, err
		}
		meta, err := f.readObjectMeta(bucket, object)
		if err != nil && !errors.Is(err, ErrObjectNotFound) {
			return DeleteResult{}, err
		}
		marker := fsVersion{VersionID: id, DeleteMarker: true, ModTime: time.Now().UTC()}
		meta.Name = object
		meta.Versions = append([]fsVersion{marker}, meta.Versions...)
		if err := f.writeObjectMeta(bucket, object, meta); err != nil {
			return DeleteResult{}, err
		}
		f.log.Info("[gos3: delete-marker]", "bucket", bucket, "object", object, "version", id)
		f.recordChange(ChangeDel, bucket, object, fsVersion{VersionID: id, ModTime: marker.ModTime})
		return DeleteResult{VersionID: id, DeleteMarker: true}, nil
	case VersioningSuspended:
		meta, err := f.readObjectMeta(bucket, object)
		if err != nil && !errors.Is(err, ErrObjectNotFound) {
			return DeleteResult{}, err
		}
		meta = f.dropVersion(bucket, object, meta, NullVersionID)
		marker := fsVersion{VersionID: NullVersionID, DeleteMarker: true, ModTime: time.Now().UTC()}
		meta.Name = object
		meta.Versions = append([]fsVersion{marker}, meta.Versions...)
		if err := f.writeObjectMeta(bucket, object, meta); err != nil {
			return DeleteResult{}, err
		}
		f.log.Info("[gos3: delete-marker]", "bucket", bucket, "object", object, "version", NullVersionID)
		f.recordChange(ChangeDel, bucket, object, fsVersion{VersionID: NullVersionID, ModTime: marker.ModTime})
		return DeleteResult{VersionID: NullVersionID, DeleteMarker: true}, nil
	default:
		meta, err := f.readObjectMeta(bucket, object)
		if err != nil {
			if errors.Is(err, ErrObjectNotFound) {
				return DeleteResult{VersionID: NullVersionID}, nil
			}
			return DeleteResult{}, err
		}
		f.dropVersion(bucket, object, meta, NullVersionID)
		meta.Versions = removeVersion(meta.Versions, NullVersionID)
		if len(meta.Versions) == 0 {
			_ = os.Remove(f.metaPath(bucket, object))
		} else if err := f.writeObjectMeta(bucket, object, meta); err != nil {
			return DeleteResult{}, err
		}
		f.recordChange(ChangeDel, bucket, object, fsVersion{VersionID: NullVersionID})
		f.log.Info("[gos3: delete-object]", "bucket", bucket, "object", object)
		return DeleteResult{VersionID: NullVersionID}, nil
	}
}

func (f *FS) deleteVersion(bucket, object, versionID string) (DeleteResult, error) {
	meta, err := f.readObjectMeta(bucket, object)
	if err != nil {
		if errors.Is(err, ErrObjectNotFound) {
			return DeleteResult{}, ErrNoSuchVersion
		}
		return DeleteResult{}, err
	}
	version, _, ok := resolveVersion(meta, versionID)
	if !ok {
		return DeleteResult{}, ErrNoSuchVersion
	}
	if !version.DeleteMarker {
		_ = os.Remove(f.dataPath(bucket, object, version.VersionID))
	}
	meta.Versions = removeVersion(meta.Versions, versionID)
	if len(meta.Versions) == 0 {
		_ = os.Remove(f.metaPath(bucket, object))
	} else if err := f.writeObjectMeta(bucket, object, meta); err != nil {
		return DeleteResult{}, err
	}
	f.recordChange(ChangeDel, bucket, object, fsVersion{VersionID: versionID})
	f.log.Info("[gos3: delete-version]", "bucket", bucket, "object", object, "version", versionID)
	return DeleteResult{VersionID: versionID}, nil
}

func (f *FS) DeleteObjects(ctx context.Context, bucket string, objects []ObjectToDelete) []error {
	errs := make([]error, len(objects))
	for i, spec := range objects {
		if _, err := f.DeleteObject(ctx, bucket, spec.Object, spec.VersionID); err != nil {
			errs[i] = err
		}
	}
	return errs
}

func (f *FS) ListObjects(ctx context.Context, bucket string, opts ListOptions) (ListObjectsResult, error) {
	if !validBucketName(bucket) {
		return ListObjectsResult{}, ErrInvalidBucketName
	}
	if _, ok, err := f.BucketExists(ctx, bucket); err != nil {
		return ListObjectsResult{}, err
	} else if !ok {
		return ListObjectsResult{}, ErrBucketNotFound
	}
	metas, err := f.walkMetas(bucket)
	if err != nil {
		return ListObjectsResult{}, err
	}
	return buildObjectsResult(metas, bucket, opts), nil
}

type listObjectItem struct {
	key  string
	info ObjectInfo
}

func buildObjectsResult(metas []objectMetaEntry, bucket string, opts ListOptions) ListObjectsResult {
	items := make([]listObjectItem, 0, len(metas))
	for _, entry := range metas {
		if !strings.HasPrefix(entry.key, opts.Prefix) || len(entry.meta.Versions) == 0 {
			continue
		}
		latest := entry.meta.Versions[0]
		if latest.DeleteMarker {
			continue
		}
		items = append(items, listObjectItem{key: entry.key, info: latest.toInfo(bucket, entry.key)})
	}
	return paginateObjects(items, opts)
}

func paginateObjects(items []listObjectItem, opts ListOptions) ListObjectsResult {
	max := normalizeMaxKeys(opts.MaxKeys)
	type entry struct {
		sortKey  string
		key      string
		prefix   string
		isPrefix bool
	}
	entries := make([]entry, 0, len(items))
	if opts.Delimiter == "" {
		for _, it := range items {
			entries = append(entries, entry{sortKey: it.key, key: it.key})
		}
	} else {
		seen := make(map[string]struct{})
		for _, it := range items {
			rest := it.key[len(opts.Prefix):]
			idx := strings.Index(rest, opts.Delimiter)
			if idx < 0 {
				entries = append(entries, entry{sortKey: it.key, key: it.key})
				continue
			}
			cp := opts.Prefix + rest[:idx+len(opts.Delimiter)]
			if _, ok := seen[cp]; ok {
				continue
			}
			seen[cp] = struct{}{}
			entries = append(entries, entry{sortKey: cp, prefix: cp, isPrefix: true})
		}
	}
	sort.SliceStable(entries, func(i, j int) bool { return entries[i].sortKey < entries[j].sortKey })

	infoByKey := make(map[string]ObjectInfo, len(items))
	for _, it := range items {
		infoByKey[it.key] = it.info
	}
	var result ListObjectsResult
	capHint := min(max, len(entries))
	result.Objects = make([]ObjectInfo, 0, capHint)
	result.CommonPrefixes = make([]string, 0, capHint)
	lastMarker := ""
	offset := opts.Offset
	if offset < 0 {
		offset = 0
	}
	skipped := 0
	for _, e := range entries {
		if opts.Marker != "" && e.sortKey <= opts.Marker {
			continue
		}
		if skipped < offset {
			skipped++
			continue
		}
		if len(result.Objects)+len(result.CommonPrefixes) >= max {
			result.IsTruncated = true
			result.NextMarker = lastMarker
			break
		}
		if e.isPrefix {
			result.CommonPrefixes = append(result.CommonPrefixes, e.prefix)
		} else {
			result.Objects = append(result.Objects, infoByKey[e.key])
		}
		lastMarker = e.sortKey
	}
	return result
}

func (f *FS) ListObjectVersions(ctx context.Context, bucket string, opts ListOptions) (ListVersionsResult, error) {
	if !validBucketName(bucket) {
		return ListVersionsResult{}, ErrInvalidBucketName
	}
	if _, ok, err := f.BucketExists(ctx, bucket); err != nil {
		return ListVersionsResult{}, err
	} else if !ok {
		return ListVersionsResult{}, ErrBucketNotFound
	}
	metas, err := f.walkMetas(bucket)
	if err != nil {
		return ListVersionsResult{}, err
	}
	return buildVersionsResult(metas, bucket, opts), nil
}

// ListVersionsOfObject 列出单个对象的所有版本（含删除标记），按版本时间倒序。
// 直接读该对象的 sidecar 元数据，不遍历整个 bucket。
func (f *FS) ListVersionsOfObject(ctx context.Context, bucket, object string) (ListVersionsResult, error) {
	if !validBucketName(bucket) {
		return ListVersionsResult{}, ErrInvalidBucketName
	}
	if !validObjectName(object) {
		return ListVersionsResult{}, ErrInvalidObjectName
	}
	if _, ok, err := f.BucketExists(ctx, bucket); err != nil {
		return ListVersionsResult{}, err
	} else if !ok {
		return ListVersionsResult{}, ErrBucketNotFound
	}
	meta, err := f.readObjectMeta(bucket, object)
	if err != nil {
		return ListVersionsResult{}, err
	}
	return versionsOfMeta(bucket, object, meta), nil
}

// versionsOfMeta 把单个对象的 sidecar 元数据转成版本列表。
// meta.Versions[0] 是最新版本，IsLatest 恒为下标 0。
func versionsOfMeta(bucket, object string, meta fsMeta) ListVersionsResult {
	result := ListVersionsResult{Versions: make([]VersionInfo, 0, len(meta.Versions))}
	for i, v := range meta.Versions {
		result.Versions = append(result.Versions, VersionInfo{
			ObjectInfo: v.toInfo(bucket, object),
			IsLatest:   i == 0,
		})
	}
	return result
}

func buildVersionsResult(metas []objectMetaEntry, bucket string, opts ListOptions) ListVersionsResult {
	max := normalizeMaxKeys(opts.MaxKeys)
	capHint := min(max, len(metas))
	result := ListVersionsResult{
		Versions:       make([]VersionInfo, 0, capHint),
		CommonPrefixes: make([]string, 0, capHint),
	}
	seenPrefix := make(map[string]struct{})
	offset := opts.Offset
	if offset < 0 {
		offset = 0
	}
	count := 0
	offsetSkipped := 0
	lastKey, lastVersion := "", ""
	for _, entry := range metas {
		if !strings.HasPrefix(entry.key, opts.Prefix) {
			continue
		}
		// key 游标：整个 key 都在游标之前则跳过。
		if opts.Marker != "" && entry.key < opts.Marker {
			continue
		}
		// key 游标命中但没有版本游标：S3 的 key-marker 语义是「整个 key 跳过」。
		if opts.Marker != "" && entry.key == opts.Marker && opts.VersionIDMarker == "" {
			continue
		}
		if opts.Delimiter != "" {
			rest := entry.key[len(opts.Prefix):]
			if idx := strings.Index(rest, opts.Delimiter); idx >= 0 {
				cp := opts.Prefix + rest[:idx+len(opts.Delimiter)]
				if _, ok := seenPrefix[cp]; ok {
					continue
				}
				if offsetSkipped < offset {
					seenPrefix[cp] = struct{}{}
					offsetSkipped++
					continue
				}
				if count >= max {
					result.IsTruncated = true
					result.NextKeyMarker = lastKey
					result.NextVersionIDMarker = lastVersion
					break
				}
				seenPrefix[cp] = struct{}{}
				result.CommonPrefixes = append(result.CommonPrefixes, cp)
				count++
				lastKey, lastVersion = entry.key, ""
				continue
			}
		}
		for i, version := range entry.meta.Versions {
			// 同一个 key 内的版本游标：命中游标版本本身时，从它的下一个版本继续。
			if opts.Marker != "" && entry.key == opts.Marker && opts.VersionIDMarker != "" {
				if version.VersionID == opts.VersionIDMarker {
					continue
				}
				if !versionPassed(entry.meta.Versions, i, opts.VersionIDMarker) {
					continue
				}
			}
			if offsetSkipped < offset {
				offsetSkipped++
				continue
			}
			if count >= max {
				result.IsTruncated = true
				result.NextKeyMarker = lastKey
				result.NextVersionIDMarker = lastVersion
				break
			}
			result.Versions = append(result.Versions, VersionInfo{
				ObjectInfo: version.toInfo(bucket, entry.key),
				IsLatest:   i == 0,
			})
			count++
			lastKey, lastVersion = entry.key, version.VersionID
		}
		if result.IsTruncated {
			break
		}
	}
	return result
}

// versionPassed 判断 versions[i] 是否在游标版本之后。
// 游标版本本身已由调用方跳过；游标版本不存在时按「整 key 跳过」处理（返回 false）。
func versionPassed(versions []fsVersion, i int, markerVersionID string) bool {
	for j := range versions {
		if versions[j].VersionID == markerVersionID {
			return j < i
		}
	}
	return false
}

func (f *FS) WalkVersions(ctx context.Context, bucket string, fn func(VersionInfo) error) error {
	if !validBucketName(bucket) {
		return ErrInvalidBucketName
	}
	metas, err := f.walkMetas(bucket)
	if err != nil {
		return err
	}
	for _, entry := range metas {
		for i, v := range entry.meta.Versions {
			if err := fn(VersionInfo{ObjectInfo: v.toInfo(bucket, entry.key), IsLatest: i == 0}); err != nil {
				return err
			}
		}
	}
	return nil
}

func (f *FS) NewMultipartUpload(ctx context.Context, bucket, object, contentType string, userMeta map[string]string) (string, error) {
	if !validBucketName(bucket) {
		return "", ErrInvalidBucketName
	}
	if !validObjectName(object) {
		return "", ErrInvalidObjectName
	}
	if _, ok, err := f.BucketExists(ctx, bucket); err != nil {
		return "", err
	} else if !ok {
		return "", ErrBucketNotFound
	}
	uploadID, err := newUploadID()
	if err != nil {
		return "", err
	}
	state, err := f.GetBucketVersioning(ctx, bucket)
	if err != nil {
		return "", err
	}
	meta := fsUploadMeta{
		Bucket:            bucket,
		Object:            object,
		UploadID:          uploadID,
		ContentType:       contentType,
		UserMetadata:      userMeta,
		Initiated:         time.Now().UTC(),
		VersioningEnabled: state == VersioningEnabled,
	}
	if err := writeJSONFile(f.uploadMetaPath(bucket, uploadID), meta); err != nil {
		return "", err
	}
	f.log.Info("[gos3: new-multipart-upload]", "bucket", bucket, "object", object, "upload-id", uploadID)
	return uploadID, nil
}

func (f *FS) PutObjectPart(ctx context.Context, bucket, object, uploadID string, partNumber int, data io.Reader) (PartInfo, error) {
	if !validBucketName(bucket) {
		return PartInfo{}, ErrInvalidBucketName
	}
	if !validUploadID(uploadID) {
		return PartInfo{}, ErrInvalidUploadID
	}
	if partNumber < 1 || partNumber > 10000 {
		return PartInfo{}, ErrInvalidPart
	}
	if _, err := f.readUploadMeta(bucket, uploadID); err != nil {
		return PartInfo{}, err
	}
	if err := ctx.Err(); err != nil {
		return PartInfo{}, err
	}
	dir := f.uploadDir(bucket, uploadID)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return PartInfo{}, err
	}
	tmp, err := os.CreateTemp(dir, "part-*")
	if err != nil {
		return PartInfo{}, err
	}
	tmpName := tmp.Name()
	defer func() {
		if tmpName != "" {
			_ = os.Remove(tmpName)
		}
	}()

	hash := md5.New()
	written, err := io.Copy(io.MultiWriter(tmp, hash), data)
	if err != nil {
		_ = tmp.Close()
		return PartInfo{}, err
	}
	if err := tmp.Close(); err != nil {
		return PartInfo{}, err
	}
	if err := os.Rename(tmpName, f.partPath(bucket, uploadID, partNumber)); err != nil {
		return PartInfo{}, err
	}
	tmpName = ""

	part := fsPartMeta{
		PartNumber: partNumber,
		ETag:       hex.EncodeToString(hash.Sum(nil)),
		Size:       written,
		ModTime:    time.Now().UTC(),
	}
	if err := writeJSONFile(f.partMetaPath(bucket, uploadID, partNumber), part); err != nil {
		return PartInfo{}, err
	}
	f.log.Info("[gos3: upload-part]", "bucket", bucket, "object", object, "upload-id", uploadID, "part", partNumber, "size", written)
	return PartInfo{PartNumber: partNumber, ETag: part.ETag, Size: part.Size, LastModified: part.ModTime}, nil
}

func (f *FS) ListObjectParts(ctx context.Context, bucket, object, uploadID string) ([]PartInfo, error) {
	if !validBucketName(bucket) {
		return nil, ErrInvalidBucketName
	}
	if !validUploadID(uploadID) {
		return nil, ErrInvalidUploadID
	}
	if _, err := f.readUploadMeta(bucket, uploadID); err != nil {
		return nil, err
	}
	dir := f.uploadDir(bucket, uploadID)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	parts := make([]PartInfo, 0, len(entries))
	for _, e := range entries {
		name := e.Name()
		if !strings.HasPrefix(name, "part.") || !strings.HasSuffix(name, ".json") {
			continue
		}
		var part fsPartMeta
		if err := readJSONFile(filepath.Join(dir, name), &part); err != nil {
			continue
		}
		parts = append(parts, PartInfo{
			PartNumber:   part.PartNumber,
			ETag:         part.ETag,
			Size:         part.Size,
			LastModified: part.ModTime,
		})
	}
	sort.Slice(parts, func(i, j int) bool { return parts[i].PartNumber < parts[j].PartNumber })
	return parts, nil
}

func (f *FS) CompleteMultipartUpload(ctx context.Context, bucket, object, uploadID string, parts []CompletePart) (ObjectInfo, error) {
	if !validBucketName(bucket) {
		return ObjectInfo{}, ErrInvalidBucketName
	}
	if !validObjectName(object) {
		return ObjectInfo{}, ErrInvalidObjectName
	}
	if !validUploadID(uploadID) {
		return ObjectInfo{}, ErrInvalidUploadID
	}
	upload, err := f.readUploadMeta(bucket, uploadID)
	if err != nil {
		return ObjectInfo{}, err
	}
	if len(parts) == 0 {
		return ObjectInfo{}, ErrInvalidPart
	}
	for i := 1; i < len(parts); i++ {
		if parts[i].PartNumber <= parts[i-1].PartNumber {
			return ObjectInfo{}, ErrInvalidPartOrder
		}
	}

	if err := os.MkdirAll(f.tempDir(), 0o700); err != nil {
		return ObjectInfo{}, err
	}
	tmp, err := os.CreateTemp(f.tempDir(), "complete-*")
	if err != nil {
		return ObjectInfo{}, err
	}
	tmpName := tmp.Name()
	defer func() {
		if tmpName != "" {
			_ = os.Remove(tmpName)
		}
	}()

	composite := md5.New()
	var total int64
	for _, part := range parts {
		if part.PartNumber < 1 || part.PartNumber > 10000 {
			_ = tmp.Close()
			return ObjectInfo{}, ErrInvalidPart
		}
		partFile, err := os.Open(f.partPath(bucket, uploadID, part.PartNumber))
		if err != nil {
			_ = tmp.Close()
			if errors.Is(err, os.ErrNotExist) {
				return ObjectInfo{}, ErrInvalidPart
			}
			return ObjectInfo{}, err
		}
		partHash := md5.New()
		n, err := io.Copy(tmp, io.TeeReader(partFile, partHash))
		_ = partFile.Close()
		if err != nil {
			_ = tmp.Close()
			return ObjectInfo{}, err
		}
		sum := partHash.Sum(nil)
		if part.ETag != "" && !strings.EqualFold(stripQuotes(part.ETag), hex.EncodeToString(sum)) {
			_ = tmp.Close()
			return ObjectInfo{}, ErrInvalidPart
		}
		composite.Write(sum)
		total += n
	}
	if err := tmp.Close(); err != nil {
		return ObjectInfo{}, err
	}

	versionID := NullVersionID
	if upload.VersioningEnabled {
		versionID, err = newVersionID()
		if err != nil {
			return ObjectInfo{}, err
		}
	}
	version := fsVersion{
		VersionID:    versionID,
		Size:         total,
		ETag:         hex.EncodeToString(composite.Sum(nil)) + "-" + strconv.Itoa(len(parts)),
		ContentType:  upload.ContentType,
		UserMetadata: upload.UserMetadata,
		ModTime:      time.Now().UTC(),
	}
	if err := f.commitVersion(bucket, object, version, tmpName, versionID == NullVersionID); err != nil {
		return ObjectInfo{}, err
	}
	tmpName = ""
	f.recordChange(ChangePut, bucket, object, version)
	_ = os.RemoveAll(f.uploadDir(bucket, uploadID))
	f.log.Info("[gos3: complete-multipart-upload]", "bucket", bucket, "object", object, "version", versionID, "size", total)
	return version.toInfo(bucket, object), nil
}

func (f *FS) AbortMultipartUpload(ctx context.Context, bucket, object, uploadID string) error {
	if !validBucketName(bucket) {
		return ErrInvalidBucketName
	}
	if !validUploadID(uploadID) {
		return ErrInvalidUploadID
	}
	if _, err := f.readUploadMeta(bucket, uploadID); err != nil {
		return err
	}
	if err := os.RemoveAll(f.uploadDir(bucket, uploadID)); err != nil {
		return err
	}
	f.log.Info("[gos3: abort-multipart-upload]", "bucket", bucket, "object", object, "upload-id", uploadID)
	return nil
}

func (f *FS) ListMultipartUploads(ctx context.Context, bucket string) ([]MultipartInfo, error) {
	if !validBucketName(bucket) {
		return nil, ErrInvalidBucketName
	}
	base := filepath.Join(f.root, multipartDir, bucket)
	entries, err := os.ReadDir(base)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	uploads := make([]MultipartInfo, 0, len(entries))
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		var meta fsUploadMeta
		if err := readJSONFile(filepath.Join(base, e.Name(), "meta.json"), &meta); err != nil {
			continue
		}
		uploads = append(uploads, MultipartInfo{Bucket: bucket, Object: meta.Object, UploadID: meta.UploadID, Initiated: meta.Initiated})
	}
	sort.Slice(uploads, func(i, j int) bool { return uploads[i].Object < uploads[j].Object })
	return uploads, nil
}

func (f *FS) CleanupStaleUploads(ctx context.Context, olderThan time.Duration) (int, error) {
	base := filepath.Join(f.root, multipartDir)
	cutoff := time.Now().Add(-olderThan)
	removed := 0
	err := filepath.WalkDir(base, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil
			}
			return err
		}
		if !d.IsDir() {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		rel, relErr := filepath.Rel(base, path)
		if relErr != nil {
			return relErr
		}
		if len(strings.Split(filepath.ToSlash(rel), "/")) != 2 {
			return nil
		}
		info, infoErr := d.Info()
		if infoErr != nil {
			return infoErr
		}
		if info.ModTime().After(cutoff) {
			return filepath.SkipDir
		}
		if err := os.RemoveAll(path); err != nil {
			return err
		}
		removed++
		f.log.Info("[gos3: cleanup-stale-upload]", "path", path)
		return filepath.SkipDir
	})
	if err != nil {
		return removed, err
	}
	return removed, nil
}

type objectMetaEntry struct {
	key  string
	meta fsMeta
}

func (f *FS) walkMetas(bucket string) ([]objectMetaEntry, error) {
	base := f.bucketMetaDir(bucket)
	var out []objectMetaEntry
	err := filepath.WalkDir(base, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		name := d.Name()
		if strings.HasPrefix(name, ".") || !strings.HasSuffix(name, ".json") {
			return nil
		}
		rel, relErr := filepath.Rel(base, path)
		if relErr != nil {
			return relErr
		}
		var meta fsMeta
		if err := readJSONFile(path, &meta); err != nil {
			return nil
		}
		key := strings.TrimSuffix(filepath.ToSlash(rel), ".json")
		out = append(out, objectMetaEntry{key: key, meta: meta})
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Slice(out, func(i, j int) bool { return out[i].key < out[j].key })
	return out, nil
}

func (f *FS) readUploadMeta(bucket, uploadID string) (fsUploadMeta, error) {
	var meta fsUploadMeta
	if err := readJSONFile(f.uploadMetaPath(bucket, uploadID), &meta); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return fsUploadMeta{}, ErrUploadNotFound
		}
		return fsUploadMeta{}, err
	}
	return meta, nil
}

func (f *FS) readObjectMeta(bucket, object string) (fsMeta, error) {
	var meta fsMeta
	if err := readJSONFile(f.metaPath(bucket, object), &meta); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return fsMeta{}, ErrObjectNotFound
		}
		return fsMeta{}, err
	}
	return meta, nil
}

func (f *FS) writeObjectMeta(bucket, object string, meta fsMeta) error {
	return writeJSONFile(f.metaPath(bucket, object), meta)
}

func (f *FS) dropVersion(bucket, object string, meta fsMeta, versionID string) fsMeta {
	kept := make([]fsVersion, 0, len(meta.Versions))
	for _, version := range meta.Versions {
		if version.VersionID == versionID {
			_ = os.Remove(f.dataPath(bucket, object, version.VersionID))
			continue
		}
		kept = append(kept, version)
	}
	meta.Versions = kept
	return meta
}

func resolveVersion(meta fsMeta, versionID string) (fsVersion, int, bool) {
	if versionID == "" {
		if len(meta.Versions) == 0 {
			return fsVersion{}, -1, false
		}
		return meta.Versions[0], 0, true
	}
	for i, version := range meta.Versions {
		if version.VersionID == versionID {
			return version, i, true
		}
	}
	return fsVersion{}, -1, false
}

func removeVersion(versions []fsVersion, versionID string) []fsVersion {
	out := make([]fsVersion, 0, len(versions))
	for _, version := range versions {
		if version.VersionID == versionID {
			continue
		}
		out = append(out, version)
	}
	return out
}

// recordChange 把一次元数据变更追加到变更日志（供 Catalog 增量对账）。
//
// 失败只记日志不返回错误：变更日志是**加速对账**用的派生数据，
// 丢了它最坏是下一轮对账退回全量扫描，不影响数据正确性。
func (f *FS) recordChange(op ChangeOp, bucket, object string, v fsVersion) {
	if f.changes == nil {
		return
	}
	rec := ChangeRecord{
		Op:        op,
		Bucket:    bucket,
		Key:       object,
		VersionID: v.VersionID,
		ModTime:   v.ModTime.UnixNano(),
		Size:      v.Size,
		ETag:      v.ETag,
	}
	if err := f.changes.Append(rec); err != nil {
		f.log.Warn("[gos3: changelog-append-failed]", "bucket", bucket, "object", object, "error", err.Error())
	}
}

// Changes 返回变更日志（为 nil 表示未启用）。供 Catalog 增量对账使用。
func (f *FS) Changes() *ChangeLog { return f.changes }

// Close 关闭后端持有的变更日志文件句柄。
//
// 不关闭的话，Windows 上文件仍被占用，临时目录清理会失败。
func (f *FS) Close() error {
	if f.changes != nil {
		return f.changes.Close()
	}
	return nil
}

// dropVersionMeta 从元数据中摘掉指定版本，并返回被摘掉的版本。
// 注意：它只改内存中的元数据，不删除任何数据 —— 数据清理由调用方在元数据提交成功后进行，
// 这样「先提交、后删旧」不会出现新旧都不完整的窗口。
func dropVersionMeta(meta fsMeta, versionID string) (fsMeta, []fsVersion) {
	dropped := make([]fsVersion, 0, 1)
	kept := make([]fsVersion, 0, len(meta.Versions))
	for _, version := range meta.Versions {
		if version.VersionID == versionID {
			dropped = append(dropped, version)
			continue
		}
		kept = append(kept, version)
	}
	meta.Versions = kept
	return meta, dropped
}

// assignVersionID 依据 bucket 的版本控制状态分配版本号：
// 开启版本控制时生成随机版本号，否则返回常量 "null"。
func assignVersionID(state string) (string, error) {
	if state == VersioningEnabled {
		return newVersionID()
	}
	return NullVersionID, nil
}

func newVersionID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func newUploadID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func validUploadID(id string) bool {
	if len(id) == 0 || len(id) > 128 {
		return false
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		if (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F') {
			continue
		}
		return false
	}
	return true
}

func stripQuotes(s string) string {
	return strings.Trim(s, "\"")
}

func normalizeMaxKeys(maxKeys int) int {
	if maxKeys <= 0 || maxKeys > 1000 {
		return 1000
	}
	return maxKeys
}

func writeJSONFile(path string, v any) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func readJSONFile(path string, v any) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, v)
}

func validBucketName(bucket string) bool {
	l := len(bucket)
	if l < 3 || l > 63 {
		return false
	}
	if strings.Contains(bucket, "..") {
		return false
	}
	for i := 0; i < l; i++ {
		c := bucket[i]
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '.' || c == '-' {
			continue
		}
		return false
	}
	return isAlnum(bucket[0]) && isAlnum(bucket[l-1])
}

func validObjectName(object string) bool {
	if object == "" || len(object) > 1024 {
		return false
	}
	if strings.HasPrefix(object, "/") || strings.HasSuffix(object, "/") {
		return false
	}
	if strings.ContainsRune(object, 0) || strings.Contains(object, "\\") {
		return false
	}
	for _, seg := range strings.Split(object, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return false
		}
	}
	return true
}

func isAlnum(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
}
