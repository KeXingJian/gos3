package catalog

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
)

const (
	manifestFileName = "MANIFEST"
	// schemaVersion=3：MANIFEST 增加 Files 字段，记录后端已持久化的文件清单
	// （LSM 的 SSTable 集合 / B+ 树的页文件）。恢复时按清单加载，
	// 而不是扫描目录——目录里可能有上一次重建遗留的孤儿文件。
	//
	// schemaVersion=2 曾修正「重建时按旧版本先 emit 分配 Seq」的 Seq 顺序问题。
	// 旧版本 manifest 会被判定为不兼容并触发全量重建。
	schemaVersion = 3
)

// manifest 是目录下的唯一指针：记录当前 gen、已持久化 seq、快照与后端文件信息。
//
// SnapshotMaxSeq/Docs 仅作状态展示；恢复时以快照 footer 为准。
type manifest struct {
	SchemaVersion  int    `json:"schemaVersion"`
	Gen            uint64 `json:"gen"`
	AppliedSeq     uint64 `json:"appliedSeq"`
	SnapshotFile   string `json:"snapshotFile,omitempty"`
	SnapshotDocs   int    `json:"snapshotDocs,omitempty"`
	SnapshotMaxSeq uint64 `json:"snapshotMaxSeq,omitempty"`
	// Engine 是写入该 manifest 的后端类型（lsm / btree）。
	// 恢复时若与当前配置不一致，说明目录被另一种引擎写过 → 触发全量重建。
	Engine string `json:"engine,omitempty"`
	// Files 是后端已持久化的文件清单（相对目录名）。
	// LSM：SSTable 文件列表；B+ 树：页文件名。
	Files []string `json:"files,omitempty"`
	// Reconcile 是增量对账状态：已对账到的变更日志 seq 与上次全量校验时间。
	//
	// 持久化后，重启不会重复扫描已处理过的增量。
	Reconcile *reconcileState `json:"reconcile,omitempty"`
}

func manifestPath(dir string) string {
	return filepath.Join(dir, manifestFileName)
}

// readManifest 读取 manifest；不存在返回 (nil, nil)；损坏返回错误。
func readManifest(dir string) (*manifest, error) {
	data, err := os.ReadFile(manifestPath(dir))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	var m manifest
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, err
	}
	if m.SchemaVersion != schemaVersion {
		return nil, errors.New("manifest: unsupported schema version")
	}
	return &m, nil
}

// writeManifest 原子写 manifest（tmp + rename）。
func writeManifest(dir string, m *manifest) error {
	m.SchemaVersion = schemaVersion
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	path := manifestPath(dir)
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}
