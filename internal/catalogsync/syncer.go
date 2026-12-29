// Package catalogsync 在集群节点之间同步 Catalog 索引事件。
//
// 集群模式下对象 sidecar 元数据通过 writeMetaAll 写到所有节点的磁盘，
// 因此每个节点都拥有完整命名空间；Catalog 索引是旁挂派生数据，必须同步
// 写到所有节点，否则其他节点查询会看不到本节点写入的对象版本。
//
// 与 IAM 的最终一致复制不同，Catalog 索引复制是**写事务的一部分**：
// 任意 peer 复制失败都会把错误返回给写路径，由写请求按事务失败处理
// （sidecar 已写到所有节点，索引不能只在本地落一条）。
package catalogsync

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/kxj/gos3/internal/catalog"
	"github.com/kxj/gos3/internal/peer"
	"google.golang.org/grpc"
)

const (
	// rpcTimeout 是单个 peer 复制 RPC 的超时。写路径同步等待所有 peer，
	// 不能让慢节点无限拖住事务。
	rpcTimeout = 3 * time.Second
)

// Syncer 把本地产生的 Catalog 事件同步复制到集群其他节点。
type Syncer struct {
	peers *peer.Manager
	log   *slog.Logger
}

// New 创建 Catalog 事件复制器。
func New(peers *peer.Manager, log *slog.Logger) *Syncer {
	if log == nil {
		log = slog.Default()
	}
	return &Syncer{peers: peers, log: log}
}

// Replicate 把一条事件同步推送给所有 peer。
// 所有 peer 都成功应用后返回 nil；任意 peer 失败都返回错误（事务失败）。
func (s *Syncer) Replicate(ctx context.Context, ev catalog.Event) error {
	if s.peers == nil {
		return nil
	}
	data, err := json.Marshal(ev)
	if err != nil {
		return fmt.Errorf("catalogsync: encode event: %w", err)
	}
	states := s.peers.States()
	if len(states) == 0 {
		return nil
	}

	// 写路径在对象落盘之后执行，即使客户端断开也应尽量完成复制，
	// 因此脱钩调用方 ctx 的取消，只保留每个 RPC 自己的超时。
	base := context.WithoutCancel(ctx)
	errs := make([]error, len(states))
	var wg sync.WaitGroup
	for i, st := range states {
		if !st.Online {
			errs[i] = fmt.Errorf("peer offline")
			continue
		}
		conn, ok := s.peers.Conn(st.Addr)
		if !ok {
			errs[i] = fmt.Errorf("peer not connected")
			continue
		}
		wg.Add(1)
		go func(i int, addr string, conn *grpc.ClientConn) {
			defer wg.Done()
			cctx, cancel := context.WithTimeout(base, rpcTimeout)
			defer cancel()
			_, err := peer.NewPeerServiceClient(conn).ApplyCatalog(cctx, &peer.CatalogRequest{Event: data})
			if err != nil {
				s.log.Warn("[gos3: catalog-push-failed]", "peer", addr, "error", err.Error())
				errs[i] = err
			}
		}(i, st.Addr, conn)
	}
	wg.Wait()

	failed := make([]string, 0, len(states))
	for i, e := range errs {
		if e != nil {
			failed = append(failed, fmt.Sprintf("%s: %v", states[i].Addr, e))
		}
	}
	if len(failed) > 0 {
		return fmt.Errorf("catalogsync: sync failed: %s", strings.Join(failed, "; "))
	}
	return nil
}
