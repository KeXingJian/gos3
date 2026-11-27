package catalog

import (
	"encoding/binary"
	"errors"
	"hash/fnv"
	"math"
)

// bloomFilter 是标准布隆过滤器：m 位位图 + k 个哈希函数。
//
// 用途：LSM 后端的每个 SSTable 携带一份布隆过滤器，点查时先问过滤器，
// 命中「一定不存在」就直接跳过该文件的磁盘查找，避免打开文件、读块、解码。
// 这条路径优化的正是负查询（key 不存在）——真实负载里负查询占比很高，
// 而 LSM 的负查询本来要穿过 memtable + 多层 SSTable，代价最大。
//
// 误判性质：布隆过滤器只会「假阳性」（说存在但实际不存在），不会假阴性，
// 因此过滤只用于**跳过**，不用于直接返回命中，保证不丢结果。
type bloomFilter struct {
	bits []uint64 // 位图，按 uint64 分块
	m    uint64   // 位数
	k    uint8    // 哈希函数个数
}

// bloomMinBits 是位图的最小位数，避免小集合时位图过小导致误判率失控。
const bloomMinBits = 64

// bloomBitsPerKey 是每个键分配的位数。10 是业界常用取值（k=7 时误判率约 1%）。
const bloomBitsPerKey = 10

// newBloomFilter 按预计插入 n 个键创建过滤器。
func newBloomFilter(n int) *bloomFilter {
	if n < 0 {
		n = 0
	}
	m := uint64(n) * bloomBitsPerKey
	if m < bloomMinBits {
		m = bloomMinBits
	}
	// 最优哈希个数 k = (m/n) * ln2；n=0 时退化为 1。
	k := uint64(1)
	if n > 0 {
		k = uint64(math.Round(float64(m) / float64(n) * math.Ln2))
	}
	if k < 1 {
		k = 1
	}
	if k > 30 {
		k = 30
	}
	return &bloomFilter{
		bits: make([]uint64, (m+63)/64),
		m:    m,
		k:    uint8(k),
	}
}

// hashPair 计算两个独立的 64 位哈希，用于双重哈希（double hashing）派生 k 个位置。
func hashPair(key []byte) (h1, h2 uint64) {
	f := fnv.New64a()
	_, _ = f.Write(key)
	h1 = f.Sum64()
	// 第二次用不同的偏移常量，避免 h1 与 h2 相关。
	g := fnv.New64()
	_, _ = g.Write(key)
	_, _ = g.Write([]byte{0x9e, 0x37, 0x79, 0xb9})
	h2 = g.Sum64()
	if h2 == 0 {
		h2 = 0x9e3779b97f4a7c15
	}
	return h1, h2
}

// add 把一个键加入过滤器。
func (b *bloomFilter) add(key []byte) {
	h1, h2 := hashPair(key)
	for i := uint64(0); i < uint64(b.k); i++ {
		pos := (h1 + i*h2) % b.m
		b.bits[pos/64] |= 1 << (pos % 64)
	}
}

// mayContain 报告键「可能存在」。返回 false 时**一定不存在**。
func (b *bloomFilter) mayContain(key []byte) bool {
	if b == nil || b.m == 0 {
		return true
	}
	h1, h2 := hashPair(key)
	for i := uint64(0); i < uint64(b.k); i++ {
		pos := (h1 + i*h2) % b.m
		if b.bits[pos/64]&(1<<(pos%64)) == 0 {
			return false
		}
	}
	return true
}

// count 返回置位个数（诊断用：接近 m 说明误判率偏高）。
func (b *bloomFilter) count() int {
	n := 0
	for _, w := range b.bits {
		for w != 0 {
			w &= w - 1
			n++
		}
	}
	return n
}

// serialize 序列化过滤器：magic + m + k + 位图。
func (b *bloomFilter) serialize() []byte {
	out := make([]byte, 0, 16+len(b.bits)*8)
	out = append(out, bloomMagic...)
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], b.m)
	out = append(out, buf[:]...)
	out = append(out, b.k)
	for _, w := range b.bits {
		binary.LittleEndian.PutUint64(buf[:], w)
		out = append(out, buf[:]...)
	}
	return out
}

// bloomMagic 是布隆过滤器段的魔数。
var bloomMagic = []byte{'B', 'L', 'M', '1'}

// deserializeBloomFilter 解析序列化后的过滤器。
func deserializeBloomFilter(data []byte) (*bloomFilter, error) {
	if len(data) < len(bloomMagic)+9 {
		return nil, errors.New("catalog: bloom filter truncated")
	}
	for i, c := range bloomMagic {
		if data[i] != c {
			return nil, errors.New("catalog: bloom filter magic mismatch")
		}
	}
	off := len(bloomMagic)
	m := binary.LittleEndian.Uint64(data[off : off+8])
	off += 8
	k := data[off]
	off++
	if m == 0 || m > 1<<32 {
		return nil, errors.New("catalog: bloom filter invalid bit count")
	}
	if k == 0 || k > 30 {
		return nil, errors.New("catalog: bloom filter invalid hash count")
	}
	words := (m + 63) / 64
	need := int(words) * 8
	if len(data)-off < need {
		return nil, errors.New("catalog: bloom filter bits truncated")
	}
	bits := make([]uint64, words)
	for i := range bits {
		bits[i] = binary.LittleEndian.Uint64(data[off : off+8])
		off += 8
	}
	return &bloomFilter{bits: bits, m: m, k: k}, nil
}
