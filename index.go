package nntpDirectSearch

import (
	"encoding/gob"
	"fmt"
	"hash/fnv"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"
)

// The subject index lets later searches in the same group skip article ranges that
// were scanned before and cannot contain the header.
//
// Article numbers are split into fixed blocks. For every block that was read
// completely, a Bloom filter keeps the words of all subjects in it (lowercase runs
// of letters and digits with at least indexMinTokenLength characters). A search
// then only requests the overviews of blocks that are not indexed yet or whose
// filter may contain every word of the header. A filter can report a word that is
// not there (about 1 % of the time; the block is then read as before), but never
// misses one that is.
//
// Article numbers belong to one server, so the caller keeps a separate IndexDir per
// server.

const (
	indexBlockSize      = 20000
	indexMinTokenLength = 5
	// The index only skips blocks when the header has a word at least this long.
	// Short, common words would match nearly every block anyway.
	indexStrongTokenLength = 8
	indexFileVersion       = 1
	indexFileSuffix        = ".subjidx"
	indexFalsePositiveRate = 0.01
	indexSaveInterval      = 30 * time.Second
)

// IndexStats reports how the subject index was used by the last MessageScanner run.
type IndexStats struct {
	Enabled         bool   // An IndexDir is configured.
	Usable          bool   // The header has a word long enough to skip blocks with.
	BlocksTotal     int    // Blocks in the requested range.
	BlocksSkipped   int    // Blocks skipped because their filter rules the header out.
	BlocksAdded     int    // Blocks read completely and added to the index.
	MessagesSkipped uint64 // Messages in the skipped blocks; GetLinesRead does not count them.
}

type indexBlock struct {
	Start   uint64
	Created int64
	K       uint8
	Bits    []uint64
}

func (b *indexBlock) mayContain(hash uint64) bool {
	m := uint64(len(b.Bits)) * 64
	h1, h2 := hash, (hash>>33)|1
	for i := uint64(0); i < uint64(b.K); i++ {
		bit := (h1 + i*h2) % m
		if b.Bits[bit/64]&(1<<(bit%64)) == 0 {
			return false
		}
	}
	return true
}

func (b *indexBlock) mayContainAll(hashes []uint64) bool {
	for _, h := range hashes {
		if !b.mayContain(h) {
			return false
		}
	}
	return true
}

func (b *indexBlock) size() int64 { return int64(len(b.Bits))*8 + 24 }

func newIndexBlock(start uint64, hashes map[uint64]struct{}) *indexBlock {
	n := max(len(hashes), 1)
	m := uint64(math.Ceil(-float64(n) * math.Log(indexFalsePositiveRate) / (math.Ln2 * math.Ln2)))
	m = max((m+63)/64*64, 64)
	k := uint8(max(1, min(16, int(math.Round(float64(m)/float64(n)*math.Ln2)))))
	b := &indexBlock{Start: start, Created: time.Now().Unix(), K: k, Bits: make([]uint64, m/64)}
	for h := range hashes {
		h1, h2 := h, (h>>33)|1
		for i := uint64(0); i < uint64(k); i++ {
			bit := (h1 + i*h2) % m
			b.Bits[bit/64] |= 1 << (bit % 64)
		}
	}
	return b
}

type indexFile struct {
	Version   int
	BlockSize uint64
	Blocks    []*indexBlock
}

// groupIndex is the index of one group, loaded from and saved to one file.
type groupIndex struct {
	mu       sync.Mutex // guards blocks and dirty
	saveMu   sync.Mutex // serializes save, which the periodic saver and the scan's end both call
	path     string
	maxBytes int64
	blocks   map[uint64]*indexBlock
	dirty    bool
}

func indexPath(dir, group string) string {
	safe := strings.Map(func(r rune) rune {
		if unicode.IsLetter(r) || unicode.IsDigit(r) || r == '.' || r == '-' || r == '_' {
			return r
		}
		return '_'
	}, group)
	return filepath.Join(dir, safe+indexFileSuffix)
}

// loadGroupIndex reads the group's index. A missing or unreadable file gives an empty
// index, so a damaged file costs one slow search, never a wrong result. Blocks older
// than maxAge (zero: no limit) are dropped.
func loadGroupIndex(dir, group string, maxBytes int64, maxAge time.Duration, firstArticle uint64) *groupIndex {
	g := &groupIndex{path: indexPath(dir, group), maxBytes: maxBytes, blocks: map[uint64]*indexBlock{}}
	f, err := os.Open(g.path)
	if err != nil {
		return g
	}
	defer f.Close()
	// Mark the file as used, so pruneIndexDir keeps indexes that are only read.
	now := time.Now()
	_ = os.Chtimes(g.path, now, now)
	var file indexFile
	if gob.NewDecoder(f).Decode(&file) != nil || file.Version != indexFileVersion || file.BlockSize != indexBlockSize {
		return g
	}
	for _, b := range file.Blocks {
		// Blocks the server no longer keeps (retention) and expired blocks are dropped.
		expired := maxAge > 0 && now.Sub(time.Unix(b.Created, 0)) > maxAge
		if b.Start+indexBlockSize > firstArticle && len(b.Bits) > 0 && b.K > 0 && !expired {
			g.blocks[b.Start] = b
		} else {
			g.dirty = true
		}
	}
	return g
}

// pruneIndexDir deletes the index files in dir that were not used for longer than
// maxAge, so groups that are never searched again do not keep their index forever.
func pruneIndexDir(dir string, maxAge time.Duration) {
	if maxAge <= 0 {
		return
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !(strings.HasSuffix(name, indexFileSuffix) || strings.HasSuffix(name, indexFileSuffix+".tmp")) {
			continue
		}
		if info, err := e.Info(); err == nil && time.Since(info.ModTime()) > maxAge {
			os.Remove(filepath.Join(dir, name))
		}
	}
}

func (g *groupIndex) get(start uint64) *indexBlock {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.blocks[start]
}

func (g *groupIndex) add(b *indexBlock) {
	g.mu.Lock()
	g.blocks[b.Start] = b
	g.dirty = true
	g.mu.Unlock()
}

// save writes the index atomically. When it is larger than maxBytes, the blocks that
// were added longest ago are dropped first. If two processes save the same group at
// the same time, the file stays intact, but the last writer wins.
func (g *groupIndex) save() (err error) {
	g.saveMu.Lock()
	defer g.saveMu.Unlock()
	g.mu.Lock()
	if !g.dirty {
		g.mu.Unlock()
		return nil
	}
	blocks := make([]*indexBlock, 0, len(g.blocks))
	for _, b := range g.blocks {
		blocks = append(blocks, b)
	}
	g.dirty = false
	g.mu.Unlock()
	defer func() {
		if err != nil { // keep the blocks for the next attempt
			g.mu.Lock()
			g.dirty = true
			g.mu.Unlock()
		}
	}()

	sort.Slice(blocks, func(i, j int) bool { return blocks[i].Created > blocks[j].Created })
	if g.maxBytes > 0 {
		var total int64
		for i, b := range blocks {
			total += b.size()
			if total > g.maxBytes {
				blocks = blocks[:i]
				break
			}
		}
	}
	if err := os.MkdirAll(filepath.Dir(g.path), 0o755); err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(g.path), filepath.Base(g.path)+".*"+".tmp")
	if err != nil {
		return err
	}
	tmp := f.Name()
	err = gob.NewEncoder(f).Encode(indexFile{Version: indexFileVersion, BlockSize: indexBlockSize, Blocks: blocks})
	if err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err == nil {
		err = os.Rename(tmp, g.path)
	}
	if err != nil {
		os.Remove(tmp)
	}
	return err
}

// blockBuilder collects the word hashes of one block while its overview is read.
type blockBuilder struct {
	start   uint64
	mu      sync.Mutex
	hashes  map[uint64]struct{}
	pending atomic.Int32 // overview ranges of this block not finished yet
}

func (b *blockBuilder) addSubject(subject string) {
	b.mu.Lock()
	forEachToken(subject, indexMinTokenLength, func(h uint64) { b.hashes[h] = struct{}{} })
	b.mu.Unlock()
}

// forEachToken calls fn with the hash of every lowercase run of letters and digits
// that has at least minLength characters.
func forEachToken(s string, minLength int, fn func(uint64)) {
	start, runes := -1, 0
	flush := func(end int) {
		if start >= 0 && runes >= minLength {
			h := fnv.New64a()
			h.Write([]byte(strings.ToLower(s[start:end])))
			fn(h.Sum64())
		}
		start, runes = -1, 0
	}
	for i, r := range s {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			if start < 0 {
				start = i
			}
			runes++
		} else {
			flush(i)
		}
	}
	flush(len(s))
}

// headerTokens returns the hashes the index looks up for header, and whether the
// header has a word long enough for skipping blocks to be worthwhile.
//
// The scanner matches the header as a substring, but the index stores whole words.
// Skipping is therefore only exact when the header starts and ends at a word
// boundary of the subject, which holds for the names NZBLNK links carry (for
// example "ExampleUploadNameOne" in `[01/36] - "ExampleUploadNameOne.par2"`).
// A header that begins or ends in the middle of a subject word may be missed in
// blocks the index skips.
func headerTokens(header string) (hashes []uint64, usable bool) {
	seen := map[uint64]struct{}{}
	forEachToken(header, indexMinTokenLength, func(h uint64) {
		if _, ok := seen[h]; !ok {
			seen[h] = struct{}{}
			hashes = append(hashes, h)
		}
	})
	forEachToken(header, indexStrongTokenLength, func(uint64) { usable = true })
	return hashes, usable && len(hashes) > 0
}

// overviewSubject returns the subject field of a raw overview line
// ("number<TAB>subject<TAB>from<TAB>...").
func overviewSubject(line string) string {
	_, rest, ok := strings.Cut(line, "\t")
	if !ok {
		return ""
	}
	subject, _, _ := strings.Cut(rest, "\t")
	return subject
}

// indexPlan is one range the message scanner reads, and the block it completes.
type indexPlan struct {
	first, last uint
	builder     *blockBuilder
}

// planIndexedScan splits [first, last] into the ranges that have to be read and
// counts the messages it can skip. Blocks that lie completely inside the range get a
// builder unless they are indexed already. Blocks near the group's last article are
// never indexed, since new posts may still arrive in them.
func (ds *DirectSearch) planIndexedScan(first, last uint) (plans []indexPlan, stats IndexStats) {
	ms := ds.messageScanner
	stats = IndexStats{Enabled: true, Usable: ms.headerUsable}
	for start := uint64(first) / indexBlockSize * indexBlockSize; start <= uint64(last); start += indexBlockSize {
		end := start + indexBlockSize - 1
		f, l := max(uint64(first), start), min(uint64(last), end)
		stats.BlocksTotal++
		if f != start || l != end || end+indexBlockSize > uint64(ds.groupLastArticle) {
			// Edge of the range or of the group: read it, but don't index it.
			plans = append(plans, ds.chunkPlans(uint(f), uint(l), nil)...)
			continue
		}
		if block := ms.index.get(start); block != nil {
			if ms.headerUsable && !block.mayContainAll(ms.headerHashes) {
				stats.BlocksSkipped++
				stats.MessagesSkipped += end - start + 1
				continue
			}
			plans = append(plans, ds.chunkPlans(uint(f), uint(l), nil)...)
			continue
		}
		builder := &blockBuilder{start: start, hashes: map[uint64]struct{}{}}
		chunks := ds.chunkPlans(uint(f), uint(l), builder)
		builder.pending.Store(int32(len(chunks)))
		plans = append(plans, chunks...)
	}
	return plans, stats
}

// chunkPlans splits a block-sized range into overview requests of the configured step.
func (ds *DirectSearch) chunkPlans(first, last uint, builder *blockBuilder) (plans []indexPlan) {
	for f := first; f <= last; {
		l := min(f+ds.config.Step-1, last)
		plans = append(plans, indexPlan{first: f, last: l, builder: builder})
		f = l + 1
	}
	return plans
}

// overviewRangeDone is called when an overview range was read up to its end.
func (ds *DirectSearch) overviewRangeDone(builder *blockBuilder) {
	if builder == nil || builder.pending.Add(-1) != 0 {
		return
	}
	builder.mu.Lock()
	block := newIndexBlock(builder.start, builder.hashes)
	builder.hashes = nil
	builder.mu.Unlock()
	ds.messageScanner.index.add(block)
	ds.messageScanner.blocksAdded.Add(1)
}

// saveIndexPeriodically keeps finished blocks even if the scan is interrupted.
func (ds *DirectSearch) saveIndexPeriodically(stop <-chan struct{}) {
	ticker := time.NewTicker(indexSaveInterval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			if err := ds.messageScanner.index.save(); err != nil {
				ds.log(fmt.Sprintf("Saving the subject index failed: %v", err))
			}
		}
	}
}

// GetIndexStats returns how the subject index was used by the last MessageScanner run.
// Call it after MessageScanner has returned.
func (ds *DirectSearch) GetIndexStats() IndexStats {
	if ds.messageScanner == nil {
		return IndexStats{}
	}
	stats := ds.messageScanner.indexStats
	stats.BlocksAdded = int(ds.messageScanner.blocksAdded.Load())
	return stats
}
