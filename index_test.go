package nntpDirectSearch

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Tensai75/nntp"
	"github.com/Tensai75/nntpPool"
)

// fakeGroupServer serves a group with articles first..last. Articles
// targetFirst..targetLast belong to one post whose subject contains targetName;
// all others carry filler subjects. It records every OVER range it serves.
type fakeGroupServer struct {
	first, last             uint
	targetFirst, targetLast uint
	targetName              string
	mu                      sync.Mutex
	requests                []string
}

func (s *fakeGroupServer) subject(n uint) string {
	if n >= s.targetFirst && n <= s.targetLast {
		total := s.targetLast - s.targetFirst + 1
		return fmt.Sprintf(`%s [1/1] - "%s.mkv" yEnc (%d/%d)`, s.targetName, s.targetName, n-s.targetFirst+1, total)
	}
	file := n / 500
	return fmt.Sprintf(`Filler upload [1/1] - "filler%07dpart.bin" yEnc (%d/500)`, file, n%500+1)
}

func (s *fakeGroupServer) serve(conn net.Conn) {
	defer conn.Close()
	fmt.Fprint(conn, "200 ready\r\n")
	reader := bufio.NewReader(conn)
	writer := bufio.NewWriter(conn)
	for {
		command, err := reader.ReadString('\n')
		if err != nil {
			return
		}
		command = strings.TrimSpace(command)
		switch {
		case strings.HasPrefix(command, "GROUP "):
			fmt.Fprintf(writer, "211 %d %d %d test.group\r\n", s.last-s.first+1, s.first, s.last)
		case strings.HasPrefix(command, "OVER "):
			var from, to uint
			fmt.Sscanf(strings.TrimPrefix(command, "OVER "), "%d-%d", &from, &to)
			s.mu.Lock()
			s.requests = append(s.requests, fmt.Sprintf("%d-%d", from, to))
			s.mu.Unlock()
			fmt.Fprint(writer, "224 overview follows\r\n")
			for n := max(from, s.first); n <= min(to, s.last); n++ {
				fmt.Fprintf(writer, "%d\t%s\tposter@example.com\tMon, 12 May 2025 10:00:00 +0000\t<%d@example.com>\t\t700000\t5000\r\n", n, s.subject(n), n)
			}
			fmt.Fprint(writer, ".\r\n")
		case strings.HasPrefix(command, "QUIT"):
			fmt.Fprint(writer, "205 bye\r\n")
			writer.Flush()
			return
		}
		writer.Flush()
	}
}

func (s *fakeGroupServer) takeRequests() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.requests
	s.requests = nil
	return r
}

type multiConnPool struct{ connections chan *nntpPool.NNTPConn }

func (p *multiConnPool) Conns() (uint32, uint32) { return 0, uint32(cap(p.connections)) }
func (p *multiConnPool) MaxConns() uint32        { return uint32(cap(p.connections)) }
func (p *multiConnPool) Close()                  {}
func (p *multiConnPool) Get(ctx context.Context) (*nntpPool.NNTPConn, error) {
	select {
	case c := <-p.connections:
		return c, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
func (p *multiConnPool) Put(c *nntpPool.NNTPConn) { p.connections <- c }

func newFakeGroup(t *testing.T, server *fakeGroupServer, connections int) *multiConnPool {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go server.serve(conn)
		}
	}()
	pool := &multiConnPool{connections: make(chan *nntpPool.NNTPConn, connections)}
	for range connections {
		conn, err := nntp.Dial("tcp", listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		pool.connections <- &nntpPool.NNTPConn{Conn: conn}
	}
	return pool
}

func scanWithIndex(t *testing.T, pool nntpPool.ConnectionPool, dir, header string, first, last uint) (int, IndexStats, uint64) {
	return scanWithIndexStep(t, pool, dir, header, first, last, 20000)
}

func scanWithIndexStep(t *testing.T, pool nntpPool.ConnectionPool, dir, header string, first, last, step uint) (int, IndexStats, uint64) {
	t.Helper()
	ds, err := New(pool, context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := ds.SetConfig(DirectSearchConfig{
		Connections: 3, Step: step, OverviewTimeout: 5, OverviewRetries: 2,
		BoundariesScannerStep: 1000, BoundariesScannerTolerance: 15, IndexDir: dir,
	}); err != nil {
		t.Fatal(err)
	}
	if err := ds.SwitchToGroup("test.group"); err != nil {
		t.Fatal(err)
	}
	var progress uint64
	var progressMu sync.Mutex
	results, err := ds.MessageScanner(header, first, last, func() {
		progressMu.Lock()
		progress++
		progressMu.Unlock()
	})
	if err != nil {
		t.Fatal(err)
	}
	segments := 0
	for _, nzb := range results {
		for _, file := range nzb.Files {
			segments += len(file.Segments)
		}
	}
	return segments, ds.GetIndexStats(), progress
}

func TestSubjectIndexSkipsBlocksOnLaterSearches(t *testing.T) {
	server := &fakeGroupServer{first: 1, last: 200000, targetFirst: 65000, targetLast: 65010, targetName: "ExampleUploadNameOne"}
	pool := newFakeGroup(t, server, 3)
	dir := t.TempDir()

	// First search: everything is read and the five full blocks get indexed.
	segments, stats, progress := scanWithIndex(t, pool, dir, server.targetName, 20000, 119999)
	if segments != 11 {
		t.Fatalf("first search found %d segments, want 11", segments)
	}
	if stats.BlocksAdded != 5 || stats.BlocksSkipped != 0 {
		t.Fatalf("first search stats = %+v, want 5 added, 0 skipped", stats)
	}
	if progress != 100000 {
		t.Fatalf("first search progress = %d, want 100000", progress)
	}
	server.takeRequests()

	// Second search for the same post: only the block holding it is read again.
	segments, stats, progress = scanWithIndex(t, pool, dir, server.targetName, 20000, 119999)
	if segments != 11 {
		t.Fatalf("second search found %d segments, want 11", segments)
	}
	if stats.BlocksSkipped != 4 {
		t.Fatalf("second search skipped %d blocks, want 4 (%+v)", stats.BlocksSkipped, stats)
	}
	if got := server.takeRequests(); len(got) != 1 || got[0] != "60000-79999" {
		t.Fatalf("second search requested %v, want only 60000-79999", got)
	}
	if progress != 100000 {
		t.Fatalf("second search progress = %d, want 100000 so the bar still completes", progress)
	}

	// A header that is in no indexed block needs no overview at all.
	segments, stats, _ = scanWithIndex(t, pool, dir, "NotUploadedAnywhere42", 20000, 119999)
	if segments != 0 || stats.BlocksSkipped != 5 {
		t.Fatalf("missing header: %d segments, stats %+v; want 0 segments, 5 skipped", segments, stats)
	}
	if got := server.takeRequests(); len(got) != 0 {
		t.Fatalf("missing header requested %v, want nothing", got)
	}

	// A shifted window reuses the overlapping blocks and reads only the new ones.
	segments, stats, _ = scanWithIndex(t, pool, dir, server.targetName, 40000, 120000)
	if segments != 11 {
		t.Fatalf("shifted window found %d segments, want 11", segments)
	}
	got := server.takeRequests()
	want := map[string]bool{"60000-79999": true, "120000-120000": true}
	if len(got) != len(want) {
		t.Fatalf("shifted window requested %v, want %v", got, want)
	}
	for _, r := range got {
		if !want[r] {
			t.Fatalf("shifted window requested %v, want %v", got, want)
		}
	}
}

func TestSubjectIndexIgnoresWeakHeaders(t *testing.T) {
	server := &fakeGroupServer{first: 1, last: 100000, targetFirst: 25000, targetLast: 25004, targetName: "Movie"}
	pool := newFakeGroup(t, server, 2)
	dir := t.TempDir()
	scanWithIndex(t, pool, dir, "Movie", 20000, 59999)
	server.takeRequests()
	// "Movie" is too short to rule blocks out safely, so every block is read again.
	_, stats, _ := scanWithIndex(t, pool, dir, "Movie", 20000, 59999)
	if stats.Usable || stats.BlocksSkipped != 0 {
		t.Fatalf("weak header stats = %+v, want unusable and nothing skipped", stats)
	}
	if got := server.takeRequests(); len(got) != 2 {
		t.Fatalf("weak header requested %v, want both blocks", got)
	}
}

func TestForEachToken(t *testing.T) {
	var got []uint64
	forEachToken(`[01/36] - "ExampleUploadNameOne.par2" yEnc (1/1)`, indexMinTokenLength, func(h uint64) { got = append(got, h) })
	want, _ := headerTokens("exampleuploadnameone")
	if len(got) != 1 || got[0] != want[0] {
		t.Fatalf("tokens = %v, want only the obfuscated name %v", got, want)
	}
}

func TestSubjectIndexWithOtherSteps(t *testing.T) {
	for _, step := range []uint{7000, 50000} {
		t.Run(fmt.Sprint(step), func(t *testing.T) {
			server := &fakeGroupServer{first: 1, last: 200000, targetFirst: 65000, targetLast: 65010, targetName: "ExampleUploadNameOne"}
			pool := newFakeGroup(t, server, 3)
			dir := t.TempDir()
			if n, stats, _ := scanWithIndexStep(t, pool, dir, server.targetName, 20000, 119999, step); n != 11 || stats.BlocksAdded != 5 {
				t.Fatalf("first search: %d segments, %+v", n, stats)
			}
			server.takeRequests()
			n, stats, progress := scanWithIndexStep(t, pool, dir, server.targetName, 20000, 119999, step)
			if n != 11 || stats.BlocksSkipped != 4 || progress != 100000 {
				t.Fatalf("second search: %d segments, progress %d, %+v", n, progress, stats)
			}
			for _, r := range server.takeRequests() {
				var f, l uint
				fmt.Sscanf(r, "%d-%d", &f, &l)
				if f < 60000 || l > 79999 {
					t.Fatalf("second search read %s outside the block with the post", r)
				}
			}
		})
	}
}

func TestBlockIsIndexedOnlyWhenAllRangesFinished(t *testing.T) {
	ds := &DirectSearch{messageScanner: &messageScanner{index: &groupIndex{blocks: map[uint64]*indexBlock{}}}}
	builder := &blockBuilder{start: 0, hashes: map[uint64]struct{}{}}
	builder.pending.Store(2)
	builder.addSubject("SomeObfuscatedName")
	ds.overviewRangeDone(builder)
	if ds.messageScanner.index.get(0) != nil {
		t.Fatal("block was indexed with one of two ranges still missing")
	}
	ds.overviewRangeDone(builder)
	if ds.messageScanner.index.get(0) == nil {
		t.Fatal("block was not indexed after both ranges finished")
	}
}

// Headers and subjects shaped like those of NZBLNK links. The index assumes the
// header starts and ends at a word boundary of the subject, as these do.
func TestLinkHeadersMatchTheirSubjects(t *testing.T) {
	cases := map[string]string{
		"ExampleUploadNameOne":   `[01/36] - "ExampleUploadNameOne.par2" yEnc (1/1) 100000`,
		"ExampleUploadNameTwo":   `[01/34] - "ExampleUploadNameTwo.part01.rar" yEnc (1/1200)`,
		"ExampleUploadNameThree": `[1/10] "ExampleUploadNameThree.par2" (1/1)`,
	}
	for header, subject := range cases {
		hashes, usable := headerTokens(header)
		set := map[uint64]struct{}{}
		forEachToken(subject, indexMinTokenLength, func(h uint64) { set[h] = struct{}{} })
		if !usable || !newIndexBlock(0, set).mayContainAll(hashes) {
			t.Errorf("%q: usable=%v, but the block built from its subject rules it out", header, usable)
		}
	}
	for _, header := range []string{"test", "Some.Movie.Title.2160p"} {
		if _, usable := headerTokens(header); usable {
			t.Errorf("%q has no word of 8+ characters and must not skip blocks", header)
		}
	}
}

func TestIndexExpiresOldBlocksAndUnusedGroups(t *testing.T) {
	dir := t.TempDir()
	fresh := newIndexBlock(indexBlockSize, map[uint64]struct{}{1: {}})
	old := newIndexBlock(0, map[uint64]struct{}{1: {}})
	old.Created = time.Now().Add(-40 * 24 * time.Hour).Unix()
	g := &groupIndex{path: indexPath(dir, "a.b.c"), blocks: map[uint64]*indexBlock{0: old, indexBlockSize: fresh}, dirty: true}
	if err := g.save(); err != nil {
		t.Fatal(err)
	}
	loaded := loadGroupIndex(dir, "a.b.c", 0, 30*24*time.Hour, 0)
	if loaded.get(0) != nil || loaded.get(indexBlockSize) == nil || !loaded.dirty {
		t.Fatalf("expected the 40-day-old block dropped and the fresh one kept")
	}

	unused := indexPath(dir, "never.again")
	if err := os.WriteFile(unused, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	long := time.Now().Add(-31 * 24 * time.Hour)
	os.Chtimes(unused, long, long)
	other := filepath.Join(dir, "keep.txt")
	os.WriteFile(other, []byte("x"), 0o644)
	os.Chtimes(other, long, long)
	pruneIndexDir(dir, 30*24*time.Hour)
	if _, err := os.Stat(unused); !os.IsNotExist(err) {
		t.Fatal("index of a group unused for 31 days was not deleted")
	}
	if _, err := os.Stat(indexPath(dir, "a.b.c")); err != nil {
		t.Fatal("index used just now was deleted")
	}
	if _, err := os.Stat(other); err != nil {
		t.Fatal("a file that is no index was deleted")
	}
}

func TestBlocksNearTheGroupEndAreNotIndexed(t *testing.T) {
	// New posts may still arrive close to the last article, so those blocks stay unindexed.
	server := &fakeGroupServer{first: 1, last: 70000, targetFirst: 25000, targetLast: 25004, targetName: "ExampleUploadNameOne"}
	pool := newFakeGroup(t, server, 2)
	_, stats, _ := scanWithIndex(t, pool, t.TempDir(), server.targetName, 20000, 69999)
	if stats.BlocksAdded != 1 {
		t.Fatalf("added %d blocks, want only 20000-39999 (%+v)", stats.BlocksAdded, stats)
	}
}

func TestDamagedOrOldIndexFilesLoadEmpty(t *testing.T) {
	dir := t.TempDir()
	path := indexPath(dir, "a.b.c")
	os.WriteFile(path, []byte("not a gob file"), 0o644)
	if g := loadGroupIndex(dir, "a.b.c", 0, 0, 0); len(g.blocks) != 0 {
		t.Fatal("damaged file gave blocks")
	}
	g := &groupIndex{path: path, blocks: map[uint64]*indexBlock{0: newIndexBlock(0, map[uint64]struct{}{1: {}})}, dirty: true}
	if err := g.save(); err != nil {
		t.Fatal(err)
	}
	if g := loadGroupIndex(dir, "a.b.c", 0, 0, 0); len(g.blocks) != 1 {
		t.Fatal("saved block was not loaded")
	}
	matches, _ := filepath.Glob(filepath.Join(dir, "*.tmp"))
	if len(matches) != 0 {
		t.Fatalf("temporary files left behind: %v", matches)
	}
}

func TestIndexSizeCapDropsOldestBlocks(t *testing.T) {
	dir := t.TempDir()
	blocks := map[uint64]*indexBlock{}
	for i := uint64(0); i < 10; i++ {
		b := newIndexBlock(i*indexBlockSize, map[uint64]struct{}{i: {}})
		b.Created = time.Now().Add(time.Duration(i) * time.Minute).Unix()
		blocks[b.Start] = b
	}
	limit := 3 * blocks[0].size()
	g := &groupIndex{path: indexPath(dir, "a.b.c"), maxBytes: limit, blocks: blocks, dirty: true}
	if err := g.save(); err != nil {
		t.Fatal(err)
	}
	loaded := loadGroupIndex(dir, "a.b.c", 0, 0, 0)
	if len(loaded.blocks) != 3 || loaded.get(9*indexBlockSize) == nil || loaded.get(0) != nil {
		t.Fatalf("kept %d blocks, want the 3 newest", len(loaded.blocks))
	}
}
