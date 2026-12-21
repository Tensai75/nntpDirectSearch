package nntpDirectSearch

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/Tensai75/nntp"
	"github.com/Tensai75/nntpPool"
)

type deadlineTestPool struct {
	connections chan *nntpPool.NNTPConn
}

func (pool *deadlineTestPool) Conns() (uint32, uint32) { return 0, 1 }
func (pool *deadlineTestPool) MaxConns() uint32        { return 1 }
func (pool *deadlineTestPool) Close()                  {}
func (pool *deadlineTestPool) Get(ctx context.Context) (*nntpPool.NNTPConn, error) {
	select {
	case conn := <-pool.connections:
		return conn, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
func (pool *deadlineTestPool) Put(conn *nntpPool.NNTPConn) { pool.connections <- conn }

func newDeadlineTestPool(t *testing.T, overviewResponse string) (*deadlineTestPool, <-chan struct{}) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	overviewRequested := make(chan struct{}, 1)
	accepted := make(chan net.Conn, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		accepted <- conn
		defer conn.Close()
		fmt.Fprint(conn, "200 ready\r\n")
		reader := bufio.NewReader(conn)
		for {
			command, err := reader.ReadString('\n')
			if err != nil {
				return
			}
			switch {
			case strings.HasPrefix(command, "GROUP "):
				fmt.Fprint(conn, "211 1 1 1 test\r\n")
			case strings.HasPrefix(command, "OVER "):
				fmt.Fprint(conn, overviewResponse)
				overviewRequested <- struct{}{}
			case strings.HasPrefix(command, "QUIT"):
				fmt.Fprint(conn, "205 bye\r\n")
				return
			}
		}
	}()
	conn, err := nntp.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	serverConn := <-accepted
	t.Cleanup(func() { serverConn.Close() })
	pool := &deadlineTestPool{connections: make(chan *nntpPool.NNTPConn, 1)}
	pool.connections <- &nntpPool.NNTPConn{Conn: conn}
	return pool, overviewRequested
}

func TestOverviewReaderDeadlines(t *testing.T) {
	t.Run("timeout", func(t *testing.T) {
		pool, _ := newDeadlineTestPool(t, "224 overview\r\n")
		ctx := context.Background()
		ds := &DirectSearch{pool: pool, group: "test", config: DirectSearchConfig{OverviewTimeout: 1}, messageScanner: &messageScanner{ctx: ctx}}
		conn, err := ds.getConn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		reader, err := conn.OverviewReader(1, 1)
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		ds.overviewReader(conn, reader, 1, 0, 0, nil)
		if elapsed := time.Since(start); elapsed < 800*time.Millisecond || elapsed > 3*time.Second {
			t.Fatalf("read timeout took %v", elapsed)
		}
	})

	t.Run("cancellation", func(t *testing.T) {
		pool, _ := newDeadlineTestPool(t, "224 overview\r\n")
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ds := &DirectSearch{pool: pool, group: "test", config: DirectSearchConfig{OverviewTimeout: 10}, messageScanner: &messageScanner{ctx: ctx}}
		conn, err := ds.getConn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		reader, err := conn.OverviewReader(1, 1)
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{})
		go func() {
			ds.overviewReader(conn, reader, 1, 1, 0, nil)
			close(done)
		}()
		cancel()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("cancellation did not interrupt the overview read")
		}
	})

	t.Run("clears deadline before reuse", func(t *testing.T) {
		pool, _ := newDeadlineTestPool(t, "224 overview\r\n.\r\n")
		ctx := context.Background()
		ds := &DirectSearch{pool: pool, group: "test", config: DirectSearchConfig{OverviewTimeout: 1}, messageScanner: &messageScanner{ctx: ctx}}
		conn, err := ds.getConn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		reader, err := conn.OverviewReader(1, 1)
		if err != nil {
			t.Fatal(err)
		}
		ds.overviewReader(conn, reader, 1, 1, 0, nil)
		time.Sleep(1100 * time.Millisecond)
		conn, err = pool.Get(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, _, err = conn.Group("test"); err != nil {
			t.Fatalf("reused connection retained an expired deadline: %v", err)
		}
	})
}

func TestBoundariesOverviewDeadline(t *testing.T) {
	pool, _ := newDeadlineTestPool(t, "")
	ds := &DirectSearch{
		pool:              pool,
		group:             "test",
		config:            DirectSearchConfig{OverviewTimeout: 1, OverviewRetries: 1},
		boundariesScanner: &boundariesScanner{ctx: context.Background()},
	}
	_, err := ds.boundariesScannerOverview(1, 1)
	if err != ErrAllRequestsTimedOut {
		t.Fatalf("boundariesScannerOverview error = %v, want %v", err, ErrAllRequestsTimedOut)
	}
}

func TestOverviewCommandCancellation(t *testing.T) {
	for _, scanner := range []string{"boundaries", "messages"} {
		t.Run(scanner, func(t *testing.T) {
			pool, requested := newDeadlineTestPool(t, "")
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			ds := &DirectSearch{
				pool:              pool,
				group:             "test",
				config:            DirectSearchConfig{OverviewTimeout: 10, OverviewRetries: 1},
				boundariesScanner: &boundariesScanner{ctx: ctx},
				messageScanner:    &messageScanner{ctx: ctx},
			}
			done := make(chan struct{})
			go func() {
				if scanner == "boundaries" {
					ds.boundariesScannerOverview(1, 1)
				} else {
					ds.overviewScanner(1, 1, 0, nil)
				}
				close(done)
			}()
			select {
			case <-requested:
			case <-time.After(time.Second):
				t.Fatal("overview command was not received")
			}
			cancel()
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("cancellation did not interrupt the overview command")
			}
		})
	}
}

func TestMaybeRestartOverviewScannerDoesNotBlockWhenAllWorkersTimeOutTogether(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	const workers = 4
	ds := &DirectSearch{
		messageScanner: &messageScanner{
			ctx:                    ctx,
			overviewScannerLimiter: make(chan struct{}, workers),
		},
	}

	// Simulate all active overview readers timing out while still holding their
	// limiter slots. Restart scheduling must not block the callers.
	for range workers {
		ds.messageScanner.overviewScannerLimiter <- struct{}{}
	}

	returned := make(chan struct{}, workers)
	for i := range workers {
		go func(offset uint) {
			ds.maybeRestartOverviewScanner(1, 100+offset*10, 200+offset*10, 0, nil)
			returned <- struct{}{}
		}(uint(i))
	}

	deadline := time.After(500 * time.Millisecond)
	for range workers {
		select {
		case <-returned:
		case <-deadline:
			t.Fatal("simultaneous timeout restarts blocked while the limiter was full")
		}
	}

	cancel()
	ds.messageScanner.overviewScannerWG.Wait()
}
