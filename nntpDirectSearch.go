package nntpDirectSearch

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/Tensai75/nntpPool"
)

// DirectSearch manages NNTP group selection, boundary scanning, and message scanning
// using a shared connection pool and cancellable context.
//
// It holds runtime state for the current group and exposes helpers for progress
// reporting and metrics (lines and bytes read).
type DirectSearch struct {
	Log                            chan string // Buffered channel for logging debug messages from internal operations.
	MaxBoundariesScannerIterations uint        // Calculated maximum iterations for the boundaries scanner based on group size and step.
	ctx                            context.Context
	ctxCancel                      context.CancelFunc
	pool                           nntpPool.ConnectionPool
	config                         DirectSearchConfig
	group                          string
	groupFirstArticle              uint
	groupLastArticle               uint
	boundariesScanner              *boundariesScanner
	messageScanner                 *messageScanner
	boundariesScannerRunning       atomic.Bool
	messageScannerRunning          atomic.Bool
}

// DirectSearchConfig holds tunable settings for scanning behavior and retry
// strategies used by DirectSearch.
type DirectSearchConfig struct {
	Connections                uint // Number of concurrent connections to use for scanning.
	Step                       uint // Step size for scanning message ranges.
	OverviewTimeout            uint // Timeout in seconds for overview requests.
	OverviewRetries            uint // Number of retries for overview requests.
	BoundariesScannerStep      uint // Step size for boundaries scanner.
	BoundariesScannerTolerance uint // Tolerance in seconds for boundaries scanner to consider a date close enough to target.
	// IndexDir enables the subject index: one file per group in this directory. Use a
	// dedicated directory per server, since article numbers differ between servers;
	// old index files in it are deleted (see IndexMaxAge). Empty disables the index.
	//
	// The index stores whole subject words. Searches skip blocks only for headers
	// with a word of 8+ characters, and assume the header starts and ends at a word
	// boundary of the subject, as the names in NZBLNK links do. A header that starts
	// or ends in the middle of a subject word can be missed in skipped blocks.
	IndexDir string
	// IndexMaxBytes caps the size of one group's index; older blocks are dropped first.
	// Zero means no limit.
	IndexMaxBytes int64
	// IndexMaxAge drops index blocks older than this, and deletes the index files of
	// groups not searched for this long. Zero means no limit.
	IndexMaxAge time.Duration
}

var (
	// ErrPoolIsNil is returned when a nil connection pool is provided to New.
	ErrPoolIsNil = fmt.Errorf("nntpPool cannot be nil")
	// ErrGroupHasNoArticles indicates the selected group has no usable article range.
	ErrGroupHasNoArticles = fmt.Errorf("selected group has no articles")
	// ErrNoGroupSelected indicates a scan was attempted without selecting a group.
	ErrNoGroupSelected = fmt.Errorf("no group selected")
	// ErrMessageScannerAlreadyRunning indicates a scan is already running on this DirectSearch instance.
	ErrMessageScannerAlreadyRunning = fmt.Errorf("message scanner already running")
	// ErrBoundariesScannerAlreadyRunning indicates a boundaries scan is already running on this DirectSearch instance.
	ErrBoundariesScannerAlreadyRunning = fmt.Errorf("boundaries scanner already running")
	// ErrConnectionsMustBeGreaterThanZero indicates an invalid connection count in config.
	ErrConnectionsMustBeGreaterThanZero = fmt.Errorf("connections must be greater than zero")
	// ErrStepMustBeGreaterThanZero indicates an invalid step size in config.
	ErrStepMustBeGreaterThanZero = fmt.Errorf("step must be greater than zero")
	// ErrOverviewTimeoutMustBeGreaterThanZero indicates an invalid overview timeout in config.
	ErrOverviewTimeoutMustBeGreaterThanZero = fmt.Errorf("overview timeout must be greater than zero")
	// ErrOverviewRetriesMustBeGreaterThanZero indicates an invalid overview retry count in config.
	ErrOverviewRetriesMustBeGreaterThanZero = fmt.Errorf("overview retries must be greater than zero")
	// ErrBoundariesScannerStepMustBeGreaterThanZero indicates an invalid boundaries scanner step size in config.
	ErrBoundariesScannerStepMustBeGreaterThanZero = fmt.Errorf("boundaries scanner step must be greater than zero")
	// ErrBoundariesScannerToleranceMustBeGreaterThanZero indicates an invalid boundaries scanner tolerance in config.
	ErrBoundariesScannerToleranceMustBeGreaterThanZero = fmt.Errorf("boundaries scanner tolerance must be greater than zero")
)

// New creates a DirectSearch instance using the provided connection pool and
// context. If ctx is nil, context.Background is used.
// The pool is validated by acquiring and returning a test connection.
// It returns an error if the pool is nil or if there is an issue acquiring a connection.
func New(pool nntpPool.ConnectionPool, ctx context.Context) (*DirectSearch, error) {
	if pool == nil {
		return nil, ErrPoolIsNil
	}
	conn, err := pool.Get(ctx)
	if err != nil {
		return nil, err
	}
	pool.Put(conn)
	if ctx == nil {
		ctx = context.Background()
	}
	directsearchCtx, directsearchCtxCancel := context.WithCancel(ctx)
	return &DirectSearch{
		Log:       make(chan string, 100),
		pool:      pool,
		ctx:       directsearchCtx,
		ctxCancel: directsearchCtxCancel,
		config: DirectSearchConfig{
			Connections:                20,
			Step:                       20000,
			OverviewTimeout:            5,
			OverviewRetries:            3,
			BoundariesScannerStep:      1000,
			BoundariesScannerTolerance: 15,
		},
	}, nil
}

// SetConfig validates and applies the DirectSearchConfig.
// It returns an error when any required field is zero.
func (ds *DirectSearch) SetConfig(config DirectSearchConfig) error {
	if config.Connections == 0 {
		return ErrConnectionsMustBeGreaterThanZero
	}
	if config.Step == 0 {
		return ErrStepMustBeGreaterThanZero
	}
	if config.OverviewTimeout == 0 {
		return ErrOverviewTimeoutMustBeGreaterThanZero
	}
	if config.OverviewRetries == 0 {
		return ErrOverviewRetriesMustBeGreaterThanZero
	}
	if config.BoundariesScannerStep == 0 {
		return ErrBoundariesScannerStepMustBeGreaterThanZero
	}
	if config.BoundariesScannerTolerance == 0 {
		return ErrBoundariesScannerToleranceMustBeGreaterThanZero
	}
	ds.config = config
	return nil
}

// GetConfig returns the current DirectSearchConfig.
func (ds *DirectSearch) GetConfig() DirectSearchConfig {
	return ds.config
}

// SwitchToGroup selects a new NNTP group and caches its first and last article
// numbers for subsequent scans. It also calculates the maximum iterations
// for the boundaries scanner based on the group size and configured step.
// It returns an error if the group has no articles or if there is an issue
// retrieving group information from the server.
func (ds *DirectSearch) SwitchToGroup(group string) error {
	conn, err := ds.pool.Get(ds.ctx)
	if err != nil {
		return err
	}
	defer ds.pool.Put(conn)

	_, first, last, err := conn.Group(group)
	if err != nil {
		return err
	}

	if first >= last {
		return ErrGroupHasNoArticles
	}

	ds.group = group
	ds.groupFirstArticle = uint(first)
	ds.groupLastArticle = uint(last)
	ds.MaxBoundariesScannerIterations = ds.calcMaxBoundariesScannerIterations()

	return nil
}

// GetLinesRead returns the total number of overview lines processed by the
// active message scanner.
func (ds *DirectSearch) GetLinesRead() uint64 {
	if ds.messageScanner == nil {
		return 0
	}
	return ds.messageScanner.messagesRead.Load()
}

// GetBytesRead returns the total number of bytes read by the active message
// scanner.
func (ds *DirectSearch) GetBytesRead() uint64 {
	if ds.messageScanner == nil {
		return 0
	}
	return ds.messageScanner.bytesRead.Load()
}
