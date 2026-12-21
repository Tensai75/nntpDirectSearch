package nntpDirectSearch

import (
	"bufio"
	"context"
	"fmt"
	"html"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Tensai75/nntp"
	"github.com/Tensai75/nntpPool"
	"github.com/Tensai75/nzbparser"
	"github.com/Tensai75/subjectparser"
)

// messageScanner holds state for concurrent overview and line scanning.
type messageScanner struct {
	header                 string
	headerLower            string
	ctx                    context.Context
	ctxCancel              context.CancelFunc
	firstMessage           uint
	lastMessage            uint
	overviewScannerWG      sync.WaitGroup
	overviewScannerLimiter chan struct{}
	linesScannerWG         sync.WaitGroup
	linesScannerChannel    chan string
	iterationNotifier      *callbackNotifier
	results                map[string]map[string]nzbparser.NzbFile
	resultsMutex           sync.Mutex
	lastError              atomic.Value
	reportErrorOnce        sync.Once
	messagesRead           atomic.Uint64
	bytesRead              atomic.Uint64
	index                  *groupIndex
	headerHashes           []uint64
	headerUsable           bool
	indexStats             IndexStats
	blocksAdded            atomic.Int32
}

var (
	// ErrInvalidMessageRange indicates the provided message range is invalid.
	ErrInvalidMessageRange = fmt.Errorf("invalid message range")
	// ErrMessageScannerCancelled indicates the message scan was cancelled via context.
	ErrMessageScannerCancelled = fmt.Errorf("message scanner cancelled")
	// ErrOverviewReaderFailed indicates the overview reader exceeded retry limits.
	ErrOverviewReaderFailed = func(retries, first, last uint) error {
		return fmt.Errorf("overview reader failed after %d retries for range %d-%d", retries, first, last)
	}
	// ErrRetrievingMessageOverview wraps errors encountered while requesting overviews.
	ErrRetrievingMessageOverview = func(first, last uint, err error) error {
		return fmt.Errorf("retrieving message overview failed for range %d-%d: %v", first, last, err)
	}
)

// MessageScanner scans message overviews for a header substring and builds NZB
// results from matching subjects.
// The optional iterationFunc is invoked as messages are processed and can be
// used for progress reporting.
// It returns an error if no group is selected, if the message range is invalid, if
// no messages are found, or if there is an issue with NNTP requests.
func (ds *DirectSearch) MessageScanner(header string, firstMessage, lastMessage uint, iterationFunc func()) ([]*nzbparser.Nzb, error) {
	if ds.group == "" {
		return nil, ErrNoGroupSelected
	}
	if firstMessage == 0 || lastMessage == 0 || firstMessage > lastMessage {
		return nil, ErrInvalidMessageRange
	}
	if !ds.messageScannerRunning.CompareAndSwap(false, true) {
		return nil, ErrMessageScannerAlreadyRunning
	}
	defer ds.messageScannerRunning.Store(false)

	if iterationFunc == nil {
		iterationFunc = func() {}
	}

	messageScannerCtx, messageScannerCtxCancel := context.WithCancel(ds.ctx)
	ds.messageScanner = &messageScanner{
		header:                 header,
		headerLower:            strings.ToLower(header),
		ctx:                    messageScannerCtx,
		ctxCancel:              messageScannerCtxCancel,
		firstMessage:           firstMessage,
		lastMessage:            lastMessage,
		overviewScannerLimiter: make(chan struct{}, 2*ds.config.Connections),
		linesScannerChannel:    make(chan string, 10000),
		results:                make(map[string]map[string]nzbparser.NzbFile),
	}
	ds.messageScanner.iterationNotifier = newCallbackNotifier(messageScannerCtx, iterationFunc)

	// plan the overview ranges, skipping blocks the subject index rules out
	var plans []indexPlan
	if ds.config.IndexDir != "" {
		ms := ds.messageScanner
		pruneIndexDir(ds.config.IndexDir, ds.config.IndexMaxAge)
		ms.index = loadGroupIndex(ds.config.IndexDir, ds.group, ds.config.IndexMaxBytes, ds.config.IndexMaxAge, uint64(ds.groupFirstArticle))
		ms.headerHashes, ms.headerUsable = headerTokens(header)
		plans, ms.indexStats = ds.planIndexedScan(firstMessage, lastMessage)
		ds.log(fmt.Sprintf("Subject index: %d of %d blocks skipped", ms.indexStats.BlocksSkipped, ms.indexStats.BlocksTotal))
		ms.iterationNotifier.EnqueueN(ms.indexStats.MessagesSkipped)
		stopSaving := make(chan struct{})
		var saver sync.WaitGroup
		saver.Go(func() { ds.saveIndexPeriodically(stopSaving) })
		defer func() {
			close(stopSaving)
			saver.Wait()
			if err := ms.index.save(); err != nil {
				ds.log(fmt.Sprintf("Saving the subject index failed: %v", err))
			}
		}()
	} else {
		plans = ds.chunkPlans(firstMessage, lastMessage, nil)
	}

	// start line scanners
	ds.log("Starting line scanners")
	for range 5 {
		ds.messageScanner.linesScannerWG.Go(func() {
			ds.lineScanner()
		})
	}

	// start overview scanners
	ds.log("Starting message overview scanners")
	for _, plan := range plans {
		select {
		case <-ds.messageScanner.ctx.Done():
			return nil, ErrMessageScannerCancelled
		case ds.messageScanner.overviewScannerLimiter <- struct{}{}:
			ds.messageScanner.overviewScannerWG.Go(func() {
				defer func() { <-ds.messageScanner.overviewScannerLimiter }()
				ds.overviewScanner(plan.first, plan.last, 0, plan.builder)
			})
		}
	}

	// Wait for all overview scanners to complete
	ds.messageScanner.overviewScannerWG.Wait()
	ds.log("All message overview scanner completed")
	close(ds.messageScanner.linesScannerChannel)

	// Wait for all line scanners to complete
	ds.messageScanner.linesScannerWG.Wait()
	ds.log("All line scanners completed")
	ds.messageScanner.iterationNotifier.Stop()

	// Check for errors
	err := ds.messageScanner.lastError.Load()
	if err != nil {
		return nil, err.(error)
	}

	// Collect results
	var nzbFiles []*nzbparser.Nzb
	for _, hit := range ds.messageScanner.results {
		var nzb = &nzbparser.Nzb{}
		for _, files := range hit {
			nzb.Files = append(nzb.Files, files)
		}
		nzbparser.MakeUnique(nzb)
		nzbparser.ScanNzbFile(nzb)
		sort.Sort(nzb.Files)
		for id := range nzb.Files {
			sort.Sort(nzb.Files[id].Segments)
		}
		nzbFiles = append(nzbFiles, nzb)
	}

	return nzbFiles, nil
}

// overviewScanner acquires an overview reader for a message range.
func (ds *DirectSearch) overviewScanner(first, last, restart uint, builder *blockBuilder) {
	if restart > ds.config.OverviewRetries {
		ds.reportMessageScannerError(ErrOverviewReaderFailed(ds.config.OverviewRetries, first, last))
		return
	}
	var conn *nntpPool.NNTPConn
	var reader *bufio.Reader
	var lastErr error
	for range ds.config.OverviewRetries {
		c, e := ds.getConn(ds.messageScanner.ctx)
		if e != nil {
			lastErr = e
			continue
		}
		select {
		case <-ds.messageScanner.ctx.Done():
			c.SetDeadline(time.Now())
			c.Close()
			ds.pool.Put(c)
			return
		default:
		}
		stop := interruptOnCancel(ds.messageScanner.ctx, c)
		r, e := c.OverviewReader(int(first), int(last))
		stop()
		if e != nil {
			lastErr = e
			c.SetDeadline(time.Now())
			c.Close()
			ds.pool.Put(c)
			continue
		}
		conn = c
		reader = r
		lastErr = nil
		break
	}
	select {
	case <-ds.messageScanner.ctx.Done():
		if conn != nil {
			conn.SetDeadline(time.Now())
			conn.Close()
			ds.pool.Put(conn)
		}
		return
	default:
	}
	if conn == nil || reader == nil {
		ds.reportMessageScannerError(ErrRetrievingMessageOverview(first, last, lastErr))
		return
	}

	// Wrap the reader with a larger buffer to handle long overview lines
	// Some NNTP servers can return very long overview lines (>4KB default buffer)
	largeReader := bufio.NewReaderSize(reader, 128*1024) // 128KB buffer

	ds.overviewReader(conn, largeReader, first, last, restart, builder)

}

// overviewReader streams overview lines and dispatches matching entries.
func (ds *DirectSearch) overviewReader(conn *nntpPool.NNTPConn, reader *bufio.Reader, first, last, restart uint, builder *blockBuilder) {
	lineTimeout := time.Duration(ds.config.OverviewTimeout) * time.Second
	stop := interruptOnCancel(ds.messageScanner.ctx, conn)
	healthy := false
	defer func() {
		stop()
		if !healthy || ds.messageScanner.ctx.Err() != nil {
			conn.SetDeadline(time.Now())
			conn.Close()
		} else if err := conn.SetDeadline(time.Time{}); err != nil {
			conn.Close()
		}
		ds.pool.Put(conn)
	}()
	for i := uint(1); ; i++ {
		select {
		case <-ds.messageScanner.ctx.Done():
			return
		default:
		}
		err := conn.SetReadDeadline(time.Now().Add(lineTimeout))
		var line string
		if err == nil {
			err = ds.messageScanner.ctx.Err()
		}
		if err == nil {
			line, err = reader.ReadString('\n')
			ds.messageScanner.bytesRead.Add(uint64(len(line)))
		}
		if err != nil {
			ds.log(fmt.Sprintf("Overview reader error at line %d for range %d - %d: %v", i, first, last, err))
			if ds.messageScanner.ctx.Err() == nil {
				ds.maybeRestartOverviewScanner(i, first, last, restart, builder)
			}
			return
		}
		line = strings.TrimSpace(line)
		if line == "." || line == "" {
			healthy = true
			if line == "." {
				// Only the terminator proves the range was read completely.
				ds.overviewRangeDone(builder)
			}
			return
		}
		if builder != nil {
			builder.addSubject(overviewSubject(line))
		}
		if strings.Contains(strings.ToLower(line), ds.messageScanner.headerLower) {
			select {
			case ds.messageScanner.linesScannerChannel <- line:
			case <-ds.messageScanner.ctx.Done():
				return
			}
		} else {
			ds.messageScanner.messagesRead.Add(1)
			ds.messageScanner.iterationNotifier.Enqueue()
		}
	}
}

// maybeRestartOverviewScanner restarts the overview reader after a timeout.
func (ds *DirectSearch) maybeRestartOverviewScanner(lineNumber, first, last, restart uint, builder *blockBuilder) {
	if first+lineNumber-1 > last {
		return
	}
	if lineNumber != 1 {
		restart = 0
	} else {
		restart++
	}

	f := first + lineNumber - 1
	l := last
	r := restart
	ds.log(fmt.Sprintf("Restarting overview reader for range %d - %d", f, l))

	// Schedule the restart asynchronously. If every active overview reader times
	// out at once, each caller is still holding its limiter slot until return.
	// Trying to acquire a new slot synchronously here deadlocks the whole scan.
	ds.messageScanner.overviewScannerWG.Go(func() {
		select {
		case <-ds.messageScanner.ctx.Done():
			return
		case ds.messageScanner.overviewScannerLimiter <- struct{}{}:
		}
		defer func() { <-ds.messageScanner.overviewScannerLimiter }()
		ds.overviewScanner(f, l, r, builder)
	})
}

// lineScanner parses overview lines into NZB structures.
func (ds *DirectSearch) lineScanner() {
	for {
		select {
		case <-ds.messageScanner.ctx.Done():
			return
		case line, ok := <-ds.messageScanner.linesScannerChannel:
			if !ok {
				return
			}
			overview, err := nntp.ParseOverviewLine(line)
			if err != nil {
				ds.log(fmt.Sprintf("Failed to parse message line \"%s\": %v", line, err))
				continue
			}
			subject := html.UnescapeString(strings.ToValidUTF8(overview.Subject, ""))
			if strings.Contains(strings.ToLower(subject), ds.messageScanner.headerLower) {
				if subject, err := subjectparser.Parse(subject); err == nil {
					var date int64
					if date = overview.Date.Unix(); date < 0 {
						date = 0
					}
					poster := strings.ToValidUTF8(overview.From, "")
					escapedGroup := html.EscapeString(ds.group)
					// make hashes
					headerHash := GetMD5Hash(subject.Header + poster + strconv.Itoa(subject.TotalFiles))
					fileHash := GetMD5Hash(headerHash + subject.Filename + strconv.Itoa(subject.File) + strconv.Itoa(subject.TotalSegments))
					ds.messageScanner.resultsMutex.Lock()
					if _, ok := ds.messageScanner.results[headerHash]; !ok {
						ds.messageScanner.results[headerHash] = make(map[string]nzbparser.NzbFile)
					}
					if _, ok := ds.messageScanner.results[headerHash][fileHash]; !ok {
						ds.messageScanner.results[headerHash][fileHash] = nzbparser.NzbFile{
							Groups:       []string{escapedGroup},
							Subject:      subject.Subject,
							Poster:       poster,
							Number:       subject.File,
							Filename:     subject.Filename,
							Basefilename: subject.Basefilename,
						}
					}
					file := ds.messageScanner.results[headerHash][fileHash]
					if file.Groups[len(file.Groups)-1] != escapedGroup {
						file.Groups = append(file.Groups, escapedGroup)
					}
					if subject.Segment == 1 {
						file.Subject = subject.Subject
					}
					if int(date) > file.Date {
						file.Date = int(date)
					}
					file.Segments = append(file.Segments, nzbparser.NzbSegment{
						Number: subject.Segment,
						Id:     html.EscapeString(strings.Trim(overview.MessageId, "<>")),
						Bytes:  overview.Bytes,
					})
					ds.messageScanner.results[headerHash][fileHash] = file
					ds.messageScanner.resultsMutex.Unlock()
				}
			}
			ds.messageScanner.messagesRead.Add(1)
			ds.messageScanner.iterationNotifier.Enqueue()
		}
	}
}

// reportMessageScannerError sets the first error encountered and cancels the scanner context.
func (ds *DirectSearch) reportMessageScannerError(err error) {
	if err == nil || ds.messageScanner == nil {
		return
	}
	ds.messageScanner.reportErrorOnce.Do(func() {
		ds.messageScanner.lastError.Store(err)
		ds.messageScanner.ctxCancel()
	})
}
