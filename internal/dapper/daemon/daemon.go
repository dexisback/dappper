package daemon

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/dexisback/dappper/internal/dapper/recording"
)

const (
	defaultMaxBackoff       = 30 * time.Second
	defaultMaxDeliveredKeys = 1024
	anchorWindowBytes       = 256
)

// Collector receives batches of span records forwarded by the daemon.
type Collector interface {
	Collect(ctx context.Context, records []recording.SpanRecord) error
}

type deliveryKeyContextKey struct{}

// WithDeliveryKey attaches an idempotency key for the batch to ctx.
func WithDeliveryKey(ctx context.Context, key string) context.Context {
	return context.WithValue(ctx, deliveryKeyContextKey{}, key)
}

// DeliveryKeyFromContext returns the batch delivery key attached to ctx, if any.
func DeliveryKeyFromContext(ctx context.Context) (string, bool) {
	key, ok := ctx.Value(deliveryKeyContextKey{}).(string)
	return key, ok && key != ""
}

// IdempotentCollector wraps a Collector and ignores duplicate batch retries
// carrying an already-acknowledged delivery key.
type IdempotentCollector struct {
	next    Collector
	maxKeys int

	mu    sync.Mutex
	seen  map[string]struct{}
	order []string
}

// NewIdempotentCollector constructs an idempotent wrapper around next.
func NewIdempotentCollector(next Collector, maxKeys int) (*IdempotentCollector, error) {
	if next == nil {
		return nil, errors.New("collector cannot be nil")
	}
	if maxKeys <= 0 {
		return nil, errors.New("maxKeys must be greater than zero")
	}

	return &IdempotentCollector{
		next:    next,
		maxKeys: maxKeys,
		seen:    make(map[string]struct{}),
	}, nil
}

// Collect forwards records once per delivery key when one is present on ctx.
func (c *IdempotentCollector) Collect(ctx context.Context, records []recording.SpanRecord) error {
	key, hasKey := DeliveryKeyFromContext(ctx)
	if hasKey {
		c.mu.Lock()
		_, alreadyDelivered := c.seen[key]
		c.mu.Unlock()
		if alreadyDelivered {
			return nil
		}
	}

	if err := c.next.Collect(ctx, records); err != nil {
		return err
	}

	if hasKey {
		c.mu.Lock()
		if _, exists := c.seen[key]; !exists {
			c.seen[key] = struct{}{}
			c.order = append(c.order, key)
			if len(c.order) > c.maxKeys {
				evicted := c.order[0]
				c.order = c.order[1:]
				delete(c.seen, evicted)
			}
		}
		c.mu.Unlock()
	}

	return nil
}

// Option configures optional Daemon behavior.
type Option func(*Daemon) error

// WithStateFile persists offsets, file identities, and delivered batch keys
// so the daemon resumes cleanly after restarts.
func WithStateFile(path string) Option {
	return func(d *Daemon) error {
		if strings.TrimSpace(path) == "" {
			return errors.New("state file path cannot be empty")
		}
		d.statePath = path
		return nil
	}
}

// WithBackoff configures exponential retry backoff bounds used by Run.
func WithBackoff(initial, max time.Duration) Option {
	return func(d *Daemon) error {
		if initial <= 0 {
			return errors.New("initial backoff must be greater than zero")
		}
		if max < initial {
			return errors.New("max backoff must be at least initial backoff")
		}
		d.initialBackoff = initial
		d.maxBackoff = max
		return nil
	}
}

type fileState struct {
	Offset     int64  `json:"offset"`
	AnchorLen  int64  `json:"anchor_len,omitempty"`
	AnchorHash string `json:"anchor_hash,omitempty"`
	LastPath   string `json:"last_path,omitempty"`
}

type persistedState struct {
	FileStates     map[string]*fileState `json:"file_states"`
	PathToFileID   map[string]string     `json:"path_to_file_id"`
	PendingRotated map[string]string     `json:"pending_rotated,omitempty"`
	DeliveredKeys  []string              `json:"delivered_keys,omitempty"`
}

type batchReadResult struct {
	records     []recording.SpanRecord
	fileID      string
	startOffset int64
	nextOffset  int64
	fileSize    int64
	anchorLen   int64
	anchorHash  string
	batchKey    string
	offsetReset bool
}

// Daemon tails local JSONL trace logs and forwards batches to a Collector.
type Daemon struct {
	logPaths     []string
	collector    Collector
	pollInterval time.Duration
	batchSize    int

	statePath      string
	stateDirty     bool
	initialBackoff time.Duration
	maxBackoff     time.Duration

	offsets        map[string]int64
	fileStates     map[string]*fileState
	pathToFileID   map[string]string
	pendingRotated map[string]string
	deliveredSet   map[string]struct{}
	deliveredOrder []string
}

// NewDaemon configures a log-forwarding Daemon.
func NewDaemon(
	logPaths []string,
	collector Collector,
	pollInterval time.Duration,
	batchSize int,
	opts ...Option,
) (*Daemon, error) {
	if len(logPaths) == 0 {
		return nil, errors.New("at least one log path is required")
	}
	if collector == nil {
		return nil, errors.New("collector cannot be nil")
	}
	if pollInterval <= 0 {
		return nil, errors.New("poll interval must be greater than zero")
	}
	if batchSize <= 0 {
		return nil, errors.New("batch size must be greater than zero")
	}

	maxBackoff := defaultMaxBackoff
	if pollInterval > maxBackoff {
		maxBackoff = pollInterval
	}

	d := &Daemon{
		logPaths:       append([]string(nil), logPaths...),
		collector:      collector,
		pollInterval:   pollInterval,
		batchSize:      batchSize,
		initialBackoff: pollInterval,
		maxBackoff:     maxBackoff,
		offsets:        make(map[string]int64),
		fileStates:     make(map[string]*fileState),
		pathToFileID:   make(map[string]string),
		pendingRotated: make(map[string]string),
		deliveredSet:   make(map[string]struct{}),
	}

	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(d); err != nil {
			return nil, err
		}
	}

	if d.statePath != "" {
		if err := d.loadState(); err != nil {
			return nil, err
		}
	}

	return d, nil
}

// Run continuously polls local logs and recovers from transient failures with
// exponential backoff until ctx is canceled.
func (d *Daemon) Run(ctx context.Context) error {
	failures := 0

	for {
		err := d.collectOnce(ctx)
		if err == nil {
			failures = 0
			if waitErr := waitContext(ctx, d.pollInterval); waitErr != nil {
				return waitErr
			}
			continue
		}

		if ctx.Err() != nil {
			return ctx.Err()
		}

		failures++
		if waitErr := waitContext(ctx, d.backoffDelay(failures)); waitErr != nil {
			return waitErr
		}
	}
}

func (d *Daemon) backoffDelay(failures int) time.Duration {
	if failures <= 1 {
		return d.initialBackoff
	}

	delay := d.initialBackoff
	for i := 1; i < failures && delay < d.maxBackoff; i++ {
		if delay > d.maxBackoff/2 {
			return d.maxBackoff
		}
		delay *= 2
	}
	if delay > d.maxBackoff {
		return d.maxBackoff
	}
	return delay
}

func waitContext(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (d *Daemon) collectOnce(ctx context.Context) error {
	if d.stateDirty && d.statePath != "" {
		if err := d.saveState(); err != nil {
			return fmt.Errorf("persist daemon state: %w", err)
		}
		d.stateDirty = false
	}

	paths, rotatedByPath, err := d.discoverWithRotated()
	if err != nil {
		return fmt.Errorf("discover trace logs: %w", err)
	}

	var errs []error

	for _, path := range paths {
		rotatedID, isRotated := rotatedByPath[path]

		result, err := d.readBatchDetail(path)
		if err != nil {
			if isRotated && errors.Is(err, os.ErrNotExist) {
				delete(d.pendingRotated, rotatedID)
				d.markStateDirty()
				continue
			}
			errs = append(errs, fmt.Errorf("read trace log %q: %w", path, err))
			continue
		}

		if len(result.records) == 0 {
			if result.offsetReset {
				d.commitResetState(path, isRotated, result)
			}
			if isRotated && result.nextOffset == result.fileSize {
				delete(d.pendingRotated, rotatedID)
				d.markStateDirty()
			}
			continue
		}

		// Skip re-sending a batch that already succeeded when only state saving previously failed.
		if _, alreadyAcked := d.deliveredSet[result.batchKey]; !alreadyAcked {
			deliveryCtx := WithDeliveryKey(ctx, result.batchKey)
			if err := d.collector.Collect(deliveryCtx, result.records); err != nil {
				errs = append(errs, fmt.Errorf("forward records from %q: %w", path, err))
				continue
			}
			d.recordDeliveredKey(result.batchKey)
		}

		d.commitBatchState(path, isRotated, result)

		if d.statePath != "" {
			if err := d.saveState(); err != nil {
				d.stateDirty = true
				errs = append(errs, fmt.Errorf("persist daemon state: %w", err))
			} else {
				d.stateDirty = false
			}
		}
	}

	if d.stateDirty && d.statePath != "" && len(errs) == 0 {
		if err := d.saveState(); err != nil {
			errs = append(errs, fmt.Errorf("persist daemon state: %w", err))
		} else {
			d.stateDirty = false
		}
	}

	return errors.Join(errs...)
}

func (d *Daemon) commitResetState(path string, isRotated bool, result batchReadResult) {
	if !isRotated {
		d.offsets[path] = 0
		d.pathToFileID[path] = result.fileID
	}
	d.fileStates[result.fileID] = &fileState{
		Offset:   0,
		LastPath: path,
	}
	d.markStateDirty()
}

func (d *Daemon) commitBatchState(path string, isRotated bool, result batchReadResult) {
	d.fileStates[result.fileID] = &fileState{
		Offset:     result.nextOffset,
		AnchorLen:  result.anchorLen,
		AnchorHash: result.anchorHash,
		LastPath:   path,
	}
	d.offsets[path] = result.nextOffset
	if !isRotated {
		d.pathToFileID[path] = result.fileID
	}
}

func (d *Daemon) markStateDirty() {
	if d.statePath != "" {
		d.stateDirty = true
	}
}

func (d *Daemon) recordDeliveredKey(key string) {
	if key == "" {
		return
	}
	if _, exists := d.deliveredSet[key]; exists {
		return
	}

	d.deliveredSet[key] = struct{}{}
	d.deliveredOrder = append(d.deliveredOrder, key)

	if len(d.deliveredOrder) > defaultMaxDeliveredKeys {
		evicted := d.deliveredOrder[0]
		d.deliveredOrder = d.deliveredOrder[1:]
		delete(d.deliveredSet, evicted)
	}
}

func (d *Daemon) readBatch(path string) ([]recording.SpanRecord, int64, error) {
	result, err := d.readBatchDetail(path)
	if err != nil {
		return nil, d.offsets[path], err
	}
	return result.records, result.nextOffset, nil
}

func (d *Daemon) readBatchDetail(path string) (batchReadResult, error) {
	file, err := os.Open(path)
	if err != nil {
		return batchReadResult{}, err
	}
	defer file.Close()

	info, err := file.Stat()
	if err != nil {
		return batchReadResult{}, err
	}

	fileID := fileIDFromInfo(path, info)
	startOffset, offsetReset, err := d.resolveReadOffset(file, path, fileID, info.Size())
	if err != nil {
		return batchReadResult{}, err
	}

	if _, err := file.Seek(startOffset, io.SeekStart); err != nil {
		return batchReadResult{}, err
	}

	reader := bufio.NewReader(file)
	records := make([]recording.SpanRecord, 0, d.batchSize)
	nextOffset := startOffset
	batchHasher := sha256.New()

	for len(records) < d.batchSize {
		line, err := reader.ReadBytes('\n')
		if err == io.EOF {
			// Only consume complete newline-delimited records; a partial trailing write
			// will be retried on the next poll.
			break
		}
		if err != nil {
			return batchReadResult{}, err
		}

		var record recording.SpanRecord
		if err := json.Unmarshal(line, &record); err != nil {
			return batchReadResult{}, fmt.Errorf("decode record: %w", err)
		}

		_, _ = batchHasher.Write(line)
		records = append(records, record)
		nextOffset += int64(len(line))
	}

	var anchorLen int64
	var anchorHash string
	if nextOffset > 0 {
		anchorLen, anchorHash, err = computeAnchor(file, nextOffset)
		if err != nil {
			return batchReadResult{}, err
		}
	}

	batchKey := ""
	if len(records) > 0 {
		batchKey = computeBatchKey(fileID, startOffset, nextOffset, batchHasher.Sum(nil))
	}

	return batchReadResult{
		records:     records,
		fileID:      fileID,
		startOffset: startOffset,
		nextOffset:  nextOffset,
		fileSize:    info.Size(),
		anchorLen:   anchorLen,
		anchorHash:  anchorHash,
		batchKey:    batchKey,
		offsetReset: offsetReset,
	}, nil
}

func (d *Daemon) resolveReadOffset(
	file *os.File,
	path string,
	fileID string,
	fileSize int64,
) (int64, bool, error) {
	state, hasState := d.fileStates[fileID]
	if !hasState {
		// Fall back to path offset only when this path has not been bound to a different file ID.
		prevID, bound := d.pathToFileID[path]
		if bound && prevID != fileID {
			return 0, true, nil
		}
		if !bound || prevID == fileID {
			if offset := d.offsets[path]; offset > 0 {
				if fileSize < offset {
					return 0, true, nil
				}
				return offset, false, nil
			}
		}
		return 0, false, nil
	}

	offset := state.Offset
	if offset <= 0 {
		return 0, false, nil
	}
	if fileSize < offset {
		return 0, true, nil
	}

	if state.AnchorHash != "" && state.AnchorLen > 0 {
		_, currentHash, err := computeAnchor(file, offset)
		if err != nil {
			return 0, false, err
		}
		if currentHash != state.AnchorHash {
			return 0, true, nil
		}
	}

	return offset, false, nil
}

// computeAnchor hashes the leading and trailing bytes up to offset so in-place
// truncation followed by overwriting past the previous offset is detected.
func computeAnchor(file *os.File, offset int64) (int64, string, error) {
	window := int64(anchorWindowBytes)
	if offset < window {
		window = offset
	}

	head := make([]byte, window)
	if _, err := io.ReadFull(io.NewSectionReader(file, 0, window), head); err != nil {
		return 0, "", err
	}

	tailStart := offset - window
	tail := make([]byte, window)
	if _, err := io.ReadFull(io.NewSectionReader(file, tailStart, window), tail); err != nil {
		return 0, "", err
	}

	h := sha256.New()
	_, _ = h.Write(head)
	_, _ = h.Write(tail)
	return window, hex.EncodeToString(h.Sum(nil)), nil
}

func computeBatchKey(fileID string, startOffset, endOffset int64, contentDigest []byte) string {
	h := sha256.New()
	fmt.Fprintf(h, "%s:%d:%d:", fileID, startOffset, endOffset)
	_, _ = h.Write(contentDigest)
	return hex.EncodeToString(h.Sum(nil))
}

func (d *Daemon) discoverLogFiles() ([]string, error) {
	discovered := make(map[string]struct{})

	for _, pattern := range d.logPaths {
		if !hasGlobMeta(pattern) {
			info, err := os.Stat(pattern)
			if err != nil {
				return nil, fmt.Errorf("stat log file %q: %w", pattern, err)
			}
			if !info.IsDir() {
				discovered[pattern] = struct{}{}
			}
			continue
		}

		matches, err := filepath.Glob(pattern)
		if err != nil {
			return nil, fmt.Errorf("invalid log pattern %q: %w", pattern, err)
		}

		for _, path := range matches {
			info, err := os.Stat(path)
			if err != nil {
				if errors.Is(err, os.ErrNotExist) {
					continue
				}
				return nil, fmt.Errorf("stat matched log %q: %w", path, err)
			}
			if !info.IsDir() {
				discovered[path] = struct{}{}
			}
		}
	}

	paths := make([]string, 0, len(discovered))
	for path := range discovered {
		paths = append(paths, path)
	}
	sort.Strings(paths)

	return paths, nil
}

func (d *Daemon) discoverWithRotated() ([]string, map[string]string, error) {
	globPaths, err := d.discoverLogFiles()
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, nil, err
	}

	globSet := make(map[string]struct{}, len(globPaths))
	activeIDs := make(map[string]struct{}, len(globPaths))
	for _, path := range globPaths {
		globSet[path] = struct{}{}
		if info, statErr := os.Stat(path); statErr == nil {
			activeIDs[fileIDFromInfo(path, info)] = struct{}{}
		}
	}

	// Detect watched paths whose file identity changed (rename/replacement) and
	// locate the renamed predecessor so unread trailing records are not lost.
	for watchedPath, prevID := range d.pathToFileID {
		if prevID == "" {
			continue
		}
		if _, alreadyDiscovered := activeIDs[prevID]; alreadyDiscovered {
			continue
		}
		if _, alreadyPending := d.pendingRotated[prevID]; alreadyPending {
			continue
		}

		info, statErr := os.Stat(watchedPath)
		if statErr == nil && fileIDFromInfo(watchedPath, info) == prevID {
			continue
		}

		if rotatedPath, found := findSiblingByFileID(filepath.Dir(watchedPath), prevID); found {
			if _, inGlob := globSet[rotatedPath]; !inGlob {
				d.pendingRotated[prevID] = rotatedPath
				d.markStateDirty()
			}
		}
	}

	// Refresh paths of previously tracked rotated files in case they were renamed again.
	rotatedPaths := make([]string, 0, len(d.pendingRotated))
	rotatedByPath := make(map[string]string, len(d.pendingRotated))

	for prevID, rotPath := range d.pendingRotated {
		if _, inGlob := globSet[rotPath]; inGlob {
			delete(d.pendingRotated, prevID)
			d.markStateDirty()
			continue
		}

		info, statErr := os.Stat(rotPath)
		if statErr != nil || fileIDFromInfo(rotPath, info) != prevID {
			if relocated, found := findSiblingByFileID(filepath.Dir(rotPath), prevID); found {
				rotPath = relocated
				d.pendingRotated[prevID] = relocated
				d.markStateDirty()
			}
		}

		if _, alreadyQueued := rotatedByPath[rotPath]; !alreadyQueued {
			rotatedPaths = append(rotatedPaths, rotPath)
			rotatedByPath[rotPath] = prevID
		}
	}
	sort.Strings(rotatedPaths)

	if err != nil && len(rotatedPaths) == 0 {
		return nil, nil, err
	}

	ordered := make([]string, 0, len(rotatedPaths)+len(globPaths))
	ordered = append(ordered, rotatedPaths...)
	ordered = append(ordered, globPaths...)

	return ordered, rotatedByPath, nil
}

func hasGlobMeta(pattern string) bool {
	return strings.ContainsAny(pattern, "*?[")
}

func fileIDFromInfo(path string, info os.FileInfo) string {
	if stat, ok := info.Sys().(*syscall.Stat_t); ok && stat != nil {
		return fmt.Sprintf("%d:%d", stat.Dev, stat.Ino)
	}
	return "path:" + filepath.Clean(path)
}

func findSiblingByFileID(dir, targetID string) (string, bool) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return "", false
	}

	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		candidate := filepath.Join(dir, entry.Name())
		info, err := os.Stat(candidate)
		if err != nil || info.IsDir() {
			continue
		}
		if fileIDFromInfo(candidate, info) == targetID {
			return candidate, true
		}
	}
	return "", false
}

func (d *Daemon) loadState() error {
	data, err := os.ReadFile(d.statePath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("read daemon state: %w", err)
	}

	var state persistedState
	if err := json.Unmarshal(data, &state); err != nil {
		return fmt.Errorf("decode daemon state: %w", err)
	}

	if state.FileStates != nil {
		d.fileStates = state.FileStates
	}
	if state.PathToFileID != nil {
		d.pathToFileID = state.PathToFileID
	}
	if state.PendingRotated != nil {
		d.pendingRotated = state.PendingRotated
	}

	for path, fileID := range d.pathToFileID {
		if fs, ok := d.fileStates[fileID]; ok {
			d.offsets[path] = fs.Offset
		}
	}

	for _, key := range state.DeliveredKeys {
		d.recordDeliveredKey(key)
	}

	return nil
}

func (d *Daemon) saveState() error {
	state := persistedState{
		FileStates:     d.fileStates,
		PathToFileID:   d.pathToFileID,
		PendingRotated: d.pendingRotated,
		DeliveredKeys:  d.deliveredOrder,
	}

	encoded, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return fmt.Errorf("encode daemon state: %w", err)
	}

	dir := filepath.Dir(d.statePath)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return fmt.Errorf("create state directory: %w", err)
	}

	tmp, err := os.CreateTemp(dir, ".daemon-state-*.tmp")
	if err != nil {
		return fmt.Errorf("create temporary state file: %w", err)
	}
	tmpPath := tmp.Name()
	defer os.Remove(tmpPath)

	if _, err := tmp.Write(encoded); err != nil {
		tmp.Close()
		return fmt.Errorf("write temporary state file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return fmt.Errorf("sync temporary state file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temporary state file: %w", err)
	}

	if err := os.Rename(tmpPath, d.statePath); err != nil {
		return fmt.Errorf("replace state file: %w", err)
	}

	return nil
}
