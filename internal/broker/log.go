package broker

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync"
	"time"
)

var (
	// ErrOffsetOutOfRange indicates an offset is negative or past the log-end offset.
	ErrOffsetOutOfRange = errors.New("offset out of range")
	// ErrReplicaConflict indicates that the given offset holds a different record.
	ErrReplicaConflict = errors.New("conflicting replica record")
	// ErrInvalidMaxRecords indicates a read limit is less than one.
	ErrInvalidMaxRecords = errors.New("maxRecords must be at least 1")
	// ErrStorage wraps disk failures. An append failure can have an uncertain outcome.
	ErrStorage = errors.New("storage error")
	// ErrClosed indicates an append or assignment after storage was closed.
	ErrClosed = errors.New("storage closed")
)

// Record holds a key, value, offset, and wall-clock timestamp for a log entry.
// Timestamp is in Unix milliseconds and does not determine record order.
type Record struct {
	Offset    int64  `json:"offset"`
	Timestamp int64  `json:"timestamp"`
	Key       string `json:"key"`
	Value     string `json:"value"`
}

// NewRecord returns a record with the given key and value and the current timestamp.
// Its offset is assigned when appended to a log.
func NewRecord(key, value string) Record {
	return Record{
		Key:       key,
		Value:     value,
		Timestamp: time.Now().UnixMilli(),
	}
}

// Log is an append-only partition log with offsets starting at zero.
// Disk-persistent, read cache rebuilt from .log file by OpenLog.
type Log struct {
	mu       sync.RWMutex
	records  []Record
	digests  [][sha256.Size]byte
	fileEnds []int64
	now      func() time.Time
	file     *os.File
	failed   error
	closed   bool
}

// NewLog returns an empty log.
func NewLog() *Log {
	return &Log{records: make([]Record, 0)}
}

// OpenLog opens an append-only JSON-lines file and replays it into the read cache.
func OpenLog(path string) (*Log, error) {
	l, err := openLog(path)
	if err != nil {
		return nil, fmt.Errorf("%w: open log %q: %w", ErrStorage, path, err)
	}
	return l, nil
}

func openLog(path string) (_ *Log, err error) {
	if err := mkdirDurable(filepath.Dir(path)); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0600)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, f.Close())
		}
	}()
	l := NewLog()
	r := bufio.NewReader(f)
	var end int64 // tracks end of last valid record
	for {
		line, readErr := r.ReadBytes('\n')
		if readErr != nil {
			if readErr != io.EOF {
				return nil, readErr
			}
			// at EOF if line contains byte, truncate
			if len(line) != 0 {
				if err := f.Truncate(end); err != nil {
					return nil, err
				}
			}
			break
		}
		var record Record
		if err := decodeRecord(line, &record); err != nil {
			return nil, fmt.Errorf("record at byte %d: %w", end, err)
		}
		if record.Offset != int64(len(l.records)) {
			return nil, fmt.Errorf("record at byte %d: offset %d, want %d", end, record.Offset, len(l.records))
		}
		encoded, err := json.Marshal(record)
		if err != nil {
			return nil, err
		}
		l.remember(record, encoded)
		end += int64(len(line))
		l.fileEnds = append(l.fileEnds, end)
	}

	if err := f.Sync(); err != nil {
		return nil, err
	}
	if err := syncDirectory(filepath.Dir(path)); err != nil {
		return nil, err
	}
	l.file = f
	return l, nil
}

// decodeRecord decodes jsonl to Record object
func decodeRecord(line []byte, record *Record) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(line, &fields); err != nil {
		return err
	}
	for _, name := range []string{"offset", "timestamp", "key", "value"} {
		v, ok := fields[name]
		if !ok || bytes.Equal(bytes.TrimSpace(v), []byte("null")) {
			return fmt.Errorf("missing or null %s", name)
		}
	}
	return json.Unmarshal(line, record)
}

// mkdirDurable syncs the parent entry of each newly created directory.
func mkdirDurable(path string) error {
	info, err := os.Stat(path)
	if err == nil {
		if !info.IsDir() {
			return fmt.Errorf("%q is not a directory", path)
		}
		return nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	parent := filepath.Dir(path)
	if err := mkdirDurable(parent); err != nil {
		return err
	}
	if err := os.Mkdir(path, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	return syncDirectory(parent)
}

// syncDirectory asks os to persist changes in file to the directory
func syncDirectory(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}

// Append adds a record with key, value and returns Record with its
// offset (the append order, in this case) and timestamp (time.Now by default).
func (l *Log) Append(key, value string) (Record, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.checkWritableLocked(); err != nil {
		return Record{}, err
	}

	now := l.now
	if now == nil {
		now = time.Now
	}
	record := Record{Key: key, Value: value, Timestamp: now().UnixMilli()}
	record.Offset = int64(len(l.records))
	if err := l.appendLocked(record); err != nil {
		return Record{}, err
	}
	return record, nil
}

// AppendReplica stores a leader record at its original offset. Replaying an
// identical record succeeds without appending it again.
func (l *Log) AppendReplica(record Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.checkWritableLocked(); err != nil {
		return err
	}

	next := int64(len(l.records))
	if record.Offset < 0 || record.Offset > next {
		return fmt.Errorf("%w: replica offset %d, log end offset %d", ErrOffsetOutOfRange, record.Offset, next)
	}
	if record.Offset < next {
		if l.records[record.Offset] == record {
			return nil
		}
		return fmt.Errorf("%w: offset %d", ErrReplicaConflict, record.Offset)
	}
	return l.appendLocked(record)
}

func (l *Log) checkWritableLocked() error {
	if l.closed {
		return ErrClosed
	}
	return l.failed
}

// appendLocked persists a record at the log end before adding it to the cache.
func (l *Log) appendLocked(record Record) error {
	data, err := json.Marshal(record)
	if err != nil {
		return err
	}
	if l.file != nil {
		line := append(data, '\n')
		n, err := l.file.Write(line)
		if n != len(line) {
			err = errors.Join(err, io.ErrShortWrite)
		}
		if err != nil {
			l.failed = fmt.Errorf("%w: append outcome may be unknown; reopen log before writing again: %w", ErrStorage, err)
			return l.failed
		}
		end := int64(n)
		if len(l.fileEnds) != 0 {
			end += l.fileEnds[len(l.fileEnds)-1]
		}
		l.fileEnds = append(l.fileEnds, end)
	}
	l.remember(record, data)
	return nil
}

func (l *Log) remember(record Record, encoded []byte) {
	var previous, digest [sha256.Size]byte
	if len(l.digests) != 0 {
		previous = l.digests[len(l.digests)-1]
	}
	h := sha256.New()
	h.Write(previous[:])
	h.Write(encoded)
	h.Sum(digest[:0])
	l.digests = append(l.digests, digest)
	l.records = append(l.records, record)
}

func (l *Log) prefix(offset int64) (CommitPoint, bool) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if offset < 0 || offset > int64(len(l.records)) {
		return CommitPoint{}, false
	}
	if offset == 0 {
		return CommitPoint{}, true
	}
	return CommitPoint{Offset: offset, Digest: hex.EncodeToString(l.digests[offset-1][:])}, true
}

func (l *Log) truncate(offset int64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.checkWritableLocked(); err != nil {
		return err
	}
	if offset < 0 || offset > int64(len(l.records)) {
		return ErrOffsetOutOfRange
	}
	if offset == int64(len(l.records)) {
		return nil
	}
	if l.file != nil {
		var end int64
		if offset != 0 {
			end = l.fileEnds[offset-1]
		}
		if err := l.file.Truncate(end); err != nil {
			l.failed = fmt.Errorf("%w: truncate log: %w", ErrStorage, err)
			return l.failed
		}
		l.fileEnds = l.fileEnds[:offset]
	}
	l.records = l.records[:offset]
	l.digests = l.digests[:offset]
	if l.file != nil {
		if err := l.file.Sync(); err != nil {
			l.failed = fmt.Errorf("%w: sync log truncation: %w", ErrStorage, err)
			return l.failed
		}
	}
	return nil
}

// Close releases the file, serializing with appends. Cached reads remain valid.
// It does not sync pending writes; flushing remains the OS's responsibility.
func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil
	}
	l.closed = true
	if l.file != nil {
		if err := l.file.Close(); err != nil {
			return fmt.Errorf("%w: close log: %w", ErrStorage, err)
		}
	}
	return nil
}

// ReadFrom returns up to maxRecords records starting at offset, inclusive.
// Reading at the log-end offset returns an empty slice (the reader is caught
// up). The returned slice is a copy, so callers cannot modify the log.
// It returns an error wrapping ErrInvalidMaxRecords if maxRecords is less than
// one, or ErrOffsetOutOfRange if offset is negative or past the log-end offset.
//
// This implementation limits fetches by record count and returns immediately
// when caught up, simplifying Kafka's byte limits and long polling.
func (l *Log) ReadFrom(offset int64, maxRecords int) ([]Record, error) {
	records, _, err := l.ReadFromWithLEO(offset, maxRecords)
	return records, err
}

// ReadFromWithLEO returns copied records and the log-end offset from the same
// read lock. It has the same validation and ordering contract as ReadFrom.
func (l *Log) ReadFromWithLEO(offset int64, maxRecords int) ([]Record, int64, error) {
	return l.readThrough(offset, maxRecords, math.MaxInt64)
}

func (l *Log) readThrough(offset int64, maxRecords int, boundary int64) ([]Record, int64, error) {
	if maxRecords < 1 {
		return nil, 0, fmt.Errorf("%w: got %d", ErrInvalidMaxRecords, maxRecords)
	}

	l.mu.RLock()
	defer l.mu.RUnlock()

	leo := int64(len(l.records)) // log-end offset
	if offset < 0 || offset > leo {
		return nil, 0, fmt.Errorf("%w: offset %d, log end offset %d", ErrOffsetOutOfRange, offset, leo)
	}

	// Bound the count before adding so even a maximal limit cannot overflow.
	count := min(int64(maxRecords), max(int64(0), min(leo, boundary)-offset))
	end := offset + count
	out := make([]Record, end-offset)
	copy(out, l.records[offset:end])
	return out, leo, nil
}

// NextOffset returns the log-end offset (LEO): the offset the next appended
// record will get. It is not the offset of the last record.
func (l *Log) NextOffset() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return int64(len(l.records))
}

// Len returns the number of records in the log.
func (l *Log) Len() int {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return len(l.records)
}
