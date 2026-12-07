package broker

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

func openTestLog(t *testing.T, path string) *Log {
	t.Helper()
	l, err := OpenLog(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := l.Close(); err != nil {
			t.Error(err)
		}
	})
	return l
}

func persistentBroker(t *testing.T, id BrokerID, dir string) *Broker {
	t.Helper()
	b, err := NewPersistentWithClock(id, dir, func() time.Time { return time.UnixMilli(-123) })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := b.Close(); err != nil {
			t.Error(err)
		}
	})
	return b
}

func appendTestRecord(t *testing.T, l *Log, key, value string) Record {
	t.Helper()
	r, err := l.Append(key, value)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestPersistentLogReplay(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nested", "0.log")
	l := openTestLog(t, path)
	if info, err := os.Stat(path); err != nil || info.Size() != 0 || info.Mode().Perm() != 0600 {
		t.Fatalf("empty file: %v %v", info, err)
	}
	if info, err := os.Stat(filepath.Dir(path)); err != nil || info.Mode().Perm() != 0700 {
		t.Fatalf("directory permissions: %v %v", info, err)
	}
	l.now = func() time.Time { return time.UnixMilli(-42) }
	want := []Record{
		appendTestRecord(t, l, "key\n\"\\", "value\r\n日本語"),
		appendTestRecord(t, l, "", strings.Repeat("x", 300*1024)),
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	l = openTestLog(t, path)
	got, err := l.ReadFrom(0, 10)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("replayed records mismatch: %v", err)
	}
	if r := appendTestRecord(t, l, "next", "value"); r.Offset != 2 {
		t.Fatalf("next offset = %d", r.Offset)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if got := openTestLog(t, path).NextOffset(); got != 3 {
		t.Fatalf("second replay LEO = %d", got)
	}
}

func TestPersistentReplicaAppendReplay(t *testing.T) {
	dir := t.TempDir()
	follower := persistentBroker(t, 1, dir)
	tp := TopicPartition{Topic: "orders"}
	placement := PartitionMetadata{TopicPartition: tp, Leader: 0, Replicas: []BrokerID{0, follower.ID}}
	if err := follower.AssignPartition(placement); err != nil {
		t.Fatal(err)
	}
	first := Record{Offset: 0, Timestamp: -42, Key: "key\n", Value: "日本語"}
	if err := follower.AppendReplica(tp, placement.Leader, first); err != nil {
		t.Fatal(err)
	}
	if err := follower.Close(); err != nil {
		t.Fatal(err)
	}

	follower = persistentBroker(t, 1, dir)
	got, err := follower.FetchWithLEO(tp, 0, 2)
	if err != nil || got.LogEndOffset != 1 || !reflect.DeepEqual(got.Records, []Record{first}) {
		t.Fatalf("recovered replica = %+v, %v", got, err)
	}
	second := Record{Offset: 1, Timestamp: -50, Value: "next"}
	if err := follower.AppendReplica(tp, placement.Leader, second); !errors.Is(err, ErrReplicaAssignment) {
		t.Fatalf("replica append before assignment recovery = %v", err)
	}
	if err := follower.RestoreMetadata(ClusterMetadata{Partitions: []PartitionMetadata{placement}}); err != nil {
		t.Fatal(err)
	}
	for _, record := range []Record{first, second} {
		if err := follower.AppendReplica(tp, placement.Leader, record); err != nil {
			t.Fatal(err)
		}
	}
	if err := follower.Close(); err != nil {
		t.Fatal(err)
	}
	follower = persistentBroker(t, 1, dir)
	got, err = follower.FetchWithLEO(tp, 0, 3)
	if err != nil || got.LogEndOffset != 2 || !reflect.DeepEqual(got.Records, []Record{first, second}) {
		t.Fatalf("recovered replica after appending = %+v, %v", got, err)
	}
}

func TestPersistentLogRepairsOnlyUnterminatedTail(t *testing.T) {
	first, _ := json.Marshal(Record{Offset: 0, Timestamp: 12, Key: "k", Value: "v"})
	for _, tail := range []string{`{"offset":1`, `{"offset":1,"timestamp":9,"key":"","value":"complete but no newline"}`} {
		t.Run(tail, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "0.log")
			prefix := string(first) + "\n"
			if err := os.WriteFile(path, []byte(prefix+tail), 0600); err != nil {
				t.Fatal(err)
			}
			l := openTestLog(t, path)
			if data, err := os.ReadFile(path); err != nil || string(data) != prefix || l.Len() != 1 {
				t.Fatalf("tail was not repaired: %q %v", data, err)
			}
			appendTestRecord(t, l, "next", "valid")
			if err := l.Close(); err != nil {
				t.Fatal(err)
			}
			if got := openTestLog(t, path).NextOffset(); got != 2 {
				t.Fatalf("repaired replay LEO = %d", got)
			}
		})
	}
}

func TestPersistentLogRejectsCorruption(t *testing.T) {
	valid := `{"offset":0,"timestamp":1,"key":"","value":""}` + "\n"
	for _, body := range []string{
		"bad JSON\n", "\n", "null\n", "{}\n",
		`{"offset":0,"timestamp":null,"key":"","value":""}` + "\n",
		`{"offset":"0","timestamp":1,"key":"","value":""}` + "\n",
		strings.Replace(valid, `"offset":0`, `"offset":1`, 1),
		valid + valid,
		valid + strings.Replace(valid, `"offset":0`, `"offset":2`, 1),
		valid + "bad\nunfinished",
	} {
		t.Run(body, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "0.log")
			if err := os.WriteFile(path, []byte(body), 0600); err != nil {
				t.Fatal(err)
			}
			if l, err := OpenLog(path); l != nil || !errors.Is(err, ErrStorage) {
				t.Fatalf("corrupt open = %v, %v", l, err)
			}
			if data, err := os.ReadFile(path); err != nil || string(data) != body {
				t.Fatalf("corrupt complete history was modified: %v", err)
			}
		})
	}
}

func TestPersistentAppendWriteFailure(t *testing.T) {
	path := filepath.Join(t.TempDir(), "0.log")
	l := openTestLog(t, path)
	want := appendTestRecord(t, l, "key", "saved")
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	readOnly, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.file.Close(); err != nil {
		readOnly.Close()
		t.Fatal(err)
	}
	l.file = readOnly
	nextRecord := Record{Offset: 1, Key: "key", Value: "must fail"}
	writeErr := l.AppendReplica(nextRecord)
	if !errors.Is(writeErr, ErrStorage) || l.Len() != 1 || l.NextOffset() != 1 {
		t.Fatalf("failed append changed cache: %v", writeErr)
	}
	var pathErr *os.PathError
	if !errors.As(writeErr, &pathErr) || pathErr.Op != "write" {
		t.Fatalf("expected an OS write failure: %v", writeErr)
	}
	// Even a writable handle cannot bypass the remembered failure.
	writable, err := os.OpenFile(path, os.O_RDWR|os.O_APPEND, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.file.Close(); err != nil {
		writable.Close()
		t.Fatal(err)
	}
	l.file = writable
	if _, err := l.Append("next", "must remain blocked"); err != writeErr {
		t.Fatalf("failed log accepted another append: %v", err)
	}
	if err := l.AppendReplica(nextRecord); err != writeErr {
		t.Fatalf("failed log accepted replica retry: %v", err)
	}
	if got, err := l.ReadFrom(0, 10); err != nil || !reflect.DeepEqual(got, []Record{want}) {
		t.Fatalf("failed append changed cached records: %+v %v", got, err)
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != string(before) {
		t.Fatalf("failed log changed disk contents: %v", err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := openTestLog(t, path)
	if r := appendTestRecord(t, reopened, "next", "after reopening"); r.Offset != 1 {
		t.Fatalf("append after recovery: %+v", r)
	}
}

func TestPersistentLogConcurrentReplay(t *testing.T) {
	path := filepath.Join(t.TempDir(), "0.log")
	l := openTestLog(t, path)
	const count = 60
	var wg sync.WaitGroup
	for range count {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := l.Append("key", "value"); err != nil {
				t.Error(err)
			}
			if records, leo, err := l.ReadFromWithLEO(0, count); err != nil || int64(len(records)) != leo {
				t.Errorf("inconsistent snapshot: %d records, LEO %d, %v", len(records), leo, err)
			}
		}()
	}
	wg.Wait()
	want, _ := l.ReadFrom(0, count)
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := openTestLog(t, path).ReadFrom(0, count)
	if err != nil || len(got) != count || !reflect.DeepEqual(got, want) {
		t.Fatalf("concurrent replay mismatch: %v", err)
	}
	for i, record := range got {
		if record.Offset != int64(i) {
			t.Fatalf("non-dense offset: %+v", record)
		}
	}
}

func TestPersistentBrokerDiscoveryAndIsolation(t *testing.T) {
	dir := t.TempDir()
	b := persistentBroker(t, 1, dir)
	topic := "../orders/日本語"
	partitions := []TopicPartition{{topic, 0}, {topic, 1}, {"payments", 0}}
	for _, tp := range partitions {
		if err := b.AssignPartition(singleReplica(tp, b.ID)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := b.Produce(partitions[0], "k", "v"); err != nil {
		t.Fatal(err)
	}
	if err := b.AssignPartition(singleReplica(partitions[0], b.ID)); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "broker-1", topicDirectoryName(topic), "0.log")
	if _, err := os.Stat(path); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	b = persistentBroker(t, 1, dir)
	if len(b.State()) != 3 {
		t.Fatalf("discovery missed empty partitions: %+v", b.State())
	}
	got, err := b.Fetch(partitions[0], 0, 10)
	if err != nil || len(got) != 1 || got[0].Timestamp != -123 || got[0].Value != "v" {
		t.Fatalf("discovered records = %+v %v", got, err)
	}
	if err := b.RestoreMetadata(ClusterMetadata{Partitions: []PartitionMetadata{singleReplica(partitions[0], b.ID)}}); err != nil {
		t.Fatal(err)
	}
	if offset, err := b.Produce(partitions[0], "", "next"); err != nil || offset != 1 {
		t.Fatalf("continued offset = %d %v", offset, err)
	}
	for _, tp := range partitions[1:] {
		if got, err := b.Fetch(tp, 0, 10); err != nil || len(got) != 0 {
			t.Fatalf("partition isolation: %+v %v", got, err)
		}
	}
	other := persistentBroker(t, 2, dir)
	if len(other.State()) != 0 {
		t.Fatal("broker directories shared state")
	}
	if err := other.AssignPartition(singleReplica(partitions[0], other.ID)); err != nil {
		t.Fatal(err)
	}
	if got, err := other.Fetch(partitions[0], 0, 10); err != nil || len(got) != 0 {
		t.Fatalf("broker isolation: %+v %v", got, err)
	}
}

func TestPersistentBrokerFailedAssignmentAndDiscovery(t *testing.T) {
	dir := t.TempDir()
	b := persistentBroker(t, 1, dir)
	tp := TopicPartition{Topic: "broken"}
	path, _ := b.partitionPath(tp)
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("broken\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := b.AssignPartition(singleReplica(tp, b.ID)); !errors.Is(err, ErrStorage) || len(b.State()) != 0 {
		t.Fatalf("failed assignment published partition: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	if recovered, err := NewPersistentWithClock(1, dir, time.Now); recovered != nil || !errors.Is(err, ErrStorage) {
		t.Fatalf("corrupt startup succeeded: %v %v", recovered, err)
	}
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if got := persistentBroker(t, 1, dir).State(); len(got) != 1 || got[0].LogEndOffset != 0 {
		t.Fatalf("repaired startup: %+v", got)
	}
}

func TestPersistentBrokerRecoversTopicsWithCaseCollidingLegacyPaths(t *testing.T) {
	dir := t.TempDir()
	b := persistentBroker(t, 1, dir)
	// The legacy Base64 directory names YWFh and YWFH differ only by case.
	topics := []TopicPartition{{Topic: "aaa"}, {Topic: "aaG"}}
	first, err := b.partitionPath(topics[0])
	if err != nil {
		t.Fatal(err)
	}
	second, err := b.partitionPath(topics[1])
	if err != nil {
		t.Fatal(err)
	}
	if strings.EqualFold(filepath.Dir(first), filepath.Dir(second)) {
		t.Fatalf("topic directory collision: %q and %q", first, second)
	}
	for _, tp := range topics {
		if err := b.AssignPartition(singleReplica(tp, b.ID)); err != nil {
			t.Fatal(err)
		}
		if offset, err := b.Produce(tp, "key", tp.Topic); err != nil || offset != 0 {
			t.Fatalf("initial append to %v = %d, %v", tp, offset, err)
		}
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	b = persistentBroker(t, 1, dir)
	if err := b.RestoreMetadata(ClusterMetadata{Partitions: []PartitionMetadata{singleReplica(topics[0], 1), singleReplica(topics[1], 1)}}); err != nil {
		t.Fatal(err)
	}
	for _, tp := range topics {
		want := []Record{{Offset: 0, Timestamp: -123, Key: "key", Value: tp.Topic}}
		if got, err := b.Fetch(tp, 0, 10); err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("recovered %v = %+v, %v; want %+v", tp, got, err, want)
		}
		if offset, err := b.Produce(tp, "key", "next"); err != nil || offset != 1 {
			t.Fatalf("append after restart to %v = %d, %v", tp, offset, err)
		}
	}
}

func TestPersistentBrokerRejectsInvalidDiscoveryPaths(t *testing.T) {
	for _, name := range []string{"invalid!topic/0.log", "eA/0.log", "v1.PA/0.log", "v1.pa/01.log", "v1.pa/-1.log", "v1.pa/other", "v1.pa/92233720368547758080.log"} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "broker-1", name)
			if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, nil, 0600); err != nil {
				t.Fatal(err)
			}
			if b, err := NewPersistentWithClock(1, dir, time.Now); b != nil || !errors.Is(err, ErrStorage) {
				t.Fatalf("invalid discovery succeeded: %v %v", b, err)
			}
		})
	}
}

func TestLogClose(t *testing.T) {
	for _, mode := range []string{"memory", "disk", "disk-close-error"} {
		t.Run(mode, func(t *testing.T) {
			l := NewLog()
			if mode != "memory" {
				l = openTestLog(t, filepath.Join(t.TempDir(), "0.log"))
			}
			want := appendTestRecord(t, l, "k", "cached")
			if mode == "disk-close-error" {
				// Close the OS handle directly so Log.Close encounters a real error.
				if err := l.file.Close(); err != nil {
					t.Fatal(err)
				}
			}
			err := l.Close()
			if mode == "disk-close-error" {
				if !errors.Is(err, ErrStorage) || !errors.Is(err, os.ErrClosed) {
					t.Fatalf("missing close error: %v", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			if err := l.Close(); err != nil {
				t.Fatalf("repeated close = %v, want nil", err)
			}
			if _, err := l.Append("", ""); !errors.Is(err, ErrClosed) {
				t.Fatalf("append after close = %v", err)
			}
			if got, err := l.ReadFrom(0, 10); err != nil || !reflect.DeepEqual(got, []Record{want}) {
				t.Fatalf("close discarded cache: %+v %v", got, err)
			}
		})
	}
}

func TestStorageCloseAndErrorPropagation(t *testing.T) {
	b, err := NewPersistentWithClock(1, t.TempDir(), time.Now)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	for id := range 2 {
		tp := TopicPartition{Topic: "orders", Partition: id}
		if err := b.AssignPartition(singleReplica(tp, b.ID)); err != nil {
			t.Fatal(err)
		}
		if _, err := b.Produce(tp, "k", "cached"); err != nil {
			t.Fatal(err)
		}
		if err := b.partitions[tp].Log.file.Close(); err != nil {
			t.Fatal(err)
		}
	}
	err = b.Close()
	if !errors.Is(err, ErrStorage) || !errors.Is(err, os.ErrClosed) {
		t.Fatalf("missing broker close errors: %v", err)
	}
	joined, ok := err.(interface{ Unwrap() []error })
	if !ok || len(joined.Unwrap()) != 2 {
		t.Fatalf("close did not collect both partition errors: %v", err)
	}
	for _, failure := range joined.Unwrap() {
		if !errors.Is(failure, ErrStorage) || !errors.Is(failure, os.ErrClosed) {
			t.Fatalf("unexpected partition close error: %v", failure)
		}
	}
	for tp, p := range b.partitions {
		if !p.Log.closed || !strings.Contains(err.Error(), tp.String()) {
			t.Fatalf("close missed partition %s: %v", tp, err)
		}
		if err := p.Close(); err != nil {
			t.Fatalf("repeated partition close = %v, want nil", err)
		}
	}
	if b.Close() != err {
		t.Fatal("repeated broker close changed result")
	}
	tp := TopicPartition{Topic: "orders"}
	if err := b.AssignPartition(singleReplica(tp, b.ID)); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	if _, err := b.Produce(tp, "", ""); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	l := b.partitions[tp].Log
	if _, err := l.Append("", ""); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatalf("repeated log close = %v, want nil", err)
	}
	if got, err := b.Fetch(tp, 0, 10); err != nil || len(got) != 1 || got[0].Value != "cached" {
		t.Fatalf("close discarded cache: %+v %v", got, err)
	}
}

func TestBrokerPropagatesAppendFailure(t *testing.T) {
	b, err := NewPersistentWithClock(1, t.TempDir(), time.Now)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	tp := TopicPartition{Topic: "x"}
	if err := b.AssignPartition(singleReplica(tp, b.ID)); err != nil {
		t.Fatal(err)
	}
	if err := b.partitions[tp].Log.file.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Produce(tp, "k", "v"); !errors.Is(err, ErrStorage) || !errors.Is(err, os.ErrClosed) {
		t.Fatalf("missing append failure: %v", err)
	}
	if got := b.State(); len(got) != 1 || got[0].LogEndOffset != 0 {
		t.Fatalf("failed produce advanced offset: %+v", got)
	}
	if err := b.Close(); !errors.Is(err, ErrStorage) || !errors.Is(err, os.ErrClosed) {
		t.Fatalf("missing close failure: %v", err)
	}
}

func TestConcurrentPersistentAppendAndClose(t *testing.T) {
	path := filepath.Join(t.TempDir(), "0.log")
	l := openTestLog(t, path)
	first := appendTestRecord(t, l, "k", "before close")
	const writers = 32
	start := make(chan struct{})
	succeeded := make(chan Record, writers)
	var wg sync.WaitGroup
	for range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			record, err := l.Append("k", "concurrent append")
			if err == nil {
				succeeded <- record
			} else if !errors.Is(err, ErrClosed) {
				t.Errorf("concurrent append = %v", err)
			}
		}()
	}
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if err := l.Close(); err != nil {
				t.Errorf("concurrent close = %v", err)
			}
		}()
	}
	close(start)
	wg.Wait()
	close(succeeded)
	want := map[int64]Record{first.Offset: first}
	for record := range succeeded {
		if _, duplicate := want[record.Offset]; duplicate {
			t.Fatalf("duplicate successful offset %d", record.Offset)
		}
		want[record.Offset] = record
	}
	cached, err := l.ReadFrom(0, writers+1)
	if err != nil || len(cached) != len(want) {
		t.Fatalf("cached records = %d, successful appends = %d; %v", len(cached), len(want), err)
	}
	for i, record := range cached {
		if expected, ok := want[int64(i)]; !ok || record != expected {
			t.Fatalf("record %d does not match successful append: %+v", i, record)
		}
	}
	recovered, err := openTestLog(t, path).ReadFrom(0, writers+1)
	if err != nil || !reflect.DeepEqual(recovered, cached) {
		t.Fatalf("successful appends did not survive close: %v", err)
	}
	if _, err := l.Append("", ""); !errors.Is(err, ErrClosed) {
		t.Fatalf("append after close: %v", err)
	}
}

func TestPersistentConstructorErrors(t *testing.T) {
	if _, err := NewPersistentWithClock(1, t.TempDir(), nil); !errors.Is(err, ErrInvalidClock) {
		t.Fatalf("nil clock = %v", err)
	}
	if _, err := NewPersistentWithClock(1, " ", time.Now); !errors.Is(err, ErrStorage) {
		t.Fatalf("blank data directory = %v", err)
	}
	path := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewPersistentWithClock(1, path, time.Now); !errors.Is(err, ErrStorage) {
		t.Fatalf("data directory is a file = %v", err)
	}
	if _, err := OpenLog(filepath.Join(path, "0.log")); !errors.Is(err, ErrStorage) {
		t.Fatalf("log parent is a file = %v", err)
	}
}

func TestRecoveredReplicaWriteAuthority(t *testing.T) {
	dir := t.TempDir()
	b := persistentBroker(t, 0, dir)
	leader := singleReplica(TopicPartition{Topic: "orders", Partition: 0}, 0)
	follower := PartitionMetadata{TopicPartition: TopicPartition{Topic: "orders", Partition: 1}, Leader: 1, Replicas: []BrokerID{1, 0}}
	orphan := singleReplica(TopicPartition{Topic: "orphan"}, 0)
	for _, m := range []PartitionMetadata{leader, follower, orphan} {
		if err := b.AssignPartition(m); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := b.Produce(leader.TopicPartition, "", "first"); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	b = persistentBroker(t, 0, dir)
	reject := func(tp TopicPartition) {
		t.Helper()
		if _, err := b.Produce(tp, "", "refused"); !errors.Is(err, ErrNotLeader) {
			t.Fatalf("produce %s: %v", tp, err)
		}
	}
	for _, m := range []PartitionMetadata{leader, follower, orphan} {
		reject(m.TopicPartition)
	}
	// A live assignment can arrive while the startup snapshot is in flight.
	if err := b.AssignPartition(follower); err != nil {
		t.Fatal(err)
	}
	stale := singleReplica(follower.TopicPartition, 0)
	if err := b.RestoreMetadata(ClusterMetadata{Partitions: []PartitionMetadata{leader, stale}}); err != nil {
		t.Fatal(err)
	}
	if off, err := b.Produce(leader.TopicPartition, "", "next"); off != 1 || err != nil {
		t.Fatalf("recovered leader: %d %v", off, err)
	}
	if err := b.AssignPartition(stale); !errors.Is(err, ErrAssignmentConflict) {
		t.Fatalf("conflicting assignment: %v", err)
	}
	// Changing the caller's replica slice must not alter the cached assignment.
	follower.Replicas[0] = 7
	if got := b.partitions[follower.TopicPartition].metadata.Replicas[0]; got != 1 {
		t.Fatalf("cached replica changed to %d", got)
	}
	reject(follower.TopicPartition)
	reject(orphan.TopicPartition)
	for _, tp := range []TopicPartition{follower.TopicPartition, orphan.TopicPartition} {
		result, err := b.FetchWithLEO(tp, 0, 1)
		if err != nil || len(result.Records) != 0 || result.LogEndOffset != 0 {
			t.Fatalf("rejected write changed %s: %+v %v", tp, result, err)
		}
	}
}
