package broker

type Partition struct {
	ID       int
	Log      *Log
	metadata *PartitionMetadata // protected by the owning broker's mutex
}

func NewPartition(id int) *Partition {
	return &Partition{
		ID:  id,
		Log: NewLog(),
	}
}

// OpenPartition opens or recovers the partition's persistent log.
func OpenPartition(id int, path string) (*Partition, error) {
	log, err := OpenLog(path)
	if err != nil {
		return nil, err
	}
	return &Partition{ID: id, Log: log}, nil
}

func (p *Partition) Append(key, value string) (Record, error) {
	return p.Log.Append(key, value)
}

// AppendReplica stores a record using the leader's offset and timestamp.
func (p *Partition) AppendReplica(record Record) error {
	return p.Log.AppendReplica(record)
}

// Close releases the log. Only the first call can return a close error.
func (p *Partition) Close() error { return p.Log.Close() }

func (p *Partition) ReadFrom(offset int64, maxRecords int) ([]Record, error) {
	return p.Log.ReadFrom(offset, maxRecords)
}
