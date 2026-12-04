package proto

// TopicConfig describes the per-topic configuration knobs the broker honors.
// The values here are what producers and operators see; internal broker state
// (segments, indexes, partition runtime data) lives in the broker module.
//
// Account is the tenant that owns the topic. The broker stamps it from the
// creating Principal's holocron.account claim at CreateTopic time; clients
// cannot set it directly. An empty Account means the topic is unowned —
// visible only to operator (empty-account) Principals.
type TopicConfig struct {
	Name           string
	PartitionCount int32
	RetentionMs    int64
	SegmentBytes   int64
	Account        string
	// Compacted selects this topic for Kafka-style log compaction:
	// the broker's compaction sweeper (when enabled via
	// embed.WithCompaction) rewrites sealed segments to keep only
	// the latest record per key. Tombstones (nil-value records)
	// drop their key. The active segment is never compacted. Off
	// by default.
	Compacted bool
}

// PartitionRef identifies a partition within a topic. It is a stable address;
// nothing in proto holds the partition's runtime state.
type PartitionRef struct {
	Topic string
	Index int32
}
