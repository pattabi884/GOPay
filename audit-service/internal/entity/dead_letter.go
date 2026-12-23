package entity

import (
	"encoding/json"
	"time"
)

// DeadLetter is a message some consumer gave up on.
type DeadLetter struct {
	ID                int64           `json:"id"`
	DLQPartition      int             `json:"dlq_partition"`
	DLQOffset         int64           `json:"dlq_offset"`
	Consumer          string          `json:"consumer"`
	OriginalTopic     string          `json:"original_topic"`
	OriginalPartition int             `json:"original_partition"`
	OriginalOffset    int64           `json:"original_offset"`
	Reason            string          `json:"reason"`
	Error             string          `json:"error"`
	Body              json.RawMessage `json:"body"`
	RecordedAt        time.Time       `json:"recorded_at"`
}
