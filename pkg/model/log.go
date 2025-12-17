package model

import (
	"time"
)

// LogEntry represents a single log line to be processed.
type LogEntry struct {
	ServiceName string                 `json:"service_name"`
	Level       string                 `json:"level"`
	Message     string                 `json:"message"`
	Timestamp   time.Time              `json:"timestamp"`
	Metadata    map[string]interface{} `json:"metadata,omitempty"`
}
