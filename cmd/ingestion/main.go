package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"

	"distributed-log-aggregator/config"
	"distributed-log-aggregator/pkg/model"
	"distributed-log-aggregator/pkg/stream"
)

func main() {
	cfg := config.LoadConfig()

	// Connect to NATS
	nc, js, err := stream.Connect(cfg.NATSUrl)
	if err != nil {
		log.Fatalf("Failed to connect to NATS: %v", err)
	}
	defer nc.Close()

	// Ensure Stream exists
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := stream.EnsureStream(ctx, js); err != nil {
		log.Fatalf("Failed to ensure stream: %v", err)
	}

	r := gin.Default()

	r.POST("/logs", func(c *gin.Context) {
		var entry model.LogEntry
		if err := c.ShouldBindJSON(&entry); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "Invalid log entry"})
			return
		}

		// Set timestamp if missing
		if entry.Timestamp.IsZero() {
			entry.Timestamp = time.Now()
		}

		// Serialize to JSON
		data, err := json.Marshal(entry)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to marshal log"})
			return
		}

		// Publish to NATS with context (for timeout/backpressure)
		// We use a short timeout to fail fast if NATS is overwhelmed
		pubCtx, pubCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer pubCancel()

		// Asynchronous publish could be used for higher throughput,
		// but synchronous Publish (or PublishAsync with Future.Get) ensures we know if it was accepted.
		// JetStream Publish is synchronous by default unless using async API.
		// We want backpressure, so if NATS is full, we want to know.

		_, err = js.Publish(pubCtx, stream.SubjectName, data)
		if err != nil {
			// Check for specific NATS errors if needed (e.g. stream full)
			log.Printf("Failed to publish to NATS: %v", err)
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "Service Unavailable - Backpressure"})
			return
		}

		c.Status(http.StatusAccepted)
	})

	log.Printf("Ingestion Service listening on port %s", cfg.Port)
	if err := r.Run(":" + cfg.Port); err != nil {
		log.Fatalf("Failed to start server: %v", err)
	}
}
