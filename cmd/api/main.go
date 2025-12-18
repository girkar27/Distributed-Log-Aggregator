package main

import (
	"context"
	"io"
	"log"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"

	"distributed-log-aggregator/config"
	"distributed-log-aggregator/pkg/model"
	"distributed-log-aggregator/pkg/stream"
)

func main() {
	cfg := config.LoadConfig()

	// Connect to DB
	dbPool, err := pgxpool.New(context.Background(), cfg.DatabaseURL)
	if err != nil {
		log.Fatalf("Unable to connect to database: %v", err)
	}
	defer dbPool.Close()

	// Connect to NATS for streaming
	nc, _, err := stream.Connect(cfg.NATSUrl)
	if err != nil {
		log.Fatalf("Failed to connect to NATS: %v", err)
	}
	defer nc.Close()

	r := gin.Default()

	// Load templates
	r.LoadHTMLGlob("cmd/api/templates/*")

	// UI Route
	r.GET("/", func(c *gin.Context) {
		c.HTML(http.StatusOK, "index.html", gin.H{})
	})

	// API Route
	r.GET("/api/logs", func(c *gin.Context) {
		service := c.Query("service")
		limit := c.DefaultQuery("limit", "50")

		query := "SELECT service_name, level, message, timestamp, metadata FROM logs"
		args := []interface{}{}

		if service != "" {
			query += " WHERE service_name = $1"
			args = append(args, service)
		}

		query += " ORDER BY timestamp DESC LIMIT " + limit

		rows, err := dbPool.Query(context.Background(), query, args...)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": "Database error"})
			return
		}
		defer rows.Close()

		logs := []model.LogEntry{}
		for rows.Next() {
			var l model.LogEntry
			// Metadata is JSONB, mapped to map[string]interface{}
			err := rows.Scan(&l.ServiceName, &l.Level, &l.Message, &l.Timestamp, &l.Metadata)
			if err != nil {
				log.Printf("Scan error: %v", err)
				continue
			}
			logs = append(logs, l)
		}

		c.JSON(http.StatusOK, logs)
	})

	// SSE Real-time Stream
	r.GET("/api/stream", func(c *gin.Context) {
		c.Header("Content-Type", "text/event-stream")
		c.Header("Cache-Control", "no-cache")
		c.Header("Connection", "keep-alive")

		// Create a channel to receive messages from NATS subscription
		msgChan := make(chan *nats.Msg, 100)

		// Ephemeral consumer/subscription
		sub, err := nc.Subscribe("LOGS.>", func(m *nats.Msg) {
			msgChan <- m
		})
		if err != nil {
			log.Printf("Failed to subscribe: %v", err)
			return
		}
		defer sub.Unsubscribe()

		clientGone := c.Writer.CloseNotify()

		c.Stream(func(w io.Writer) bool {
			select {
			case <-clientGone:
				return false
			case m := <-msgChan:
				c.SSEvent("log", string(m.Data))
				return true
			case <-time.After(10 * time.Second):
				// Keep-alive
				c.SSEvent("ping", "pong")
				return true
			}
		})
	})

	log.Printf("Query API listening on port %s", cfg.Port)
	if err := r.Run(":" + cfg.Port); err != nil {
		log.Fatalf("Failed to start server: %v", err)
	}
}
