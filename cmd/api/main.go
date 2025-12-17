package main

import (
	"context"
	"log"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5/pgxpool"
	"distributed-log-aggregator/config"
	"distributed-log-aggregator/pkg/model"
)

func main() {
	cfg := config.LoadConfig()

	// Connect to DB
	dbPool, err := pgxpool.New(context.Background(), cfg.DatabaseURL)
	if err != nil {
		log.Fatalf("Unable to connect to database: %v", err)
	}
	defer dbPool.Close()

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

	log.Printf("Query API listening on port %s", cfg.Port)
	if err := r.Run(":" + cfg.Port); err != nil {
		log.Fatalf("Failed to start server: %v", err)
	}
}
