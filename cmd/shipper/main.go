package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"distributed-log-aggregator/pkg/model"
)

var (
	ingestionURL string
	serviceName  string
	sentCount    int64 // Atomic counter
)

func main() {
	flag.StringVar(&ingestionURL, "ingestion-url", "http://localhost:8080", "Ingestion Service URL")
	flag.StringVar(&serviceName, "service", "payment-service", "Service Name to simulate")
	flag.Parse()

	log.Printf("Starting Log Shipper for %s targeting %s", serviceName, ingestionURL)

	logChan := make(chan model.LogEntry, 1000)

	// generator: simulates application logs
	go generateLogs(logChan)

	// Setup graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	// Run shipper in a goroutine so we can wait for signal
	go shipLogs(logChan)

	// Wait for termination signal
	<-sigChan
	fmt.Println("\nStopping Log Shipper...")
	fmt.Printf("Total logs sent: %d\n", atomic.LoadInt64(&sentCount))
	os.Exit(0)
}

func generateLogs(ch chan<- model.LogEntry) {
	levels := []string{"INFO", "WARN", "ERROR", "DEBUG"}
	msgs := []string{"User logged in", "Payment failed", "Database timeout", "Cache miss", "Request processed"}

	for {
		// Simulate random interval
		time.Sleep(time.Duration(rand.Intn(500)) * time.Millisecond)

		entry := model.LogEntry{
			ServiceName: serviceName,
			Level:       levels[rand.Intn(len(levels))],
			Message:     msgs[rand.Intn(len(msgs))],
			Timestamp:   time.Now(),
			Metadata:    map[string]interface{}{"request_id": rand.Int(), "region": "us-east-1"},
		}

		ch <- entry
	}
}

func shipLogs(ch <-chan model.LogEntry) {
	client := &http.Client{Timeout: 5 * time.Second}

	for entry := range ch {
		if sendWithBackoff(client, entry) {
			atomic.AddInt64(&sentCount, 1)
		}
	}
}

func sendWithBackoff(client *http.Client, entry model.LogEntry) bool {
	data, _ := json.Marshal(entry)

	backoff := 100 * time.Millisecond
	maxBackoff := 5 * time.Second

	for {
		resp, err := client.Post(ingestionURL+"/logs", "application/json", bytes.NewBuffer(data))
		if err != nil {
			log.Printf("Error sending log: %v. Retrying in %v...", err, backoff)
		} else {
			defer resp.Body.Close()
			if resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusAccepted {
				// Success
				return true
			}
			if resp.StatusCode == http.StatusServiceUnavailable {
				log.Printf("503 Received (Backpressure). Retrying in %v...", backoff)
			} else {
				log.Printf("Unexpected status: %d. Dropping log.", resp.StatusCode)
				return false
			}
		}

		time.Sleep(backoff)
		backoff *= 2
		if backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
}
