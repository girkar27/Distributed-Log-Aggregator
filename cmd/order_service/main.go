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
	sentCount    int64
)

func main() {
	flag.StringVar(&ingestionURL, "ingestion-url", "http://localhost:8080", "Ingestion Service URL")
	flag.StringVar(&serviceName, "service", "order-service", "Service Name")
	flag.Parse()

	log.Printf("Starting Order Service Simulation targeting %s", ingestionURL)

	logChan := make(chan model.LogEntry, 1000)

	go generateLogs(logChan)

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go shipLogs(logChan)

	<-sigChan
	fmt.Println("\nStopping Order Service...")
	fmt.Printf("Total logs sent: %d\n", atomic.LoadInt64(&sentCount))
	os.Exit(0)
}

func generateLogs(ch chan<- model.LogEntry) {
	levels := []string{"INFO", "INFO", "INFO", "WARN", "ERROR"}
	msgs := []string{
		"Order created",
		"Order #%d payment processing",
		"Order #%d shipped",
		"Inventory check failed for item #%d",
		"Order #%d cancelled due to fraud",
	}

	for {
		time.Sleep(time.Duration(rand.Intn(400)+100) * time.Millisecond)

		msgIdx := rand.Intn(len(msgs))
		msg := msgs[msgIdx]

		// Format message with random ID if it has a placeholder
		if msgIdx > 0 {
			msg = fmt.Sprintf(msg, rand.Intn(10000))
		}

		entry := model.LogEntry{
			ServiceName: serviceName,
			Level:       levels[rand.Intn(len(levels))],
			Message:     msg,
			Timestamp:   time.Now(),
			Metadata:    map[string]interface{}{"order_id": rand.Intn(10000), "region": "eu-west-1"},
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
	backoff := 50 * time.Millisecond
	maxBackoff := 2 * time.Second

	for {
		resp, err := client.Post(ingestionURL+"/logs", "application/json", bytes.NewBuffer(data))
		if err != nil {
			log.Printf("Connection error: %v", err)
		} else {
			defer resp.Body.Close()
			if resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusAccepted {
				return true
			}
		}

		time.Sleep(backoff)
		backoff *= 2
		if backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
}
