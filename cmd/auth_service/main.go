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
	flag.StringVar(&serviceName, "service", "auth-service", "Service Name")
	flag.Parse()

	log.Printf("Starting Auth Service Simulation targeting %s", ingestionURL)

	logChan := make(chan model.LogEntry, 1000)

	go generateLogs(logChan)

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go shipLogs(logChan)

	<-sigChan
	fmt.Println("\nStopping Auth Service...")
	fmt.Printf("Total logs sent: %d\n", atomic.LoadInt64(&sentCount))
	os.Exit(0)
}

func generateLogs(ch chan<- model.LogEntry) {
	levels := []string{"INFO", "INFO", "INFO", "WARN", "ERROR", "DEBUG"}
	msgs := []string{
		"User %s logged in",
		"Token refreshed for user %s",
		"Password reset requested for %s",
		"Invalid login attempt for %s",
		"Account locked for %s",
		"AuthZ check for resource /admin",
	}
	users := []string{"alice", "bob", "charlie", "dave", "admin"}

	for {
		time.Sleep(time.Duration(rand.Intn(200)+50) * time.Millisecond) // Faster than orders

		msgIdx := rand.Intn(len(msgs))
		user := users[rand.Intn(len(users))]
		msg := fmt.Sprintf(msgs[msgIdx], user)

		entry := model.LogEntry{
			ServiceName: serviceName,
			Level:       levels[rand.Intn(len(levels))],
			Message:     msg,
			Timestamp:   time.Now(),
			Metadata:    map[string]interface{}{"user": user, "ip": fmt.Sprintf("192.168.1.%d", rand.Intn(255))},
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
