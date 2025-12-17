package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go/jetstream"
	"distributed-log-aggregator/config"
	"distributed-log-aggregator/pkg/model"
	"distributed-log-aggregator/pkg/stream"
)

const (
	WorkerCount = 5
	BatchSize   = 100
	BatchTimeout = 1 * time.Second
)

func main() {
	cfg := config.LoadConfig()

	// Connect to DB
	dbPool, err := pgxpool.New(context.Background(), cfg.DatabaseURL)
	if err != nil {
		log.Fatalf("Unable to connect to database: %v", err)
	}
	defer dbPool.Close()

	// Connect to NATS
	nc, js, err := stream.Connect(cfg.NATSUrl)
	if err != nil {
		log.Fatalf("Failed to connect to NATS: %v", err)
	}
	defer nc.Close()

	// Ensure Stream and Consumer
    // We assume stream is created by Ingestion or we ensure it here too just in case
    ctx := context.Background()
    if err := stream.EnsureStream(ctx, js); err != nil {
         log.Fatalf("Failed to ensure stream: %v", err)
    }

	cons, err := stream.CreateDurableConsumer(ctx, js)
	if err != nil {
		log.Fatalf("Failed to create consumer: %v", err)
	}

    // Channel for messages
    msgChan := make(chan jetstream.Msg, WorkerCount*BatchSize*2)

    // Start Workers
    var wg sync.WaitGroup
    for i := 0; i < WorkerCount; i++ {
        wg.Add(1)
        go worker(i, dbPool, msgChan, &wg)
    }

    
    consumeCtx, err := cons.Consume(func(msg jetstream.Msg) {
        msgChan <- msg
    })
    if err != nil {
        log.Fatalf("Failed to start consuming: %v", err)
    }
    defer consumeCtx.Stop()

	log.Printf("Storage Worker started. Listening for logs...")

    // graceful shutdown
    sigChan := make(chan os.Signal, 1)
    signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
    <-sigChan
    
    log.Println("Shutting down...")
    consumeCtx.Stop()
    close(msgChan)
    wg.Wait()
    log.Println("Shutdown complete.")
}

func worker(id int, db *pgxpool.Pool, msgs <-chan jetstream.Msg, wg *sync.WaitGroup) {
    defer wg.Done()
    
    batch := make([]jetstream.Msg, 0, BatchSize)
    ticker := time.NewTicker(BatchTimeout)
    defer ticker.Stop()

    flush := func() {
        if len(batch) == 0 {
            return
        }
        if err := processBatch(db, batch); err != nil {
            log.Printf("Worker %d: Failed to process batch: %v", id, err)
            // NAK all messages so they are redelivered
            for _, msg := range batch {
                msg.Nak()
            }
        } else {
            // ACK all messages
             for _, msg := range batch {
                msg.Ack()
            }
        }
        // Reset batch
        batch = batch[:0]
    }

    for {
        select {
        case msg, ok := <-msgs:
            if !ok {
                flush()
                return
            }
            batch = append(batch, msg)
            if len(batch) >= BatchSize {
                flush()
            }
        case <-ticker.C:
            flush()
        }
    }
}

func processBatch(db *pgxpool.Pool, msgs []jetstream.Msg) error {
    
    b := &pgx.Batch{}
    
    for _, msg := range msgs {
        var entry model.LogEntry
        if err := json.Unmarshal(msg.Data(), &entry); err != nil {
            log.Printf("Failed to unmarshal log: %v", err)
             continue
        }
        
        b.Queue("INSERT INTO logs (service_name, level, message, timestamp, metadata) VALUES ($1, $2, $3, $4, $5)",
            entry.ServiceName, entry.Level, entry.Message, entry.Timestamp, entry.Metadata)
    }
    
    if b.Len() == 0 {
        return nil
    }

    br := db.SendBatch(context.Background(), b)
    defer br.Close()
    
    for i := 0; i < b.Len(); i++ {
         _, err := br.Exec()
         if err != nil {
             return err
         }
    }
    
    return nil
}
