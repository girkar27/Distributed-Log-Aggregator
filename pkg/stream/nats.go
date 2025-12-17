package stream

import (
	"context"
	"fmt"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const (
	StreamName   = "LOGS"
	SubjectName  = "LOGS.>"
	ConsumerName = "LOG_WORKER"
)

// Connect connects to NATS and returns a JetStream context.
func Connect(url string) (*nats.Conn, jetstream.JetStream, error) {
	nc, err := nats.Connect(url, nats.Name("LogAggregator"))
	if err != nil {
		return nil, nil, fmt.Errorf("failed to connect to nats: %w", err)
	}

	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return nil, nil, fmt.Errorf("failed to create jetstream context: %w", err)
	}

	return nc, js, nil
}

// EnsureStream creates the stream if it doesn't exist.
func EnsureStream(ctx context.Context, js jetstream.JetStream) error {
	// Check if stream exists
	_, err := js.Stream(ctx, StreamName)
	if err == nil {
		return nil
	}

	cfg := jetstream.StreamConfig{
		Name:      StreamName,
		Subjects:  []string{SubjectName},
		Storage:   jetstream.FileStorage,
		Retention: jetstream.WorkQueuePolicy, // Ensuring each log is processed once by a worker group
	}

	// Create stream
	_, err = js.CreateStream(ctx, cfg)
	if err != nil {
		return fmt.Errorf("failed to create stream: %w", err)
	}

	return nil
}

// CreateDurableConsumer creates a durable consumer for the worker.
func CreateDurableConsumer(ctx context.Context, js jetstream.JetStream) (jetstream.Consumer, error) {
	// Check if consumer exists first? Or just Update/Create.
	// CreateOrUpdateConsumer is safer.

	cfg := jetstream.ConsumerConfig{
		Durable:       ConsumerName,
		AckPolicy:     jetstream.AckExplicitPolicy, // We must ack manually after DB write
		FilterSubject: SubjectName,
	}

	cons, err := js.CreateOrUpdateConsumer(ctx, StreamName, cfg)
	if err != nil {
		return nil, fmt.Errorf("failed to create consumer: %w", err)
	}

	return cons, nil
}
