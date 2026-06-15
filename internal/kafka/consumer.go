package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"sync"
	"time"

	"github.com/gleb1600/provisioner-service/internal/domain"
	"github.com/google/uuid"
	kafkago "github.com/segmentio/kafka-go"
)

type Consumer struct {
	reader    *kafkago.Reader
	producer  *Producer
	processed map[string]bool
	mu        sync.Mutex
}

func NewConsumer(brokers []string, topic, groupID string, producer *Producer) *Consumer {
	return &Consumer{
		reader: kafkago.NewReader(kafkago.ReaderConfig{
			Brokers:  brokers,
			Topic:    topic,
			GroupID:  groupID,
			MinBytes: 1,
			MaxBytes: 10e6,
		}),
		producer:  producer,
		processed: make(map[string]bool),
	}
}

func (c *Consumer) Run(ctx context.Context) {
	for {
		msg, err := c.reader.ReadMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("consumer read error: %v", err)
			continue
		}

		if err := c.handle(ctx, msg); err != nil {
			log.Printf("consumer handle error: %v", err)
		}
	}
}

func (c *Consumer) handle(ctx context.Context, msg kafkago.Message) error {
	var cmd domain.VMCommand
	if err := json.Unmarshal(msg.Value, &cmd); err != nil {
		return fmt.Errorf("unmarshal command: %w", err)
	}

	c.mu.Lock()
	seen := c.processed[cmd.CommandID.String()]
	if !seen {
		c.processed[cmd.CommandID.String()] = true
	}
	c.mu.Unlock()

	if seen {
		log.Printf("duplicate command %s, skipping", cmd.CommandID)
		return nil
	}

	log.Printf("processing command %s: action=%s vm=%s", cmd.CommandID, cmd.Action, cmd.VMID)

	// имитация обработки vm
	delay := time.Duration(3000+rand.Intn(2000)) * time.Millisecond

	select {
	case <-time.After(delay):
	case <-ctx.Done():
		return ctx.Err()
	}

	event := domain.VMEvent{
		EventID:    uuid.New(),
		CommandID:  cmd.CommandID,
		VMID:       cmd.VMID,
		Action:     cmd.Action,
		Status:     "completed",
		OccurredAt: time.Now().UTC(),
	}

	if err := c.producer.PublishEvent(ctx, event); err != nil {
		return fmt.Errorf("publish event: %w", err)
	}

	log.Printf("published event for command %s: action=%s status=completed", cmd.CommandID, cmd.Action)
	return nil
}

func (c *Consumer) Close() error {
	return c.reader.Close()
}
