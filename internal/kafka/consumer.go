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
	handler   func(ctx context.Context, msg kafkago.Message) ([]byte, []byte, error)
}

func NewConsumer(brokers []string, topic, groupID string, producer *Producer, handler func(ctx context.Context, msg kafkago.Message) ([]byte, []byte, error)) *Consumer {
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
		handler:   handler,
	}
}

func VMHandler(ctx context.Context, msg kafkago.Message) ([]byte, []byte, error) {
	var cmd domain.VMCommand
	if err := json.Unmarshal(msg.Value, &cmd); err != nil {
		return nil, nil, fmt.Errorf("unmarshal command: %w", err)
	}

	log.Printf("processing command %s: action=%s vm=%s", cmd.CommandID, cmd.Action, cmd.VMID)

	// имитация обработки vm
	delay := time.Duration(3000+rand.Intn(2000)) * time.Millisecond

	select {
	case <-time.After(delay):
	case <-ctx.Done():
		return nil, nil, ctx.Err()
	}

	event := domain.VMEvent{
		EventID:    uuid.New(),
		CommandID:  cmd.CommandID,
		VMID:       cmd.VMID,
		Action:     cmd.Action,
		Status:     "completed",
		OccurredAt: time.Now().UTC(),
	}

	payload, err := json.Marshal(event)
	if err != nil {
		return nil, nil, fmt.Errorf("marshal event: %w", err)
	}

	return payload, []byte(event.VMID.String()), nil
	//log.Printf("published event for command %s: action=%s status=completed", cmd.CommandID, cmd.Action)
}

func DiskHandler(ctx context.Context, msg kafkago.Message) ([]byte, []byte, error) {
	var cmd domain.DiskCommand
	if err := json.Unmarshal(msg.Value, &cmd); err != nil {
		return nil, nil, fmt.Errorf("unmarshal command: %w", err)
	}

	// тут проверить обработало ли

	log.Printf("processing command %s: action=%s disk=%s", cmd.CommandID, cmd.Action, cmd.DiskID)

	// имитация обработки disk
	delay := time.Duration(3000+rand.Intn(2000)) * time.Millisecond

	select {
	case <-time.After(delay):
	case <-ctx.Done():
		return nil, nil, ctx.Err()
	}

	event := domain.DiskEvent{
		EventID:    uuid.New(),
		CommandID:  cmd.CommandID,
		DiskID:     cmd.DiskID,
		VMID:       cmd.VMID,
		Action:     cmd.Action,
		Status:     "completed",
		OccurredAt: time.Now().UTC(),
	}

	payload, err := json.Marshal(event)
	if err != nil {
		return nil, nil, fmt.Errorf("marshal event: %w", err)
	}

	return payload, []byte(event.DiskID.String()), nil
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

		payload, mgsKey, err := c.handler(ctx, msg)
		if err != nil {
			log.Printf("consumer handle error: %v", err)
			continue
		}

		err = c.producer.writer.WriteMessages(ctx, kafkago.Message{
			Key:   mgsKey,
			Value: payload,
		})
		if err != nil {
			log.Printf("producer error: %v", err)
			continue
		}
	}
}

func (c *Consumer) Close() error {
	return c.reader.Close()
}
