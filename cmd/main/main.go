package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/gleb1600/provisioner-service/internal/config"
	"github.com/gleb1600/provisioner-service/internal/kafka"

	kafkago "github.com/segmentio/kafka-go"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("config: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	producer := kafka.NewProducer(cfg.KafkaBrokers, cfg.KafkaEventsTopic)
	defer producer.Close()

	if err := ensureTopic(cfg.KafkaBrokers[0], cfg.KafkaCommandsTopic); err != nil {
		log.Printf("topic ensure warning: %v", err)
	}

	consumer := kafka.NewConsumer(cfg.KafkaBrokers, cfg.KafkaCommandsTopic, cfg.KafkaGroupID, producer)
	defer consumer.Close()

	log.Printf("started: consuming %s, publishing %s", cfg.KafkaCommandsTopic, cfg.KafkaEventsTopic)

	go consumer.Run(ctx)

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	<-stop

	log.Println("shutting down...")
	cancel()
}

func ensureTopic(broker, topic string) error {
	conn, err := kafkago.Dial("tcp", broker)
	if err != nil {
		return err
	}
	defer conn.Close()

	return conn.CreateTopics(kafkago.TopicConfig{
		Topic:             topic,
		NumPartitions:     3,
		ReplicationFactor: 1,
	})
}
