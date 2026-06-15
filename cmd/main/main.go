package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/gleb1600/provisioner-service/internal/config"
	"github.com/gleb1600/provisioner-service/internal/kafka"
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
