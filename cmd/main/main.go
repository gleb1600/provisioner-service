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

	vmProducer := kafka.NewProducer(cfg.KafkaBrokers, cfg.KafkaVMEventsTopic)
	defer vmProducer.Close()

	diskProducer := kafka.NewProducer(cfg.KafkaBrokers, cfg.KafkaDiskEventsTopic)
	defer diskProducer.Close()

	if err := ensureTopic(cfg.KafkaBrokers[0], cfg.KafkaVMCommandsTopic); err != nil {
		log.Printf("topic ensure warning: %v", err)
	}

	if err := ensureTopic(cfg.KafkaBrokers[0], cfg.KafkaDiskCommandsTopic); err != nil {
		log.Printf("topic ensure warning: %v", err)
	}

	vmConsumer := kafka.NewConsumer(cfg.KafkaBrokers, cfg.KafkaVMCommandsTopic, cfg.KafkaGroupID, vmProducer, kafka.VMHandler)
	defer vmConsumer.Close()

	log.Printf("started: consuming %s, publishing %s", cfg.KafkaVMCommandsTopic, cfg.KafkaVMEventsTopic)

	diskConsumer := kafka.NewConsumer(cfg.KafkaBrokers, cfg.KafkaDiskCommandsTopic, cfg.KafkaGroupID, diskProducer, kafka.DiskHandler)
	defer diskConsumer.Close()

	log.Printf("started: consuming %s, publishing %s", cfg.KafkaDiskCommandsTopic, cfg.KafkaDiskEventsTopic)

	go vmConsumer.Run(ctx)
	go diskConsumer.Run(ctx)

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
