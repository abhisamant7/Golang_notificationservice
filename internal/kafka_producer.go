package internal

import (
	"log"
	"strings"
	"time"

	"github.com/IBM/sarama"
)

type KafkaProducer struct {
	async   sarama.SyncProducer
	brokers []string
}

func NewKafkaProducer(brokersCSV string) (*KafkaProducer, error) {
	brokers := strings.Split(brokersCSV, ",")
	cfg := sarama.NewConfig()
	cfg.Producer.Return.Successes = true
	cfg.Producer.RequiredAcks = sarama.WaitForLocal
	cfg.Producer.Retry.Max = 5
	cfg.Producer.Idempotent = true
	cfg.Net.DialTimeout = 10 * time.Second

	prod, err := sarama.NewSyncProducer(brokers, cfg)
	if err != nil {
		return nil, err
	}
	return &KafkaProducer{async: prod, brokers: brokers}, nil
}

func (kp *KafkaProducer) Produce(topic string, key []byte, payload []byte) error {
	msg := &sarama.ProducerMessage{
		Topic: topic,
		Key:   sarama.ByteEncoder(key),
		Value: sarama.ByteEncoder(payload),
	}
	partition, offset, err := kp.async.SendMessage(msg)
	if err != nil {
		return err
	}
	log.Printf("[kafka] produced topic=%s partition=%d offset=%d", topic, partition, offset)
	return nil
}

func (kp *KafkaProducer) Close() error {
	return kp.async.Close()
}
