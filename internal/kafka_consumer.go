package internal

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/IBM/sarama"
)

type ConsumerHandler struct {
	ready   chan bool
	process func(msg []byte) error
}

func (h *ConsumerHandler) Setup(s sarama.ConsumerGroupSession) error {
	close(h.ready)
	return nil
}

func (h *ConsumerHandler) Cleanup(s sarama.ConsumerGroupSession) error {
	return nil
}

func (h *ConsumerHandler) ConsumeClaim(sess sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for message := range claim.Messages() {
		if err := h.process(message.Value); err == nil {
			sess.MarkMessage(message, "")
		} else {
			log.Printf("[consumer] process error: %v", err)
			// do not mark -> will retry depending on consumer config / DLQ policy
		}
	}
	return nil
}

func StartConsumerGroup(brokers []string, groupID string, topics []string, process func(msg []byte) error) error {
	cfg := sarama.NewConfig()
	cfg.Version = sarama.V2_1_0_0
	cfg.Consumer.Group.Rebalance.Strategy = sarama.BalanceStrategyRange
	cfg.Consumer.Offsets.Initial = sarama.OffsetNewest
	client, err := sarama.NewConsumerGroup(brokers, groupID, cfg)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(context.Background())
	handler := &ConsumerHandler{
		ready:   make(chan bool),
		process: process,
	}

	go func() {
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
		<-sig
		cancel()
	}()

	for {
		if err := client.Consume(ctx, topics, handler); err != nil {
			log.Printf("[consumer] error: %v", err)
			time.Sleep(2 * time.Second)
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		handler.ready = make(chan bool)
	}
}
