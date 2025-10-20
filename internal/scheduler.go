package internal

import (
    "context"
    "encoding/json"
    "log"
    "time"
)

type Scheduler struct {
    redis *RedisStore
    kafka *KafkaProducer
    pollInterval time.Duration
}

func NewScheduler(rs *RedisStore, kp *KafkaProducer) *Scheduler {
    return &Scheduler{
        redis: rs, kafka: kp, pollInterval: 5 * time.Second,
    }
}

func (s *Scheduler) Run(ctx context.Context) {
    ticker := time.NewTicker(s.pollInterval)
    defer ticker.Stop()
    for {
        select {
        case <-ctx.Done():
            log.Println("[scheduler] stopped")
            return
        case <-ticker.C:
            items, err := s.redis.PopDueNotifications(100)
            if err != nil {
                log.Printf("[scheduler] pop error: %v", err)
                continue
            }
            for _, it := range items {
                // produce per channel
                for _, ch := range it.Channels {
                    out := OutgoingMessage{
                        MessageID: it.RequestID,
                        Channel: ch,
                        Recipient: it.Recipient,
                        Content: map[string]interface{}{
                            "subject": it.Message.Subject,
                            "body":    it.Message.Body,
                            "sms":     it.Message.SmsText,
                            "pushTitle": it.Message.PushTitle,
                            "pushBody": it.Message.PushBody,
                        },
                        Metadata: it.Metadata,
                        CreatedAt: time.Now().UTC(),
                    }
                    b, _ := json.Marshal(out)
                    topic := "topic_" + ch
                    // use recipient user id as key to partition by user
                    key := []byte(it.Recipient.UserID)
                    if err := s.kafka.Produce(topic, key, b); err != nil {
                        log.Printf("[scheduler] produce error: %v", err)
                    }
                }
            }
        }
    }
}
