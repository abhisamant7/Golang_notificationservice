package main

import (
    "context"
    "encoding/json"
    "fmt"
    "log"
    "os"
    "strings"
    "time"

    "notify/internal"
)

func main() {
    kafkaBrokers := os.Getenv("KAFKA_BROKERS")
    pgHost := os.Getenv("PG_HOST")
    pgPort := os.Getenv("PG_PORT")
    pgUser := os.Getenv("PG_USER")
    pgPass := os.Getenv("PG_PASS")
    pgDB := os.Getenv("PG_DB")
    redisAddr := os.Getenv("REDIS_ADDR")
    redisPass := os.Getenv("REDIS_PASSWORD")

    kpBrokers := strings.Split(kafkaBrokers, ",")
    // init pg
    pgConn := fmt.Sprintf("postgres://%s:%s@%s:%s/%s?sslmode=disable", pgUser, pgPass, pgHost, pgPort, pgDB)
    pg, err := internal.NewPGStore(pgConn)
    if err != nil {
        log.Fatalf("pg: %v", err)
    }
    // init redis
    rs, err := internal.NewRedisStore(redisAddr, redisPass)
    if err != nil {
        log.Fatalf("redis: %v", err)
    }

    // init providers
    smtpPort := 587
    smtpHost := os.Getenv("SMTP_HOST")
    smtpUser := os.Getenv("SMTP_USERNAME")
    smtpPass := os.Getenv("SMTP_PASSWORD")
    smtpFrom := os.Getenv("SMTP_FROM")
    smtpClient := &internal.SMTPClient{Host: smtpHost, Port: smtpPort, Username: smtpUser, Password: smtpPass, From: smtpFrom}

    twilio := &internal.TwilioClient{
        AccountSID: os.Getenv("TWILIO_ACCOUNT_SID"),
        AuthToken: os.Getenv("TWILIO_AUTH_TOKEN"),
        FromNumber: os.Getenv("TWILIO_FROM"),
    }

    fcm := &internal.FCMClient{ServerKey: os.Getenv("FCM_SERVER_KEY")}

    // start consumer groups for each channel
    // email
    go func() {
        err := internal.StartConsumerGroup(kpBrokers, "group_email", []string{"topic_email"}, func(msg []byte) error {
            var out internal.OutgoingMessage
            if err := json.Unmarshal(msg, &out); err != nil {
                return err
            }
            // idempotency check
            delivered, err := pg.IsDelivered(out.MessageID, out.Channel)
            if err != nil { return err }
            if delivered {
                return nil
            }
            // attempt send
            attempts := 0
            maxRetries := 3
            var lastErr error
            for attempts < maxRetries {
                attempts++
                subj := toStr(out.Content["subject"])
                body := toStr(out.Content["body"])
                if out.Recipient.Email == "" {
                    lastErr = fmt.Errorf("no recipient email")
                } else {
                    if err := smtpClient.Send(out.Recipient.Email, subj, body); err != nil {
                        lastErr = err
                    } else {
                        // success
                        dl := internal.DeliveryLog{
                            MessageID: out.MessageID, Channel: out.Channel, RecipientID: out.Recipient.UserID,
                            Status: "success", Attempts: attempts,
                        }
                        _ = pg.UpsertDeliveryLog(dl)
                        return nil
                    }
                }
                time.Sleep(time.Duration(attempts*attempts) * time.Second)
            }
            // mark failed
            errStr := ""
            if lastErr != nil { errStr = lastErr.Error() }
            dl := internal.DeliveryLog{
                MessageID: out.MessageID, Channel: out.Channel, RecipientID: out.Recipient.UserID,
                Status: "failed", Attempts: attempts, LastError: &errStr,
            }
            _ = pg.UpsertDeliveryLog(dl)
            return lastErr
        })
        if err != nil {
            log.Fatalf("email consumer: %v", err)
        }
    }()

    // sms
    go func() {
        err := internal.StartConsumerGroup(kpBrokers, "group_sms", []string{"topic_sms"}, func(msg []byte) error {
            var out internal.OutgoingMessage
            if err := json.Unmarshal(msg, &out); err != nil {
                return err
            }
            delivered, err := pg.IsDelivered(out.MessageID, out.Channel)
            if err != nil { return err }
            if delivered { return nil }

            attempts := 0
            maxRetries := 3
            var lastErr error
            for attempts < maxRetries {
                attempts++
                text := toStr(out.Content["sms"])
                if out.Recipient.Phone == "" {
                    lastErr = fmt.Errorf("no recipient phone")
                } else {
                    if _, err := twilio.SendSMS(out.Recipient.Phone, text); err != nil {
                        lastErr = err
                    } else {
                        dl := internal.DeliveryLog{MessageID: out.MessageID, Channel: out.Channel, RecipientID: out.Recipient.UserID, Status: "success", Attempts: attempts}
                        _ = pg.UpsertDeliveryLog(dl)
                        return nil
                    }
                }
                time.Sleep(time.Duration(attempts*attempts) * time.Second)
            }
            errStr := ""
            if lastErr != nil { errStr = lastErr.Error() }
            dl := internal.DeliveryLog{MessageID: out.MessageID, Channel: out.Channel, RecipientID: out.Recipient.UserID, Status: "failed", Attempts: attempts, LastError: &errStr}
            _ = pg.UpsertDeliveryLog(dl)
            return lastErr
        })
        if err != nil { log.Fatalf("sms consumer: %v", err) }
    }()

    // push
    go func() {
        err := internal.StartConsumerGroup(kpBrokers, "group_push", []string{"topic_push"}, func(msg []byte) error {
            var out internal.OutgoingMessage
            if err := json.Unmarshal(msg, &out); err != nil {
                return err
            }
            delivered, err := pg.IsDelivered(out.MessageID, out.Channel)
            if err != nil { return err }
            if delivered { return nil }

            attempts := 0
            maxRetries := 3
            var lastErr error
            for attempts < maxRetries {
                attempts++
                title := toStr(out.Content["pushTitle"])
                body := toStr(out.Content["pushBody"])
                if out.Recipient.DeviceToken == "" {
                    lastErr = fmt.Errorf("no device token")
                } else {
                    if _, err := fcm.SendPush(out.Recipient.DeviceToken, title, body); err != nil {
                        lastErr = err
                    } else {
                        dl := internal.DeliveryLog{MessageID: out.MessageID, Channel: out.Channel, RecipientID: out.Recipient.UserID, Status: "success", Attempts: attempts}
                        _ = pg.UpsertDeliveryLog(dl)
                        return nil
                    }
                }
                time.Sleep(time.Duration(attempts*attempts) * time.Second)
            }
            errStr := ""
            if lastErr != nil { errStr = lastErr.Error() }
            dl := internal.DeliveryLog{MessageID: out.MessageID, Channel: out.Channel, RecipientID: out.Recipient.UserID, Status: "failed", Attempts: attempts, LastError: &errStr}
            _ = pg.UpsertDeliveryLog(dl)
            return lastErr
        })
        if err != nil { log.Fatalf("push consumer: %v", err) }
    }()

    // block main
    select {}
}

func toStr(v interface{}) string {
    if v == nil { return "" }
    if s, ok := v.(string); ok { return s }
    return fmt.Sprintf("%v", v)
}
