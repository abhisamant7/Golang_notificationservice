package main

import (
    "context"
    "encoding/json"
    "fmt"
    "log"
    "net/http"
    "os"
    "strings"
    "time"

    "notify/internal"
)

func main() {
    // load env
    kafkaBrokers := os.Getenv("KAFKA_BROKERS")
    redisAddr := os.Getenv("REDIS_ADDR")
    redisPass := os.Getenv("REDIS_PASSWORD")
    pgHost := os.Getenv("PG_HOST")
    pgPort := os.Getenv("PG_PORT")
    pgUser := os.Getenv("PG_USER")
    pgPass := os.Getenv("PG_PASS")
    pgDB := os.Getenv("PG_DB")
    smtpHost := os.Getenv("SMTP_HOST")
    smtpPort := 587
    // Fallbacks / validation omitted for brevity

    // init stores
    kp, err := internal.NewKafkaProducer(kafkaBrokers)
    if err != nil {
        log.Fatalf("kafka producer: %v", err)
    }
    defer kp.Close()

    rs, err := internal.NewRedisStore(redisAddr, redisPass)
    if err != nil {
        log.Fatalf("redis: %v", err)
    }

    pgConn := fmt.Sprintf("postgres://%s:%s@%s:%s/%s?sslmode=disable", pgUser, pgPass, pgHost, pgPort, pgDB)
    pg, err := internal.NewPGStore(pgConn)
    if err != nil {
        log.Fatalf("pg: %v", err)
    }
    _ = pg

    // create scheduler
    scheduler := internal.NewScheduler(rs, kp)
    ctx, cancel := context.WithCancel(context.Background())
    defer cancel()
    go scheduler.Run(ctx)

    // sample endpoint
    http.HandleFunc("/v1/notifications", func(w http.ResponseWriter, r *http.Request) {
        if r.Method != http.MethodPost {
            http.Error(w, "only POST", http.StatusMethodNotAllowed)
            return
        }
        var req internal.NotificationRequest
        if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
            http.Error(w, err.Error(), http.StatusBadRequest)
            return
        }
        if req.RequestID == "" {
            req.RequestID = fmt.Sprintf("%d", time.Now().UnixNano())
        }
        if req.Recipient.UserID == "" {
            http.Error(w, "recipient.userId required", http.StatusBadRequest)
            return
        }
        // fetch prefs
        prefs, err := rs.GetPrefs(req.Recipient.UserID)
        if err != nil {
            // default allow all if prefs missing? Here return error
            http.Error(w, "user prefs not found", http.StatusBadRequest)
            return
        }
        // if scheduled, push to redis
        if req.Schedule != nil && req.Schedule.SendAt.After(time.Now()) {
            if err := rs.ScheduleNotification(&req); err != nil {
                http.Error(w, "scheduling failed: "+err.Error(), http.StatusInternalServerError)
                return
            }
            w.WriteHeader(http.StatusAccepted)
            json.NewEncoder(w).Encode(map[string]string{"status":"scheduled","requestId":req.RequestID})
            return
        }
        // immediate: for each channel check prefs and produce
        for _, ch := range req.Channels {
            if !contains(prefs.ChannelsByType[req.NotificationType], ch) {
                continue
            }
            if prefs.OptOut[ch] {
                continue
            }
            out := internal.OutgoingMessage{
                MessageID: req.RequestID,
                Channel: ch,
                Recipient: req.Recipient,
                Content: map[string]interface{}{
                    "subject": req.Message.Subject,
                    "body": req.Message.Body,
                    "sms": req.Message.SmsText,
                    "pushTitle": req.Message.PushTitle,
                    "pushBody": req.Message.PushBody,
                },
                Metadata: req.Metadata,
                CreatedAt: time.Now().UTC(),
            }
            b, _ := json.Marshal(out)
            key := []byte(req.Recipient.UserID)
            if err := kp.Produce("topic_"+ch, key, b); err != nil {
                log.Printf("produce error: %v", err)
            }
        }
        w.WriteHeader(http.StatusAccepted)
        json.NewEncoder(w).Encode(map[string]string{"status":"accepted","requestId":req.RequestID})
    })

    port := os.Getenv("PORT")
    if port == "" {
        port = "8080"
    }
    log.Printf("api listening on :%s", port)
    log.Fatal(http.ListenAndServe(":"+port, nil))
}

func contains(ss []string, e string) bool {
    for _, s := range ss {
        if s == e { return true }
    }
    return false
}
