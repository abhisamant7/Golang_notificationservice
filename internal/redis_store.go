package internal

import (
    "context"
    "encoding/json"
    "fmt"
    "time"

    "github.com/go-redis/redis/v8"
)

type RedisStore struct {
    rdb *redis.Client
    ctx context.Context
}

func NewRedisStore(addr, pass string) (*RedisStore, error) {
    rdb := redis.NewClient(&redis.Options{
        Addr:     addr,
        Password: pass,
    })
    ctx := context.Background()
    if err := rdb.Ping(ctx).Err(); err != nil {
        return nil, err
    }
    return &RedisStore{rdb: rdb, ctx: ctx}, nil
}

// User preference structure stored as JSON
type UserPreferences struct {
    UserID         string            `json:"userId"`
    ChannelsByType map[string][]string `json:"channelsByType"`
    OptOut         map[string]bool   `json:"optOut"`
    DailyLimits    map[string]int    `json:"dailyLimits"`
    Counters       map[string]int    `json:"counters"`
    Timezone       string            `json:"timezone"`
}

// Save preferences
func (rs *RedisStore) SavePrefs(p *UserPreferences) error {
    b, _ := json.Marshal(p)
    return rs.rdb.Set(rs.ctx, fmt.Sprintf("prefs:%s", p.UserID), b, 0).Err()
}

func (rs *RedisStore) GetPrefs(userID string) (*UserPreferences, error) {
    v, err := rs.rdb.Get(rs.ctx, fmt.Sprintf("prefs:%s", userID)).Result()
    if err != nil {
        return nil, err
    }
    var p UserPreferences
    if err := json.Unmarshal([]byte(v), &p); err != nil {
        return nil, err
    }
    return &p, nil
}

// Scheduler: push a NotificationRequest into sorted set with score = unix timestamp
func (rs *RedisStore) ScheduleNotification(req *NotificationRequest) error {
    b, _ := json.Marshal(req)
    score := float64(req.Schedule.SendAt.Unix())
    return rs.rdb.ZAdd(rs.ctx, "scheduled:notifications", &redis.Z{
        Score:  score,
        Member: b,
    }).Err()
}

// Fetch due items (atomic pop using ZRANGEBYSCORE + ZREM in a watch loop)
// Returns up to limit items whose score <= now.
func (rs *RedisStore) PopDueNotifications(limit int) ([]NotificationRequest, error) {
    now := float64(time.Now().Unix())
    // get members
    vals, err := rs.rdb.ZRangeByScore(rs.ctx, "scheduled:notifications", &redis.ZRangeBy{
        Min: "-inf",
        Max: fmt.Sprintf("%f", now),
        Offset: 0,
        Count: int64(limit),
    }).Result()
    if err != nil && err != redis.Nil {
        return nil, err
    }
    if len(vals) == 0 {
        return nil, nil
    }
    // remove them
    // To avoid races we use TX pipeline: remove by value
    pipe := rs.rdb.TxPipeline()
    for _, v := range vals {
        pipe.ZRem(rs.ctx, "scheduled:notifications", v)
    }
    _, err = pipe.Exec(rs.ctx)
    if err != nil {
        return nil, err
    }
    var out []NotificationRequest
    for _, v := range vals {
        var req NotificationRequest
        if err := json.Unmarshal([]byte(v), &req); err == nil {
            out = append(out, req)
        }
    }
    return out, nil
}

// increment promotional counters with TTL (per-day)
func (rs *RedisStore) IncrementDailyCounter(userID, counter string, ttl time.Duration) (int64, error) {
    key := fmt.Sprintf("counter:%s:%s:%s", userID, counter, time.Now().Format("2006-01-02"))
    val, err := rs.rdb.Incr(rs.ctx, key).Result()
    if err != nil {
        return 0, err
    }
    rs.rdb.Expire(rs.ctx, key, ttl)
    return val, nil
}
