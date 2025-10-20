package internal

import (
    "context"
    _ "fmt"
    "time"

    "github.com/jackc/pgx/v5/pgxpool"
)

type PGStore struct {
    pool *pgxpool.Pool
    ctx  context.Context
}

func NewPGStore(conn string) (*PGStore, error) {
    ctx := context.Background()
    pool, err := pgxpool.New(ctx, conn)
    if err != nil {
        return nil, err
    }
    return &PGStore{pool: pool, ctx: ctx}, nil
}

type DeliveryLog struct {
    MessageID   string
    Channel     string
    RecipientID string
    Status      string
    Attempts    int
    LastError   *string
    CreatedAt   time.Time
    UpdatedAt   time.Time
}

func (p *PGStore) UpsertDeliveryLog(dl DeliveryLog) error {
    // upsert by primary key (message_id, channel)
    q := `INSERT INTO delivery_logs (message_id, channel, recipient_id, status, attempts, last_error, created_at, updated_at)
          VALUES ($1,$2,$3,$4,$5,$6,now(),now())
          ON CONFLICT (message_id, channel) DO UPDATE SET
            status = EXCLUDED.status,
            attempts = delivery_logs.attempts + EXCLUDED.attempts,
            last_error = EXCLUDED.last_error,
            updated_at = now()`
    _, err := p.pool.Exec(p.ctx, q, dl.MessageID, dl.Channel, dl.RecipientID, dl.Status, dl.Attempts, dl.LastError)
    if err != nil {
        return err
    }
    return nil
}

func (p *PGStore) IsDelivered(messageID, channel string) (bool, error) {
    q := `SELECT status FROM delivery_logs WHERE message_id=$1 AND channel=$2`
    var status string
    err := p.pool.QueryRow(p.ctx, q, messageID, channel).Scan(&status)
    if err != nil {
        // if not found
        return false, nil
    }
    return status == "success", nil
}
