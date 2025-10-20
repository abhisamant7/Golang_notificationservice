-- delivery_logs: one row per message per channel attempt / final state
CREATE TABLE IF NOT EXISTS delivery_logs (
  message_id TEXT NOT NULL,
  channel TEXT NOT NULL,
  recipient_id TEXT,
  provider_message_id TEXT,
  status TEXT NOT NULL, -- pending, success, failed
  attempts INT DEFAULT 0,
  last_error TEXT,
  created_at TIMESTAMP WITH TIME ZONE DEFAULT now(),
  updated_at TIMESTAMP WITH TIME ZONE DEFAULT now(),
  PRIMARY KEY (message_id, channel)
);

CREATE INDEX IF NOT EXISTS idx_delivery_logs_status ON delivery_logs(status);
