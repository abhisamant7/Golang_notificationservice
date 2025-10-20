package internal

import "time"

type NotificationRequest struct {
    RequestID        string                 `json:"requestId"`
    Timestamp        time.Time              `json:"timestamp"`
    NotificationType string                 `json:"notificationType"`
    Channels         []string               `json:"channels"`
    Recipient        Recipient              `json:"recipient"`
    Message          MessagePayload         `json:"message"`
    Schedule         *Schedule              `json:"schedule,omitempty"`
    Metadata         map[string]interface{} `json:"metadata,omitempty"`
}

type Recipient struct {
    UserID      string `json:"userId"`
    Email       string `json:"email,omitempty"`
    Phone       string `json:"phone,omitempty"`
    DeviceToken string `json:"deviceToken,omitempty"`
}

type MessagePayload struct {
    Subject     string   `json:"subject,omitempty"`
    Body        string   `json:"body,omitempty"`
    SmsText     string   `json:"smsText,omitempty"`
    PushTitle   string   `json:"pushTitle,omitempty"`
    PushBody    string   `json:"pushBody,omitempty"`
    Attachments []string `json:"attachments,omitempty"`
}

type Schedule struct {
    SendAt time.Time `json:"sendAt"`
}

type OutgoingMessage struct {
    MessageID string                 `json:"messageId"`
    Channel   string                 `json:"channel"`
    Recipient Recipient              `json:"recipient"`
    Content   map[string]interface{} `json:"content"`
    Metadata  map[string]interface{} `json:"metadata"`
    CreatedAt time.Time              `json:"createdAt"`
}
