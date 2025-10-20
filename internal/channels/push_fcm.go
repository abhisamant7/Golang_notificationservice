package internal

import (
    "bytes"
    "encoding/json"
    "fmt"
    "net/http"
)

type FCMClient struct {
    ServerKey string
}

func (f *FCMClient) SendPush(deviceToken, title, body string) (string, error) {
    api := "https://fcm.googleapis.com/fcm/send"
    payload := map[string]interface{}{
        "to": deviceToken,
        "notification": map[string]string{
            "title": title,
            "body":  body,
        },
        // add data as needed
    }
    b, _ := json.Marshal(payload)
    req, _ := http.NewRequest("POST", api, bytes.NewBuffer(b))
    req.Header.Set("Authorization", "key="+f.ServerKey)
    req.Header.Set("Content-Type", "application/json")
    client := &http.Client{}
    resp, err := client.Do(req)
    if err != nil {
        return "", err
    }
    defer resp.Body.Close()
    if resp.StatusCode >= 200 && resp.StatusCode < 300 {
        return "fcm-ok", nil
    }
    return "", fmt.Errorf("fcm status=%d", resp.StatusCode)
}
