package internal

import (
    "bytes"
    "fmt"
    "net/http"
    "net/url"
)

type TwilioClient struct {
    AccountSID string
    AuthToken  string
    FromNumber string
}

func (t *TwilioClient) SendSMS(to, body string) (string, error) {
    api := fmt.Sprintf("https://api.twilio.com/2010-04-01/Accounts/%s/Messages.json", t.AccountSID)
    data := url.Values{}
    data.Set("To", to)
    data.Set("From", t.FromNumber)
    data.Set("Body", body)

    req, _ := http.NewRequest("POST", api, bytes.NewBufferString(data.Encode()))
    req.SetBasicAuth(t.AccountSID, t.AuthToken)
    req.Header.Add("Content-Type", "application/x-www-form-urlencoded")

    client := &http.Client{}
    resp, err := client.Do(req)
    if err != nil {
        return "", err
    }
    defer resp.Body.Close()
    if resp.StatusCode >= 200 && resp.StatusCode < 300 {
        // in production parse JSON to return provider message id
        return "twilio-ok", nil
    }
    return "", fmt.Errorf("twilio error status=%d", resp.StatusCode)
}
