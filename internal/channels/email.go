package internal

import (
    "crypto/tls"
    "fmt"
    "net"
    "net/smtp"
    "strings"
)

type SMTPClient struct {
    Host string
    Port int
    Username string
    Password string
    From string
}

func (s *SMTPClient) Send(to string, subject string, body string) error {
    addr := fmt.Sprintf("%s:%d", s.Host, s.Port)
    // Build message
    msg := []byte(fmt.Sprintf("From: %s\r\nTo: %s\r\nSubject: %s\r\nMIME-Version: 1.0\r\nContent-Type: text/html; charset=\"utf-8\"\r\n\r\n%s", s.From, to, subject, body))
    auth := smtp.PlainAuth("", s.Username, s.Password, s.Host)

    // Try direct TLS connection if port is 465 (implicit TLS)
    if s.Port == 465 {
        tlsconfig := &tls.Config{
            InsecureSkipVerify: false,
            ServerName: s.Host,
        }
        conn, err := tls.Dial("tcp", addr, tlsconfig)
        if err != nil {
            return err
        }
        c, err := smtp.NewClient(conn, s.Host)
        if err != nil {
            return err
        }
        defer c.Close()
        if err = c.Auth(auth); err != nil {
            return err
        }
        if err = c.Mail(s.From); err != nil {
            return err
        }
        if err = c.Rcpt(to); err != nil {
            return err
        }
        wc, err := c.Data()
        if err != nil {
            return err
        }
        _, err = wc.Write(msg)
        if err != nil {
            return err
        }
        err = wc.Close()
        if err != nil {
            return err
        }
        return c.Quit()
    }

    // otherwise use STARTTLS if available
    conn, err := net.Dial("tcp", addr)
    if err != nil {
        return err
    }
    client, err := smtp.NewClient(conn, s.Host)
    if err != nil {
        return err
    }
    defer client.Close()
    if ok, _ := client.Extension("STARTTLS"); ok {
        config := &tls.Config{ServerName: s.Host}
        if err = client.StartTLS(config); err != nil {
            return err
        }
    }

    if err = client.Auth(auth); err != nil {
        return err
    }
    if err = client.Mail(s.From); err != nil {
        return err
    }
    if err = client.Rcpt(to); err != nil {
        return err
    }
    w, err := client.Data()
    if err != nil {
        return err
    }
    _, err = w.Write(msg)
    if err != nil {
        return err
    }
    if err := w.Close(); err != nil {
        return err
    }
    return client.Quit()
}
