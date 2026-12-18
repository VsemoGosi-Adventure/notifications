package push

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"
)

type result struct {
	ticket, reason string
	retry          bool
}
type Expo struct {
	BaseURL, AccessToken string
	Client               *http.Client
}
type message struct {
	To    string            `json:"to"`
	Title string            `json:"title"`
	Body  string            `json:"body"`
	Data  map[string]string `json:"data"`
}
type providerResult struct {
	Status  string `json:"status"`
	ID      string `json:"id"`
	Details struct {
		Error string `json:"error"`
	} `json:"details"`
}

func classify(p providerResult) result {
	if p.Status == "ok" {
		return result{ticket: p.ID}
	}
	switch p.Details.Error {
	case "DeviceNotRegistered":
		return result{reason: "device_not_registered"}
	case "MessageRateExceeded":
		return result{reason: "rate", retry: true}
	case "MessageTooBig":
		return result{reason: "message_too_big"}
	case "InvalidCredentials", "MismatchSenderId":
		return result{reason: "provider_credentials"}
	}
	return result{reason: "invalid_provider_response"}
}
func (e Expo) call(ctx context.Context, path string, v any, out any) result {
	b, err := json.Marshal(v)
	if err != nil {
		return result{reason: "invalid_request"}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(e.BaseURL, "/")+path, bytes.NewReader(b))
	if err != nil {
		return result{reason: "invalid_endpoint"}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	if e.AccessToken != "" {
		req.Header.Set("Authorization", "Bearer "+e.AccessToken)
	}
	client := e.Client
	if client == nil {
		client = &http.Client{Timeout: 7 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	}
	res, err := client.Do(req)
	if err != nil {
		return result{reason: "network", retry: true}
	}
	defer res.Body.Close()
	if res.StatusCode == 429 || res.StatusCode >= 500 {
		return result{reason: "http_transient", retry: true}
	}
	if res.StatusCode != 200 {
		return result{reason: "http_permanent"}
	}
	d := json.NewDecoder(io.LimitReader(res.Body, 64<<10))
	if err = d.Decode(out); err != nil {
		return result{reason: "invalid_provider_response", retry: true}
	}
	if err = d.Decode(new(any)); !errors.Is(err, io.EOF) {
		return result{reason: "invalid_provider_response", retry: true}
	}
	return result{}
}
func (e Expo) send(ctx context.Context, m message) result {
	var v struct {
		Data providerResult `json:"data"`
	}
	r := e.call(ctx, "/--/api/v2/push/send", m, &v)
	if r.reason != "" {
		return r
	}
	r = classify(v.Data)
	if r.reason == "" && (r.ticket == "" || len(r.ticket) > 255) {
		return result{reason: "invalid_ticket", retry: true}
	}
	return r
}
func (e Expo) receipt(ctx context.Context, id string) result {
	var v struct {
		Data map[string]providerResult `json:"data"`
	}
	r := e.call(ctx, "/--/api/v2/push/getReceipts", map[string][]string{"ids": {id}}, &v)
	if r.reason != "" {
		return r
	}
	p, ok := v.Data[id]
	if !ok {
		return result{reason: "receipt_pending", retry: true}
	}
	return classify(p)
}
