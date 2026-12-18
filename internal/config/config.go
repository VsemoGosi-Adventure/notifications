package config

import (
	"errors"
	"os"
	"strings"
	"time"
)

type Config struct {
	Address, DSN, Topic, Group, PushMode, ExpoToken, ExpoURL string
	Brokers, Origins                                         []string
	WSMaxAge                                                 time.Duration
}

func env(k, d string) string {
	if v, ok := os.LookupEnv(k); ok {
		return strings.TrimSpace(v)
	}
	return d
}
func csv(s string) []string {
	var x []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			x = append(x, p)
		}
	}
	return x
}
func Load() (Config, error) {
	c := Config{Address: env("NOTIFY_HTTP_ADDR", ":8080"), DSN: env("NOTIFY_DATABASE_URL", ""), Brokers: csv(env("NOTIFY_KAFKA_BROKERS", "")), Topic: env("NOTIFY_KAFKA_TOPIC", "notifications.requested.v1"), Group: env("NOTIFY_KAFKA_GROUP_ID", "notifications-v1"), Origins: csv(env("NOTIFY_WS_ALLOWED_ORIGINS", "")), PushMode: env("NOTIFY_PUSH_MODE", "disabled"), ExpoToken: env("NOTIFY_EXPO_ACCESS_TOKEN", ""), ExpoURL: "https://exp.host"}
	d, e := time.ParseDuration(env("NOTIFY_WS_MAX_AGE", "10m"))
	if e != nil || d <= 0 {
		return c, errors.New("invalid NOTIFY_WS_MAX_AGE")
	}
	c.WSMaxAge = d
	if c.DSN == "" || len(c.Brokers) == 0 || c.Topic == "" || c.Group == "" || c.Address == "" {
		return c, errors.New("database URL, broker list, topic, group and HTTP address required")
	}
	if c.PushMode != "disabled" && c.PushMode != "expo" {
		return c, errors.New("NOTIFY_PUSH_MODE must be disabled or expo")
	}
	return c, nil
}
