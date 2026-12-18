package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"github.com/VsemoGosi-Adventure/notifications/internal/localbroker"
	"github.com/VsemoGosi-Adventure/notifications/internal/notification"
	"github.com/segmentio/kafka-go"
	"os"
	"strings"
	"time"
)

func main() {
	hosts := flag.String("brokers", "127.0.0.1:19092", "Kafka broker list")
	file := flag.String("file", "fixtures/nearby_ping.json", "Kafka command fixture")
	topic := flag.String("topic", "notifications.requested.v1", "Kafka topic")
	flag.Parse()
	if e := run(strings.Split(*hosts, ","), *topic, *file); e != nil {
		fmt.Fprintln(os.Stderr, e)
		os.Exit(1)
	}
}
func run(hosts []string, topic, file string) error {
	data, e := os.ReadFile(file)
	if e != nil {
		return e
	}
	var who struct {
		User string `json:"recipient_user_id"`
	}
	if e = json.Unmarshal(data, &who); e != nil {
		return e
	}
	c, _, e := notification.Decode(data, []byte(who.User))
	if e != nil {
		return e
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if e := localbroker.Ensure(ctx, hosts, topic); e != nil {
		return e
	}
	w := kafka.Writer{Addr: kafka.TCP(hosts...), Topic: topic, RequiredAcks: kafka.RequireAll, AllowAutoTopicCreation: true, Balancer: &kafka.Hash{}}
	defer w.Close()
	if e = w.WriteMessages(ctx, kafka.Message{Key: []byte(c.User.String()), Value: data}); e != nil {
		return e
	}
	fmt.Println("Kafka OK: published", c.Request, "with key", c.User)
	return nil
}
