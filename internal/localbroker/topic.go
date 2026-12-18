package localbroker

import (
	"context"
	"errors"
	"fmt"
	"github.com/segmentio/kafka-go"
	"time"
)

func Ensure(ctx context.Context, brokers []string, topic string) error {
	c := kafka.Client{Addr: kafka.TCP(brokers...), Timeout: 3 * time.Second}
	var err error
	for {
		r, e := c.CreateTopics(ctx, &kafka.CreateTopicsRequest{Topics: []kafka.TopicConfig{{Topic: topic, NumPartitions: 1, ReplicationFactor: 1}}})
		if e == nil {
			e = r.Errors[topic]
		}
		if e == nil || errors.Is(e, kafka.TopicAlreadyExists) {
			return nil
		}
		err = e
		select {
		case <-ctx.Done():
			return fmt.Errorf("create Kafka topic: %w", err)
		case <-time.After(300 * time.Millisecond):
		}
	}
}
