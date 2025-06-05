package kafka

import (
	"context"
	"encoding/json"
	"log"

	"billing-system/pkg/types"

	"github.com/confluentinc/confluent-kafka-go/kafka"
)

type EventHandler func(ctx context.Context, event types.Event) error

type EventConsumer struct {
	consumer *kafka.Consumer
	handlers map[string]EventHandler
}

func NewEventConsumer(brokers string, groupID string, topics []string) (*EventConsumer, error) {
	consumer, err := kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers":  brokers,
		"group.id":           groupID,
		"auto.offset.reset":  "earliest",
		"enable.auto.commit": false,
	})
	if err != nil {
		return nil, err
	}

	err = consumer.SubscribeTopics(topics, nil)
	if err != nil {
		consumer.Close()
		return nil, err
	}

	return &EventConsumer{
		consumer: consumer,
		handlers: make(map[string]EventHandler),
	}, nil
}

func (c *EventConsumer) RegisterHandler(eventType string, handler EventHandler) {
	c.handlers[eventType] = handler
}

func (c *EventConsumer) Start(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			msg, err := c.consumer.ReadMessage(100)
			if err != nil {
				if err.(kafka.Error).Code() == kafka.ErrTimedOut {
					continue
				}
				log.Printf("Consumer error: %v\n", err)
				continue
			}

			err = c.processMessage(ctx, msg)
			if err != nil {
				log.Printf("Error processing message: %v\n", err)
				continue
			}

			_, err = c.consumer.CommitMessage(msg)
			if err != nil {
				log.Printf("Error committing message: %v\n", err)
			}
		}
	}
}

func (c *EventConsumer) processMessage(ctx context.Context, msg *kafka.Message) error {
	var eventData map[string]interface{}
	err := json.Unmarshal(msg.Value, &eventData)
	if err != nil {
		return err
	}

	eventType, ok := eventData["event_type"].(string)
	if !ok {
		log.Printf("Invalid event type in message: %v\n", eventData)
		return nil
	}

	handler, exists := c.handlers[eventType]
	if !exists {
		log.Printf("No handler for event type: %s\n", eventType)
		return nil
	}

	event, err := c.deserializeEvent(eventData)
	if err != nil {
		return err
	}

	return handler(ctx, event)
}

func (c *EventConsumer) deserializeEvent(data map[string]interface{}) (types.Event, error) {
	return nil, nil
}

func (c *EventConsumer) Close() {
	c.consumer.Close()
}