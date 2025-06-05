package kafka

import (
	"context"
	"encoding/json"
	"log"

	"billing-system/pkg/types"

	"github.com/confluentinc/confluent-kafka-go/kafka"
)

type EventProducer struct {
	producer *kafka.Producer
	topic    string
}

func NewEventProducer(brokers string, topic string) (*EventProducer, error) {
	producer, err := kafka.NewProducer(&kafka.ConfigMap{
		"bootstrap.servers": brokers,
		"acks":              "all",
		"retries":           3,
		"batch.size":        16384,
		"linger.ms":         5,
	})
	if err != nil {
		return nil, err
	}

	return &EventProducer{
		producer: producer,
		topic:    topic,
	}, nil
}

func (p *EventProducer) PublishEvent(ctx context.Context, event types.Event) error {
	eventData, err := json.Marshal(map[string]interface{}{
		"aggregate_id": event.GetAggregateID().String(),
		"event_type":   event.GetEventType(),
		"version":      event.GetVersion(),
		"timestamp":    event.GetTimestamp(),
		"data":         event.GetData(),
	})
	if err != nil {
		return err
	}

	deliveryChan := make(chan kafka.Event)
	defer close(deliveryChan)

	err = p.producer.Produce(&kafka.Message{
		TopicPartition: kafka.TopicPartition{
			Topic:     &p.topic,
			Partition: kafka.PartitionAny,
		},
		Key:   []byte(event.GetAggregateID().String()),
		Value: eventData,
	}, deliveryChan)

	if err != nil {
		return err
	}

	e := <-deliveryChan
	m := e.(*kafka.Message)

	if m.TopicPartition.Error != nil {
		return m.TopicPartition.Error
	}

	return nil
}

func (p *EventProducer) Close() {
	p.producer.Flush(15 * 1000)
	p.producer.Close()
}

func (p *EventProducer) StartDeliveryReports() {
	go func() {
		for e := range p.producer.Events() {
			switch ev := e.(type) {
			case *kafka.Message:
				if ev.TopicPartition.Error != nil {
					log.Printf("Delivery failed: %v\n", ev.TopicPartition.Error)
				} else {
					log.Printf("Delivered message to %v\n", ev.TopicPartition)
				}
			}
		}
	}()
}