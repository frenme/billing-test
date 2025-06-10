package events

import (
	"encoding/json"
	"fmt"
	"time"

	"billing-system/internal/domain"
	"billing-system/pkg/types"
)

type EventEnvelope struct {
	AggregateID string                 `json:"aggregate_id"`
	EventType   string                 `json:"event_type"`
	Version     types.EventVersion     `json:"version"`
	Timestamp   time.Time              `json:"timestamp"`
	Data        map[string]interface{} `json:"data"`
}

func SerializeEvent(event types.Event) ([]byte, error) {
	envelope := EventEnvelope{
		AggregateID: event.GetAggregateID().String(),
		EventType:   event.GetEventType(),
		Version:     event.GetVersion(),
		Timestamp:   event.GetTimestamp(),
	}

	data, err := json.Marshal(event.GetData())
	if err != nil {
		return nil, err
	}

	err = json.Unmarshal(data, &envelope.Data)
	if err != nil {
		return nil, err
	}

	return json.Marshal(envelope)
}

func DeserializeEvent(data []byte) (types.Event, error) {
	var envelope EventEnvelope
	if err := json.Unmarshal(data, &envelope); err != nil {
		return nil, err
	}

	aggregateID := types.AggregateID{}
	baseEvent := types.BaseEvent{
		AggregateID: aggregateID,
		EventType:   envelope.EventType,
		Version:     envelope.Version,
		Timestamp:   envelope.Timestamp,
	}

	eventData, err := json.Marshal(envelope.Data)
	if err != nil {
		return nil, err
	}

	switch envelope.EventType {
	case "AccountCreated":
		var event domain.AccountCreated
		if err := json.Unmarshal(eventData, &event); err != nil {
			return nil, err
		}
		event.BaseEvent = baseEvent
		return event, nil

	case "BalanceChanged":
		var event domain.BalanceChanged
		if err := json.Unmarshal(eventData, &event); err != nil {
			return nil, err
		}
		event.BaseEvent = baseEvent
		return event, nil

	case "AccountStatusChanged":
		var event domain.AccountStatusChanged
		if err := json.Unmarshal(eventData, &event); err != nil {
			return nil, err
		}
		event.BaseEvent = baseEvent
		return event, nil

	case "TransactionCreated":
		var event domain.TransactionCreated
		if err := json.Unmarshal(eventData, &event); err != nil {
			return nil, err
		}
		event.BaseEvent = baseEvent
		return event, nil

	case "TransactionCompleted":
		var event domain.TransactionCompleted
		if err := json.Unmarshal(eventData, &event); err != nil {
			return nil, err
		}
		event.BaseEvent = baseEvent
		return event, nil

	case "TransactionFailed":
		var event domain.TransactionFailed
		if err := json.Unmarshal(eventData, &event); err != nil {
			return nil, err
		}
		event.BaseEvent = baseEvent
		return event, nil

	case "TransactionCancelled":
		var event domain.TransactionCancelled
		if err := json.Unmarshal(eventData, &event); err != nil {
			return nil, err
		}
		event.BaseEvent = baseEvent
		return event, nil

	default:
		return nil, fmt.Errorf("unknown event type: %s", envelope.EventType)
	}
}