package types

import (
	"time"

	"github.com/google/uuid"
)

type AggregateID uuid.UUID

func NewAggregateID() AggregateID {
	return AggregateID(uuid.New())
}

func (id AggregateID) String() string {
	return uuid.UUID(id).String()
}

type EventVersion int64

type Event interface {
	GetAggregateID() AggregateID
	GetEventType() string
	GetVersion() EventVersion
	GetTimestamp() time.Time
	GetData() interface{}
}

type BaseEvent struct {
	AggregateID AggregateID `json:"aggregate_id"`
	EventType   string      `json:"event_type"`
	Version     EventVersion `json:"version"`
	Timestamp   time.Time   `json:"timestamp"`
}

func (e BaseEvent) GetAggregateID() AggregateID {
	return e.AggregateID
}

func (e BaseEvent) GetEventType() string {
	return e.EventType
}

func (e BaseEvent) GetVersion() EventVersion {
	return e.Version
}

func (e BaseEvent) GetTimestamp() time.Time {
	return e.Timestamp
}