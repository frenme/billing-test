package eventstore

import (
	"context"
	"encoding/json"
	"fmt"

	"billing-system/pkg/types"
)

type EventStore interface {
	SaveEvents(ctx context.Context, aggregateID types.AggregateID, events []types.Event, expectedVersion types.EventVersion) error
	GetEvents(ctx context.Context, aggregateID types.AggregateID) ([]types.Event, error)
	GetEventsFromVersion(ctx context.Context, aggregateID types.AggregateID, fromVersion types.EventVersion) ([]types.Event, error)
	GetAllEvents(ctx context.Context, limit int, offset int) ([]types.Event, error)
}

type StoredEvent struct {
	ID          int64                `json:"id"`
	AggregateID types.AggregateID    `json:"aggregate_id"`
	EventType   string               `json:"event_type"`
	EventData   json.RawMessage      `json:"event_data"`
	Version     types.EventVersion   `json:"version"`
	Timestamp   string               `json:"timestamp"`
}

type ConcurrencyError struct {
	AggregateID     types.AggregateID
	ExpectedVersion types.EventVersion
	ActualVersion   types.EventVersion
}

func (e ConcurrencyError) Error() string {
	return fmt.Sprintf("concurrency conflict: aggregate %s expected version %d, actual version %d",
		e.AggregateID.String(), e.ExpectedVersion, e.ActualVersion)
}

type EventNotFoundError struct {
	AggregateID types.AggregateID
}

func (e EventNotFoundError) Error() string {
	return fmt.Sprintf("no events found for aggregate %s", e.AggregateID.String())
}