package eventstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"billing-system/internal/domain"
	"billing-system/pkg/types"

	"github.com/google/uuid"
	_ "github.com/lib/pq"
)

type PostgresEventStore struct {
	db *sql.DB
}

func NewPostgresEventStore(db *sql.DB) *PostgresEventStore {
	return &PostgresEventStore{db: db}
}

func (s *PostgresEventStore) SaveEvents(ctx context.Context, aggregateID types.AggregateID, events []types.Event, expectedVersion types.EventVersion) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var currentVersion types.EventVersion
	err = tx.QueryRowContext(ctx, 
		"SELECT COALESCE(MAX(version), 0) FROM events WHERE aggregate_id = $1",
		aggregateID.String()).Scan(&currentVersion)
	if err != nil && err != sql.ErrNoRows {
		return err
	}

	if currentVersion != expectedVersion {
		return ConcurrencyError{
			AggregateID:     aggregateID,
			ExpectedVersion: expectedVersion,
			ActualVersion:   currentVersion,
		}
	}

	for _, event := range events {
		eventData, err := json.Marshal(event.GetData())
		if err != nil {
			return err
		}

		_, err = tx.ExecContext(ctx,
			"INSERT INTO events (aggregate_id, event_type, event_data, version, timestamp) VALUES ($1, $2, $3, $4, $5)",
			event.GetAggregateID().String(),
			event.GetEventType(),
			eventData,
			event.GetVersion(),
			event.GetTimestamp())
		if err != nil {
			return err
		}
	}

	return tx.Commit()
}

func (s *PostgresEventStore) GetEvents(ctx context.Context, aggregateID types.AggregateID) ([]types.Event, error) {
	return s.GetEventsFromVersion(ctx, aggregateID, 0)
}

func (s *PostgresEventStore) GetEventsFromVersion(ctx context.Context, aggregateID types.AggregateID, fromVersion types.EventVersion) ([]types.Event, error) {
	rows, err := s.db.QueryContext(ctx,
		"SELECT event_type, event_data, version, timestamp FROM events WHERE aggregate_id = $1 AND version > $2 ORDER BY version",
		aggregateID.String(), fromVersion)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var events []types.Event
	for rows.Next() {
		var eventType string
		var eventData json.RawMessage
		var version types.EventVersion
		var timestamp time.Time

		err := rows.Scan(&eventType, &eventData, &version, &timestamp)
		if err != nil {
			return nil, err
		}

		event, err := s.deserializeEvent(aggregateID, eventType, eventData, version, timestamp)
		if err != nil {
			return nil, err
		}

		events = append(events, event)
	}

	if len(events) == 0 {
		return nil, EventNotFoundError{AggregateID: aggregateID}
	}

	return events, nil
}

func (s *PostgresEventStore) GetAllEvents(ctx context.Context, limit int, offset int) ([]types.Event, error) {
	rows, err := s.db.QueryContext(ctx,
		"SELECT aggregate_id, event_type, event_data, version, timestamp FROM events ORDER BY id LIMIT $1 OFFSET $2",
		limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var events []types.Event
	for rows.Next() {
		var aggregateIDStr string
		var eventType string
		var eventData json.RawMessage
		var version types.EventVersion
		var timestamp time.Time

		err := rows.Scan(&aggregateIDStr, &eventType, &eventData, &version, &timestamp)
		if err != nil {
			return nil, err
		}

		aggregateID := types.AggregateID(uuid.MustParse(aggregateIDStr))
		event, err := s.deserializeEvent(aggregateID, eventType, eventData, version, timestamp)
		if err != nil {
			return nil, err
		}

		events = append(events, event)
	}

	return events, nil
}

func (s *PostgresEventStore) deserializeEvent(aggregateID types.AggregateID, eventType string, eventData json.RawMessage, version types.EventVersion, timestamp time.Time) (types.Event, error) {
	baseEvent := types.BaseEvent{
		AggregateID: aggregateID,
		EventType:   eventType,
		Version:     version,
		Timestamp:   timestamp,
	}

	switch eventType {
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
		return nil, fmt.Errorf("unknown event type: %s", eventType)
	}
}