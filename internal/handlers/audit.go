package handlers

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	"billing-system/pkg/types"
)

type AuditEntry struct {
	ID          int64                  `json:"id" db:"id"`
	AggregateID types.AggregateID      `json:"aggregate_id" db:"aggregate_id"`
	EventType   string                 `json:"event_type" db:"event_type"`
	EventData   map[string]interface{} `json:"event_data" db:"event_data"`
	Version     types.EventVersion     `json:"version" db:"version"`
	Timestamp   time.Time              `json:"timestamp" db:"timestamp"`
	UserID      string                 `json:"user_id,omitempty" db:"user_id"`
	Action      string                 `json:"action" db:"action"`
	Status      string                 `json:"status" db:"status"`
	CreatedAt   time.Time              `json:"created_at" db:"created_at"`
}

type RollbackRequest struct {
	AggregateID types.AggregateID `json:"aggregate_id"`
	ToVersion   types.EventVersion `json:"to_version"`
	Reason      string            `json:"reason"`
	UserID      string            `json:"user_id"`
}

type AuditManager struct {
	db *sql.DB
}

func NewAuditManager(db *sql.DB) *AuditManager {
	return &AuditManager{db: db}
}

func (m *AuditManager) RecordEvent(ctx context.Context, event types.Event, userID string, action string) error {
	eventData, err := json.Marshal(event.GetData())
	if err != nil {
		return err
	}

	var eventDataMap map[string]interface{}
	err = json.Unmarshal(eventData, &eventDataMap)
	if err != nil {
		return err
	}

	_, err = m.db.ExecContext(ctx,
		"INSERT INTO audit_log (aggregate_id, event_type, event_data, version, timestamp, user_id, action, status, created_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
		event.GetAggregateID().String(),
		event.GetEventType(),
		eventData,
		event.GetVersion(),
		event.GetTimestamp(),
		userID,
		action,
		"success",
		time.Now())

	return err
}

func (m *AuditManager) GetAuditTrail(ctx context.Context, aggregateID types.AggregateID, limit, offset int) ([]AuditEntry, error) {
	rows, err := m.db.QueryContext(ctx,
		"SELECT id, aggregate_id, event_type, event_data, version, timestamp, user_id, action, status, created_at FROM audit_log WHERE aggregate_id = $1 ORDER BY created_at DESC LIMIT $2 OFFSET $3",
		aggregateID.String(), limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var entries []AuditEntry
	for rows.Next() {
		var entry AuditEntry
		var eventDataJSON []byte
		var userID sql.NullString
		var aggregateIDStr string

		err := rows.Scan(&entry.ID, &aggregateIDStr, &entry.EventType, &eventDataJSON,
			&entry.Version, &entry.Timestamp, &userID, &entry.Action, &entry.Status, &entry.CreatedAt)
		if err != nil {
			return nil, err
		}

		if userID.Valid {
			entry.UserID = userID.String
		}

		err = json.Unmarshal(eventDataJSON, &entry.EventData)
		if err != nil {
			return nil, err
		}

		entries = append(entries, entry)
	}

	return entries, nil
}

func (m *AuditManager) CreateRollbackPoint(ctx context.Context, aggregateID types.AggregateID, version types.EventVersion, userID string, reason string) error {
	_, err := m.db.ExecContext(ctx,
		"INSERT INTO rollback_points (aggregate_id, version, user_id, reason, created_at) VALUES ($1, $2, $3, $4, $5)",
		aggregateID.String(), version, userID, reason, time.Now())

	return err
}

func (m *AuditManager) GetRollbackPoints(ctx context.Context, aggregateID types.AggregateID) ([]map[string]interface{}, error) {
	rows, err := m.db.QueryContext(ctx,
		"SELECT version, user_id, reason, created_at FROM rollback_points WHERE aggregate_id = $1 ORDER BY created_at DESC",
		aggregateID.String())
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var points []map[string]interface{}
	for rows.Next() {
		var version types.EventVersion
		var userID, reason string
		var createdAt time.Time

		err := rows.Scan(&version, &userID, &reason, &createdAt)
		if err != nil {
			return nil, err
		}

		points = append(points, map[string]interface{}{
			"version":    version,
			"user_id":    userID,
			"reason":     reason,
			"created_at": createdAt,
		})
	}

	return points, nil
}

func (m *AuditManager) RecordRollback(ctx context.Context, req RollbackRequest) error {
	_, err := m.db.ExecContext(ctx,
		"INSERT INTO audit_log (aggregate_id, event_type, event_data, version, timestamp, user_id, action, status, created_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
		req.AggregateID.String(),
		"RollbackPerformed",
		json.RawMessage(`{}`),
		req.ToVersion,
		time.Now(),
		req.UserID,
		"rollback",
		"success",
		time.Now())

	return err
}

func (m *AuditManager) GetEventHistory(ctx context.Context, aggregateID types.AggregateID, fromTimestamp, toTimestamp time.Time) ([]AuditEntry, error) {
	rows, err := m.db.QueryContext(ctx,
		"SELECT id, aggregate_id, event_type, event_data, version, timestamp, user_id, action, status, created_at FROM audit_log WHERE aggregate_id = $1 AND timestamp BETWEEN $2 AND $3 ORDER BY timestamp",
		aggregateID.String(), fromTimestamp, toTimestamp)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var entries []AuditEntry
	for rows.Next() {
		var entry AuditEntry
		var eventDataJSON []byte
		var userID sql.NullString
		var aggregateIDStr string

		err := rows.Scan(&entry.ID, &aggregateIDStr, &entry.EventType, &eventDataJSON,
			&entry.Version, &entry.Timestamp, &userID, &entry.Action, &entry.Status, &entry.CreatedAt)
		if err != nil {
			return nil, err
		}

		if userID.Valid {
			entry.UserID = userID.String
		}

		err = json.Unmarshal(eventDataJSON, &entry.EventData)
		if err != nil {
			return nil, err
		}

		entries = append(entries, entry)
	}

	return entries, nil
}