package mysql

import (
	"database/sql"
	"encoding/json"
	"fmt"

	"github.com/navidmafakheri/outbox-go"
)

func marshalMetadata(metadata map[string]string) ([]byte, error) {
	if metadata == nil {
		return nil, nil
	}
	b, err := json.Marshal(metadata)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal metadata: %w", err)
	}
	return b, nil
}

func scanMessage(scanner interface {
	Scan(dest ...interface{}) error
}) (*outbox.Message, error) {
	var msg outbox.Message
	var metadataJSON []byte
	var availableAt sql.NullTime
	var claimedAt sql.NullTime
	var processedAt sql.NullTime
	var lastError sql.NullString

	err := scanner.Scan(
		&msg.ID,
		&msg.AggregateID,
		&msg.EventType,
		&msg.Payload,
		&metadataJSON,
		&msg.CreatedAt,
		&availableAt,
		&claimedAt,
		&processedAt,
		&msg.Status,
		&msg.RetryCount,
		&lastError,
	)
	if err != nil {
		return nil, err
	}

	if availableAt.Valid {
		msg.AvailableAt = availableAt.Time
	}
	if claimedAt.Valid {
		msg.ClaimedAt = &claimedAt.Time
	}
	if processedAt.Valid {
		msg.ProcessedAt = &processedAt.Time
	}
	if lastError.Valid {
		msg.LastError = lastError.String
	}

	if len(metadataJSON) > 0 {
		if err := json.Unmarshal(metadataJSON, &msg.Metadata); err != nil {
			return nil, fmt.Errorf("failed to unmarshal metadata: %w", err)
		}
	}

	return &msg, nil
}
