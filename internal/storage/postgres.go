package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"

	_ "github.com/lib/pq"
)

type PostgresBundleStore struct {
	db *sql.DB
}

func NewPostgresBundleStore(db *sql.DB) BundleStore {
	return &PostgresBundleStore{db: db}
}

// EnsureTable creates the bundles table if it does not exist.
func (s *PostgresBundleStore) EnsureTable(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS bundles (
			key        TEXT PRIMARY KEY,
			data       JSONB NOT NULL,
			created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)
	`)
	if err != nil {
		return fmt.Errorf("creating bundles table: %w", err)
	}
	return nil
}

func (s *PostgresBundleStore) Store(ctx context.Context, key string, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return fmt.Errorf("marshaling bundle: %w", err)
	}

	_, err = s.db.ExecContext(ctx, `
		INSERT INTO bundles (key, data) VALUES ($1, $2)
		ON CONFLICT (key) DO UPDATE SET data = $2
	`, key, data)
	if err != nil {
		return fmt.Errorf("storing bundle in postgres: %w", err)
	}

	return nil
}

func (s *PostgresBundleStore) Load(ctx context.Context, key string, out any) error {
	var data []byte
	err := s.db.QueryRowContext(ctx, `SELECT data FROM bundles WHERE key = $1`, key).Scan(&data)
	if err != nil {
		return fmt.Errorf("loading bundle from postgres: %w", err)
	}

	if err := json.Unmarshal(data, out); err != nil {
		return fmt.Errorf("unmarshaling bundle: %w", err)
	}

	return nil
}
