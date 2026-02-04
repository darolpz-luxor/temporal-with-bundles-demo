package storage

import (
	"context"
	"encoding/json"
	"fmt"
	"io"

	gcs "cloud.google.com/go/storage"
)

type GCSBundleStore struct {
	client *gcs.Client
	bucket string
}

func NewGCSBundleStore(client *gcs.Client, bucket string) BundleStore {
	return &GCSBundleStore{client: client, bucket: bucket}
}

func (s *GCSBundleStore) Store(ctx context.Context, key string, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return fmt.Errorf("marshaling bundle: %w", err)
	}

	w := s.client.Bucket(s.bucket).Object(key).NewWriter(ctx)
	w.ContentType = "application/json"

	if _, err := w.Write(data); err != nil {
		w.Close()
		return fmt.Errorf("writing bundle to gcs: %w", err)
	}

	if err := w.Close(); err != nil {
		return fmt.Errorf("closing gcs writer: %w", err)
	}

	return nil
}

func (s *GCSBundleStore) Load(ctx context.Context, key string, out any) error {
	r, err := s.client.Bucket(s.bucket).Object(key).NewReader(ctx)
	if err != nil {
		return fmt.Errorf("opening gcs object: %w", err)
	}
	defer r.Close()

	data, err := io.ReadAll(r)
	if err != nil {
		return fmt.Errorf("reading gcs object: %w", err)
	}

	if err := json.Unmarshal(data, out); err != nil {
		return fmt.Errorf("unmarshaling bundle: %w", err)
	}

	return nil
}
