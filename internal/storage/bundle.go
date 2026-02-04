package storage

import (
	"context"
	"fmt"
)

// BundleStore handles storing and retrieving bundles of data between activities.
type BundleStore interface {
	Store(ctx context.Context, key string, value any) error
	Load(ctx context.Context, key string, out any) error
}

// BundleKey builds a namespaced key for a workflow run.
func BundleKey(workflowRunID, step string) string {
	return fmt.Sprintf("payment-workflow:%s:%s", workflowRunID, step)
}
