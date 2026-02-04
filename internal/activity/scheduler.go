package activity

import (
	"context"
	"fmt"

	"github.com/luxorlabs/temporal-with-bundles/internal/storage"
	"go.temporal.io/sdk/activity"
)

type SchedulePaymentsParams struct {
	WorkflowRunID string
}

type SchedulePaymentsResult struct {
	BundleKey string
	UserCount int
}

// SchedulePayments selects which users will be paid in this run.
// It generates a mock list of users and stores the bundle in Redis.
func (a *Activities) SchedulePayments(ctx context.Context, params SchedulePaymentsParams) (SchedulePaymentsResult, error) {
	logger := activity.GetLogger(ctx)

	users := []User{
		{ID: "user-001", Name: "Alice Johnson"},
		{ID: "user-002", Name: "Bob Smith"},
		{ID: "user-003", Name: "Carol Williams"},
		{ID: "user-004", Name: "David Brown"},
		{ID: "user-005", Name: "Eve Davis"},
		{ID: "user-006", Name: "Frank Miller"},
		{ID: "user-007", Name: "Grace Wilson"},
		{ID: "user-008", Name: "Henry Moore"},
		{ID: "user-009", Name: "Ivy Taylor"},
		{ID: "user-010", Name: "Jack Anderson"},
		{ID: "user-011", Name: "Karen Thomas"},
		{ID: "user-012", Name: "Leo Jackson"},
		{ID: "user-013", Name: "Mia White"},
		{ID: "user-014", Name: "Noah Harris"},
		{ID: "user-015", Name: "Olivia Martin"},
		{ID: "user-016", Name: "Paul Garcia"},
		{ID: "user-017", Name: "Quinn Martinez"},
		{ID: "user-018", Name: "Ruby Robinson"},
		{ID: "user-019", Name: "Sam Clark"},
		{ID: "user-020", Name: "Tina Rodriguez"},
	}

	bundleKey := storage.BundleKey(params.WorkflowRunID, "scheduled-users")
	if err := a.bundleStore.Store(ctx, bundleKey, users); err != nil {
		return SchedulePaymentsResult{}, fmt.Errorf("storing users bundle: %w", err)
	}

	logger.Info("scheduled users for payment", "user_count", len(users), "bundle_key", bundleKey)

	return SchedulePaymentsResult{
		BundleKey: bundleKey,
		UserCount: len(users),
	}, nil
}
