package activity

import (
	"context"
	"fmt"

	"go.temporal.io/sdk/activity"
)

type ReturnMoneyParams struct {
	FailedBundleKey string
}

type ReturnMoneyResult struct {
	ReturnedCount int
}

// ReturnMoney handles failed payments by initiating refunds.
// It reads the failed payments bundle and processes a refund for each one.
func (a *Activities) ReturnMoney(ctx context.Context, params ReturnMoneyParams) (ReturnMoneyResult, error) {
	logger := activity.GetLogger(ctx)

	var failed []FailedPayment
	if err := a.bundleStore.Load(ctx, params.FailedBundleKey, &failed); err != nil {
		return ReturnMoneyResult{}, fmt.Errorf("loading failed payments bundle: %w", err)
	}

	for _, f := range failed {
		// Mock refund: in production this would submit a reverse blockchain transaction
		logger.Info("refund processed",
			"user_id", f.UserID,
			"amount", f.Amount,
			"original_tx_hash", f.TxHash,
		)
	}

	logger.Info("all refunds processed", "returned_count", len(failed))

	return ReturnMoneyResult{
		ReturnedCount: len(failed),
	}, nil
}
