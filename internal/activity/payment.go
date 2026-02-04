package activity

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"github.com/luxorlabs/temporal-with-bundles/internal/storage"
	"go.temporal.io/sdk/activity"
)

type ExecutePaymentsParams struct {
	BalancesBundleKey string
}

type ExecutePaymentsResult struct {
	BundleKey string
	Count     int
}

// ExecutePayments reads the balances bundle and submits a blockchain payment for each user.
// Payments are async in this model — we just submit them and record the tx hash.
// Whether each transaction actually succeeded is determined later by ProcessPaymentResults.
func (a *Activities) ExecutePayments(ctx context.Context, params ExecutePaymentsParams) (ExecutePaymentsResult, error) {
	logger := activity.GetLogger(ctx)

	var balances []UserBalance
	if err := a.bundleStore.Load(ctx, params.BalancesBundleKey, &balances); err != nil {
		return ExecutePaymentsResult{}, fmt.Errorf("loading balances bundle: %w", err)
	}

	submitted := make([]SubmittedPayment, 0, len(balances))
	for _, b := range balances {
		txHash := uuid.New().String()
		submitted = append(submitted, SubmittedPayment{
			UserID: b.UserID,
			Amount: b.Balance,
			TxHash: txHash,
		})
		logger.Info("payment submitted", "user_id", b.UserID, "amount", b.Balance, "tx_hash", txHash)
	}

	bundleKey := storage.BundleKey(extractRunID(params.BalancesBundleKey), "submitted-payments")
	if err := a.bundleStore.Store(ctx, bundleKey, submitted); err != nil {
		return ExecutePaymentsResult{}, fmt.Errorf("storing submitted payments bundle: %w", err)
	}

	logger.Info("all payments submitted", "count", len(submitted), "bundle_key", bundleKey)

	return ExecutePaymentsResult{
		BundleKey: bundleKey,
		Count:     len(submitted),
	}, nil
}
