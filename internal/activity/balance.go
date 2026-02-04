package activity

import (
	"context"
	"fmt"
	"math"
	"math/rand/v2"

	"github.com/luxorlabs/temporal-with-bundles/internal/storage"
	"go.temporal.io/sdk/activity"
)

type RetrieveBalancesParams struct {
	UsersBundleKey string
}

type RetrieveBalancesResult struct {
	BundleKey   string
	TotalAmount float64
}

// RetrieveBalances reads the user bundle from Redis and queries each user's balance.
// Balances are mocked as random amounts between 0.001 and 1.0 BTC.
func (a *Activities) RetrieveBalances(ctx context.Context, params RetrieveBalancesParams) (RetrieveBalancesResult, error) {
	logger := activity.GetLogger(ctx)

	var users []User
	if err := a.bundleStore.Load(ctx, params.UsersBundleKey, &users); err != nil {
		return RetrieveBalancesResult{}, fmt.Errorf("loading users bundle: %w", err)
	}

	var totalAmount float64
	balances := make([]UserBalance, 0, len(users))
	for _, u := range users {
		balance := math.Round(rand.Float64()*1000) / 1000 // 0.001 to 1.0 BTC
		if balance == 0 {
			balance = 0.001
		}
		totalAmount += balance
		balances = append(balances, UserBalance{
			UserID:  u.ID,
			Name:    u.Name,
			Balance: balance,
		})
	}

	bundleKey := storage.BundleKey(extractRunID(params.UsersBundleKey), "user-balances")
	if err := a.bundleStore.Store(ctx, bundleKey, balances); err != nil {
		return RetrieveBalancesResult{}, fmt.Errorf("storing balances bundle: %w", err)
	}

	logger.Info("retrieved user balances", "user_count", len(balances), "total_amount", totalAmount, "bundle_key", bundleKey)

	return RetrieveBalancesResult{
		BundleKey:   bundleKey,
		TotalAmount: totalAmount,
	}, nil
}
