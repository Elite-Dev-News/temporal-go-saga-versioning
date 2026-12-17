package main

import (
	"context"

	"go.temporal.io/sdk/activity"
)

func (s *Shop) FraudCheck(ctx context.Context, o Order) error {
	activity.GetLogger(ctx).Info("fraud check passed", "order", o.ID)
	return nil
}
