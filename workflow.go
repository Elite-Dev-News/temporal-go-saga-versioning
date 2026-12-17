package main

import (
	"errors"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

const (
	TaskQueue   = "orders"
	StatusQuery = "status"
	SetAddress  = "set-address"
)

type Order struct {
	ID     string
	Item   string
	Amount int
	FailAt string
}

func OrderWorkflow(ctx workflow.Context, o Order) (err error) {
	t := &tracker{status: "started"}
	if err := t.register(ctx); err != nil {
		return err
	}
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval: time.Second,
			MaximumAttempts: 3,
		},
	})

	var s *Shop
	var undo saga
	defer func() {
		if err != nil {
			t.status = "compensating"
			err = undo.compensate(ctx, err)
		}
	}()

	undo.add(s.ReleaseStock, o)
	err = workflow.ExecuteActivity(ctx, s.ReserveStock, o).Get(ctx, nil)
	if err != nil {
		return err
	}
	t.status = "stock reserved"

	v := workflow.GetVersion(ctx, "add-fraud-check", workflow.DefaultVersion, 1)
	if v == 1 {
		err = workflow.ExecuteActivity(ctx, s.FraudCheck, o).Get(ctx, nil)
		if err != nil {
			return err
		}
	}

	undo.add(s.RefundCard, o)
	err = workflow.ExecuteActivity(ctx, s.ChargeCard, o).Get(ctx, nil)
	if err != nil {
		return err
	}
	t.status = "charged, waiting for address"

	ok, err := workflow.AwaitWithTimeout(ctx, 10*time.Minute, t.hasAddress)
	if err != nil {
		return err
	}
	if !ok {
		return errors.New("no address within 10 minutes")
	}

	t.status = "shipping"
	err = workflow.ExecuteActivity(ctx, s.BookShipping, o, t.address).
		Get(ctx, nil)
	if err != nil {
		return err
	}
	t.status = "shipped"
	return nil
}
