package main

import (
	"errors"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

type saga struct {
	undo []func(workflow.Context) error
}

func (s *saga) add(activity any, args ...any) {
	s.undo = append(s.undo, func(ctx workflow.Context) error {
		return workflow.ExecuteActivity(ctx, activity, args...).Get(ctx, nil)
	})
}

func (s *saga) compensate(ctx workflow.Context, err error) error {
	ctx, cancel := workflow.NewDisconnectedContext(ctx)
	defer cancel()
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval: time.Second,
			MaximumInterval: time.Minute,
		},
	})
	for i := len(s.undo) - 1; i >= 0; i-- {
		if uerr := s.undo[i](ctx); uerr != nil {
			err = errors.Join(err, uerr)
		}
	}
	return err
}
