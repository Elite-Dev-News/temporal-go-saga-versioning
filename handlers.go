package main

import (
	"errors"

	"go.temporal.io/sdk/workflow"
)

type tracker struct {
	status  string
	address string
}

func (t *tracker) register(ctx workflow.Context) error {
	err := workflow.SetQueryHandler(ctx, StatusQuery, t.query)
	if err != nil {
		return err
	}
	return workflow.SetUpdateHandlerWithOptions(ctx, SetAddress,
		t.setAddress,
		workflow.UpdateHandlerOptions{Validator: t.validateAddress},
	)
}

func (t *tracker) query() (string, error) {
	return t.status, nil
}

func (t *tracker) validateAddress(ctx workflow.Context, addr string) error {
	if addr == "" {
		return errors.New("address must not be empty")
	}
	if t.status == "shipping" || t.status == "shipped" {
		return errors.New("too late, shipping has started")
	}
	return nil
}

func (t *tracker) setAddress(
	ctx workflow.Context, addr string,
) (string, error) {
	t.address = addr
	return "ok: " + addr, nil
}

func (t *tracker) hasAddress() bool {
	return t.address != ""
}
