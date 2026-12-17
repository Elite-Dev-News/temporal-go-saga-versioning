package main

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"testing"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
)

type harness struct {
	env     *testsuite.TestWorkflowEnvironment
	shop    *Shop
	started []string
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	var s testsuite.WorkflowTestSuite
	s.SetLogger(log.NewStructuredLogger(slog.New(slog.DiscardHandler)))
	r := &harness{env: s.NewTestWorkflowEnvironment(), shop: NewShop()}
	r.env.RegisterActivity(r.shop)
	r.env.SetOnActivityStartedListener(
		func(i *activity.Info, _ context.Context, _ converter.EncodedValues) {
			r.started = append(r.started, i.ActivityType.Name)
		})
	return r
}

func (r *harness) updateAt(
	d time.Duration, addr string, cb *testsuite.TestUpdateCallback,
) {
	r.env.RegisterDelayedCallback(func() {
		r.env.UpdateWorkflow(SetAddress, addr, cb, addr)
	}, d)
}

func (r *harness) setAddressAt(t *testing.T, d time.Duration, addr string) {
	t.Helper()
	r.updateAt(d, addr, &testsuite.TestUpdateCallback{
		OnAccept: func() {},
		OnReject: func(err error) {
			t.Errorf("update %q rejected: %v", addr, err)
		},
		OnComplete: func(any, error) {},
	})
}

func (r *harness) status(t *testing.T) string {
	t.Helper()
	v, err := r.env.QueryWorkflow(StatusQuery)
	if err != nil {
		t.Fatalf("query status: %v", err)
	}
	var s string
	if err := v.Get(&s); err != nil {
		t.Fatalf("decode status: %v", err)
	}
	return s
}

func (r *harness) assertNothingHeld(t *testing.T, id string) {
	t.Helper()
	if r.shop.reserved[id] {
		t.Errorf("stock for %s still reserved", id)
	}
	if amount, ok := r.shop.charged[id]; ok {
		t.Errorf("card for %s still charged %d", id, amount)
	}
}

func TestOrderWorkflow_AddressSet_ShipsOrder(t *testing.T) {
	r := newHarness(t)
	r.setAddressAt(t, time.Minute, "12 Baker St")

	r.env.ExecuteWorkflow(OrderWorkflow, newOrder("o1", ""))

	if err := r.env.GetWorkflowError(); err != nil {
		t.Fatalf("OrderWorkflow error = %v, want nil", err)
	}
	want := []string{"ReserveStock", "FraudCheck", "ChargeCard", "BookShipping"}
	if !slices.Equal(r.started, want) {
		t.Errorf("activities = %v, want %v", r.started, want)
	}
	if got := r.status(t); got != "shipped" {
		t.Errorf("status = %q, want %q", got, "shipped")
	}
	if !r.shop.reserved["o1"] || r.shop.charged["o1"] != 4999 {
		t.Errorf("shop = reserved %v charged %v, want reserved and 4999",
			r.shop.reserved["o1"], r.shop.charged["o1"])
	}
}

func TestOrderWorkflow_Failure_CompensatesNewestFirst(t *testing.T) {
	tests := []struct {
		name     string
		failAt   string
		address  string
		want     []string
		wantType string
	}{
		{
			name:    "shipping fails after three attempts",
			failAt:  "shipping",
			address: "12 Baker St",
			want: []string{"ReserveStock", "FraudCheck", "ChargeCard",
				"BookShipping", "BookShipping", "BookShipping",
				"RefundCard", "ReleaseStock"},
			wantType: "CourierDown",
		},
		{
			name:   "declined card is not retried",
			failAt: "charge",
			want: []string{"ReserveStock", "FraudCheck", "ChargeCard",
				"RefundCard", "ReleaseStock"},
			wantType: "CardDeclined",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := newHarness(t)
			if tt.address != "" {
				r.setAddressAt(t, time.Minute, tt.address)
			}

			r.env.ExecuteWorkflow(OrderWorkflow, newOrder("o1", tt.failAt))

			var appErr *temporal.ApplicationError
			err := r.env.GetWorkflowError()
			if !errors.As(err, &appErr) || appErr.Type() != tt.wantType {
				t.Fatalf("OrderWorkflow error = %v, want type %s",
					err, tt.wantType)
			}
			if !slices.Equal(r.started, tt.want) {
				t.Errorf("activities = %v, want %v", r.started, tt.want)
			}
			r.assertNothingHeld(t, "o1")
		})
	}
}

func TestOrderWorkflow_NoAddressInTime_Compensates(t *testing.T) {
	r := newHarness(t)

	r.env.ExecuteWorkflow(OrderWorkflow, newOrder("o1", ""))

	err := r.env.GetWorkflowError()
	var actErr *temporal.ActivityError
	if err == nil || errors.As(err, &actErr) || temporal.IsCanceledError(err) {
		t.Fatalf("OrderWorkflow error = %v, want address timeout", err)
	}
	want := []string{"ReserveStock", "FraudCheck", "ChargeCard",
		"RefundCard", "ReleaseStock"}
	if !slices.Equal(r.started, want) {
		t.Errorf("activities = %v, want %v", r.started, want)
	}
	r.assertNothingHeld(t, "o1")
}

func TestOrderWorkflow_CancelledWhileWaiting_StillCompensates(t *testing.T) {
	r := newHarness(t)
	r.env.RegisterDelayedCallback(r.env.CancelWorkflow, time.Minute)

	r.env.ExecuteWorkflow(OrderWorkflow, newOrder("o1", ""))

	if err := r.env.GetWorkflowError(); !temporal.IsCanceledError(err) {
		t.Fatalf("OrderWorkflow error = %v, want canceled", err)
	}
	want := []string{"ReserveStock", "FraudCheck", "ChargeCard",
		"RefundCard", "ReleaseStock"}
	if !slices.Equal(r.started, want) {
		t.Errorf("activities = %v, want %v", r.started, want)
	}
	r.assertNothingHeld(t, "o1")
}

func TestOrderWorkflow_SetAddressUpdate_ValidatesAddress(t *testing.T) {
	tests := []struct {
		name       string
		failAt     string
		at         time.Duration
		address    string
		wantReject bool
		wantReply  string
	}{
		{name: "empty address is rejected", at: time.Minute,
			wantReject: true},
		{name: "address is accepted while waiting", at: time.Minute,
			address: "12 Baker St", wantReply: "ok: 12 Baker St"},
		{name: "change after shipping started is rejected",
			failAt: "shipping", at: time.Minute + 500*time.Millisecond,
			address: "7 New Rd", wantReject: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := newHarness(t)
			if tt.failAt == "shipping" {
				r.setAddressAt(t, time.Minute, "12 Baker St")
			}
			var rejected error
			var reply any
			r.updateAt(tt.at, tt.address, &testsuite.TestUpdateCallback{
				OnAccept:   func() {},
				OnReject:   func(err error) { rejected = err },
				OnComplete: func(v any, _ error) { reply = v },
			})
			r.env.RegisterDelayedCallback(r.env.CancelWorkflow, time.Hour)

			r.env.ExecuteWorkflow(OrderWorkflow, newOrder("o1", tt.failAt))

			if (rejected != nil) != tt.wantReject {
				t.Errorf("rejected = %v, want rejection %v",
					rejected, tt.wantReject)
			}
			if !tt.wantReject && reply != tt.wantReply {
				t.Errorf("reply = %v, want %q", reply, tt.wantReply)
			}
		})
	}
}
