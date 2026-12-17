package main

import (
	"context"
	"sync"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
)

type Shop struct {
	CourierDown bool

	mu       sync.Mutex
	reserved map[string]bool
	charged  map[string]int
}

func NewShop() *Shop {
	return &Shop{reserved: map[string]bool{}, charged: map[string]int{}}
}

func (s *Shop) ReserveStock(ctx context.Context, o Order) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reserved[o.ID] = true
	activity.GetLogger(ctx).Info("reserved stock", "item", o.Item)
	return nil
}

func (s *Shop) ReleaseStock(ctx context.Context, o Order) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.reserved[o.ID] {
		activity.GetLogger(ctx).Info("no stock to release", "order", o.ID)
		return nil
	}
	delete(s.reserved, o.ID)
	activity.GetLogger(ctx).Info("released stock", "item", o.Item)
	return nil
}

func (s *Shop) ChargeCard(ctx context.Context, o Order) error {
	if o.FailAt == "charge" {
		return temporal.NewNonRetryableApplicationError(
			"card declined", "CardDeclined", nil)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.charged[o.ID] = o.Amount
	activity.GetLogger(ctx).Info("charged card", "amount", o.Amount)
	return nil
}

func (s *Shop) RefundCard(ctx context.Context, o Order) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	amount, ok := s.charged[o.ID]
	if !ok {
		activity.GetLogger(ctx).Info("no charge to refund", "order", o.ID)
		return nil
	}
	delete(s.charged, o.ID)
	activity.GetLogger(ctx).Info("refunded card", "amount", amount)
	return nil
}

func (s *Shop) BookShipping(ctx context.Context, o Order, addr string) error {
	if s.CourierDown || o.FailAt == "shipping" {
		return temporal.NewApplicationError("courier API down", "CourierDown")
	}
	activity.GetLogger(ctx).Info("booked shipping", "address", addr)
	return nil
}
