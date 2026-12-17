package main

import (
	"testing"

	"go.temporal.io/sdk/worker"
)

func TestReplay_Order1History_MatchesCurrentCode(t *testing.T) {
	r := worker.NewWorkflowReplayer()
	r.RegisterWorkflow(OrderWorkflow)
	err := r.ReplayWorkflowHistoryFromJSONFile(nil, "history/order-1.json")
	if err != nil {
		t.Fatal(err)
	}
}
