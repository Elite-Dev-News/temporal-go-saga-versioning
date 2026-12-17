package main

import (
	"context"
	"errors"
	"fmt"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
)

func runCommand(
	ctx context.Context, c client.Client, cmd string, args []string,
) error {
	id := args[0]
	arg := func(i int) string {
		if i < len(args) {
			return args[i]
		}
		return ""
	}
	switch cmd {
	case "start":
		return start(ctx, c, newOrder(id, arg(1)))
	case "update":
		return update(ctx, c, id, arg(1))
	case "query":
		return query(ctx, c, id)
	case "result":
		return result(ctx, c, id)
	case "uws":
		return updateWithStart(ctx, c, newOrder(id, ""), arg(1))
	}
	return errors.New(usage)
}

func newOrder(id, failAt string) Order {
	return Order{ID: id, Item: "keyboard", Amount: 4999, FailAt: failAt}
}

func start(ctx context.Context, c client.Client, o Order) error {
	opts := client.StartWorkflowOptions{ID: o.ID, TaskQueue: TaskQueue}
	run, err := c.ExecuteWorkflow(ctx, opts, OrderWorkflow, o)
	if err != nil {
		return err
	}
	fmt.Println("started", run.GetID())
	return nil
}

func update(ctx context.Context, c client.Client, id, addr string) error {
	h, err := c.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
		WorkflowID:   id,
		UpdateName:   SetAddress,
		Args:         []any{addr},
		WaitForStage: client.WorkflowUpdateStageCompleted,
	})
	if err != nil {
		return fmt.Errorf("update: %w", err)
	}
	return printUpdate(ctx, h, "update")
}

func updateWithStart(
	ctx context.Context, c client.Client, o Order, addr string,
) error {
	useExisting := enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING
	start := c.NewWithStartWorkflowOperation(client.StartWorkflowOptions{
		ID:                       o.ID,
		TaskQueue:                TaskQueue,
		WorkflowIDConflictPolicy: useExisting,
	}, OrderWorkflow, o)
	h, err := c.UpdateWithStartWorkflow(ctx,
		client.UpdateWithStartWorkflowOptions{
			StartWorkflowOperation: start,
			UpdateOptions: client.UpdateWorkflowOptions{
				UpdateName:   SetAddress,
				Args:         []any{addr},
				WaitForStage: client.WorkflowUpdateStageCompleted,
			},
		})
	if err != nil {
		return fmt.Errorf("update-with-start: %w", err)
	}
	return printUpdate(ctx, h, "update-with-start")
}

func printUpdate(
	ctx context.Context, h client.WorkflowUpdateHandle, label string,
) error {
	var reply string
	if err := h.Get(ctx, &reply); err != nil {
		return fmt.Errorf("%s rejected: %w", label, err)
	}
	fmt.Println(label, "result:", reply)
	return nil
}

func query(ctx context.Context, c client.Client, id string) error {
	v, err := c.QueryWorkflow(ctx, id, "", StatusQuery)
	if err != nil {
		return fmt.Errorf("query: %w", err)
	}
	var status string
	if err := v.Get(&status); err != nil {
		return err
	}
	fmt.Println("status:", status)
	return nil
}

func result(ctx context.Context, c client.Client, id string) error {
	if err := c.GetWorkflow(ctx, id, "").Get(ctx, nil); err != nil {
		return fmt.Errorf("result: %w", err)
	}
	fmt.Println("result: completed")
	return nil
}
