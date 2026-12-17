package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/worker"
)

const usage = `usage: orders worker
       orders start <id> [charge|shipping]
       orders update <id> <address>
       orders query <id>
       orders result <id>
       orders uws <id> <address>`

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) < 1 || (args[0] != "worker" && len(args) < 2) {
		return errors.New(usage)
	}
	c, err := client.Dial(client.Options{
		HostPort: os.Getenv("TEMPORAL_ADDRESS"),
		Logger:   newLogger(),
	})
	if err != nil {
		return err
	}
	defer c.Close()

	if args[0] == "worker" {
		return runWorker(c)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return runCommand(ctx, c, args[0], args[1:])
}

func runWorker(c client.Client) error {
	shop := NewShop()
	shop.CourierDown = os.Getenv("FAIL_SHIPPING") == "1"

	w := worker.New(c, TaskQueue, worker.Options{})
	w.RegisterWorkflow(OrderWorkflow)
	w.RegisterActivity(shop)
	return w.Run(worker.InterruptCh())
}

func newLogger() log.Logger {
	h := slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{
		ReplaceAttr: shortAttrs,
	})
	return log.NewStructuredLogger(slog.New(h))
}

func shortAttrs(_ []string, a slog.Attr) slog.Attr {
	switch a.Key {
	case slog.TimeKey:
		return slog.String(a.Key, a.Value.Time().Format(time.TimeOnly))
	case "Namespace", "TaskQueue", "WorkerID", "RunID", "ActivityID",
		"WorkflowType", "StackTrace", "PanicStack":
		return slog.Attr{}
	}
	return a
}
