# Temporal Go Tutorial Part 2: Saga Pattern, Updates and Workflow Versioning

The full code from the Elite Dev News video **Temporal Go Tutorial Part 2: Saga Pattern, Updates and Workflow Versioning**.

Video: https://youtu.be/_ITlZuZ5Tws

A small order-fulfilment workflow (reserve stock → charge card → wait for an address → book shipping) built with the
[Temporal Go SDK](https://github.com/temporalio/sdk-go). It shows the three things that break Temporal apps once
real orders run through them, and the fix for each:

1. **Half-done work** → a saga: every step registers its undo *before* it runs, and the undo steps run newest-first
   on a disconnected context with their own retry policy, so a cancel still refunds the customer.
2. **Talking to a running workflow** → a `status` Query and a validated `set-address` Update (plus Update-with-Start).
3. **Changing code while workflows are running** → the `[TMPRL1100]` non-determinism error, the `workflow.GetVersion`
   fix, and a replay test that catches it before you deploy.

New to Temporal? Start with part 1, Temporal with Go Tutorial for Beginners: https://youtu.be/Dabf-vHaup8

Tested with **Go 1.27** (module floor Go 1.26.0), **go.temporal.io/sdk v1.53.0**, and the dev server from the
Docker image **temporalio/temporal:1.10.2** (Temporal CLI 1.10.2, Server 1.32.3, UI 2.56.4).

## Run it

```bash
git clone https://github.com/Elite-Dev-News/temporal-go-saga-versioning
cd temporal-go-saga-versioning
docker compose up -d                 # dev server: gRPC on localhost:7233, Web UI on http://localhost:8233
go build -o orders .
./orders worker                      # terminal 1
```

```bash
./orders start order-ok              # terminal 2
./orders query order-ok              # status: charged, waiting for address
./orders update order-ok ""          # update rejected: address must not be empty
./orders update order-ok "12 Baker St"
./orders result order-ok             # result: completed

./orders start order-saga shipping   # shipping fails 3 times → refund, then release stock
./orders start order-decline charge  # card declined, not retried
./orders uws order-uws "9 Oak Rd"    # update-with-start
```

Cancel a waiting order with the CLI inside the container:

```bash
./orders start order-cancel
docker compose exec temporal temporal workflow cancel -w order-cancel
```

`TEMPORAL_ADDRESS` overrides the server address (default `localhost:7233`).

## Tests

```bash
go test -race ./...
```

`workflow_test.go` runs the workflow in the SDK's time-skipping test environment (happy path, saga order, card
declined, timeout, cancel, update validation). `replay_test.go` replays a real saved history,
[history/order-1.json](history/order-1.json), against the current code. Save a fresh history with:

```bash
docker compose exec temporal temporal workflow show -w order-1 --output json > history/order-1.json
```

## Chapters → code

| Chapter in the video | Code |
| --- | --- |
| Temporal dev server in Docker and the Go SDK | [compose.yaml](compose.yaml), [go.mod](go.mod), [workflow.go](workflow.go) |
| Saga pattern in Go: compensations that run in reverse | [saga.go](saga.go), the `undo.add` lines in [workflow.go](workflow.go) |
| Temporal saga demo: refund and release on failure | [activities.go](activities.go) |
| Non-retryable errors: card declined | `ChargeCard` in [activities.go](activities.go) |
| Temporal cancellation: why compensations need a disconnected context | [saga.go](saga.go); the bug: [_steps/1b-plain-ctx/saga.go](_steps/1b-plain-ctx/saga.go) |
| Temporal Updates vs Signals vs Queries | [handlers.go](handlers.go), [commands.go](commands.go) |
| Non-determinism error TMPRL1100 explained | the unguarded change: [_steps/2-fraud-unguarded/workflow.go](_steps/2-fraud-unguarded/workflow.go), [fraud.go](fraud.go) |
| Workflow versioning with GetVersion | [workflow.go](workflow.go) (= [_steps/3-getversion/workflow.go](_steps/3-getversion/workflow.go)) |
| Replay testing | [replay_test.go](replay_test.go), [history/order-1.json](history/order-1.json) |

`_steps/` holds the files as they looked at each point in the video (Go ignores directories that start with `_`).

## License

MIT — see [LICENSE](LICENSE). Temporal is a trademark of Temporal Technologies Inc. This project is not affiliated with Temporal.
