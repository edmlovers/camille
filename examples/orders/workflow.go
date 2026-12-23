package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/edmlovers/camille/sdk"
)

const (
	decisionSignal = "decision"
	callTimeout    = 10 * time.Second
)

type Order struct {
	ID    string `json:"id"`
	Item  string `json:"item"`
	Cents int    `json:"cents"`
}

type Decision struct {
	Approved bool `json:"approved"`
}

type Result struct {
	Status   string `json:"status"`
	Tracking string `json:"tracking,omitempty"`
	Reason   string `json:"reason,omitempty"`
}

var (
	errDeclined   = errors.New("card declined")
	errOutOfStock = errors.New("out of stock")
)

type Provider interface {
	ReserveStock(ctx context.Context, key, item string) error
	ReleaseStock(ctx context.Context, key string) error
	Charge(ctx context.Context, key string, cents int) error
	WasCharged(ctx context.Context, key string) (bool, error)
	Refund(ctx context.Context, key string) error
	Ship(ctx context.Context, key, item string) (tracking string, err error)
	CancelShipment(ctx context.Context, key string) error
}

type orderFlow struct {
	provider     Provider
	decisionWait time.Duration
}

func newOrderWorkflow(provider Provider, decisionWait time.Duration) sdk.WorkflowDef[Order, Result] {
	flow := orderFlow{provider: provider, decisionWait: decisionWait}
	return sdk.NewWorkflow("order", flow.run)
}

func (f orderFlow) run(ctx *sdk.Context, order Order) (Result, error) {
	tracking, err := f.fulfil(ctx, order)
	if err == nil {
		return Result{Status: "shipped", Tracking: tracking}, nil
	}
	if undoErr := f.undo(ctx); undoErr != nil {
		return Result{}, fmt.Errorf("order stopped (%w) and could not be undone: %w", err, undoErr)
	}
	return Result{Status: "undone", Reason: err.Error()}, nil
}

func (f orderFlow) fulfil(ctx *sdk.Context, order Order) (tracking string, err error) {
	if err := f.reserve(ctx, order); err != nil {
		return "", err
	}
	if err := f.charge(ctx, order); err != nil {
		return "", err
	}
	if err := f.awaitApproval(ctx); err != nil {
		return "", err
	}
	return sdk.Step(ctx, "ship", func(stepCtx context.Context) (string, error) {
		return f.provider.Ship(stepCtx, shipmentKey(ctx), order.Item)
	}, retrying(5), sdk.WithStepTimeout(callTimeout))
}

func (f orderFlow) reserve(ctx *sdk.Context, order Order) error {
	return do(ctx, "reserve-stock", func(stepCtx context.Context) error {
		err := f.provider.ReserveStock(stepCtx, stockKey(ctx), order.Item)
		if errors.Is(err, errOutOfStock) {
			return sdk.NonRetryable(err)
		}
		return err
	}, retrying(5))
}

func (f orderFlow) charge(ctx *sdk.Context, order Order) error {
	err := do(ctx, "charge", func(stepCtx context.Context) error {
		err := f.provider.Charge(stepCtx, paymentKey(ctx), order.Cents)
		if err == nil || errors.Is(err, errDeclined) {
			return err
		}
		return fmt.Errorf("%w: %w", sdk.ErrOutcomeUnknown, err)
	}, sdk.WithAtMostOnce())
	if !errors.Is(err, sdk.ErrOutcomeUnknown) {
		return err
	}

	charged, err := sdk.Step(ctx, "look-up-charge", func(stepCtx context.Context) (bool, error) {
		return f.provider.WasCharged(stepCtx, paymentKey(ctx))
	}, retrying(5), sdk.WithStepTimeout(callTimeout))
	if err == nil && !charged {
		return errors.New("the payment did not go through")
	}
	return err
}

func (f orderFlow) awaitApproval(ctx *sdk.Context) error {
	decision, err := sdk.WaitForEvent[Decision](ctx, decisionSignal, sdk.WithWaitTimeout(f.decisionWait))
	if errors.Is(err, sdk.ErrTimeout) {
		return errors.New("nobody decided in time")
	}
	for err == nil && decision.Approved {
		decision, err = sdk.WaitForEvent[Decision](ctx, decisionSignal, sdk.WithWaitTimeout(0))
		if errors.Is(err, sdk.ErrTimeout) {
			return nil
		}
	}
	if err != nil {
		return err
	}
	return errors.New("the order was rejected")
}

func (f orderFlow) undo(ctx *sdk.Context) error {
	if err := do(ctx, "cancel-shipment", func(stepCtx context.Context) error {
		return f.provider.CancelShipment(stepCtx, shipmentKey(ctx))
	}, retrying(10)); err != nil {
		return err
	}
	if err := do(ctx, "refund", func(stepCtx context.Context) error {
		return f.provider.Refund(stepCtx, paymentKey(ctx))
	}, retrying(10)); err != nil {
		return err
	}
	return do(ctx, "release-stock", func(stepCtx context.Context) error {
		return f.provider.ReleaseStock(stepCtx, stockKey(ctx))
	}, retrying(10))
}

func do(ctx *sdk.Context, stepKey string, call func(context.Context) error, opts ...sdk.StepOption) error {
	_, err := sdk.Step(ctx, stepKey, func(stepCtx context.Context) (struct{}, error) {
		return struct{}{}, call(stepCtx)
	}, append(opts, sdk.WithStepTimeout(callTimeout))...)
	return err
}

func retrying(maxAttempts int) sdk.StepOption {
	return sdk.WithRetry(sdk.RetryPolicy{MaxAttempts: maxAttempts, InitialInterval: time.Second, MaxInterval: time.Minute})
}

func stockKey(ctx *sdk.Context) string    { return ctx.ExecutionID() + "/stock" }
func paymentKey(ctx *sdk.Context) string  { return ctx.ExecutionID() + "/payment" }
func shipmentKey(ctx *sdk.Context) string { return ctx.ExecutionID() + "/shipment" }
