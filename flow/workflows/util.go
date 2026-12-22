package peerflow

import (
	"crypto/sha256"
	"encoding/hex"
	"log/slog"
	"strings"
	"time"

	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
)

// maxWorkflowIDLength is the limit on a Temporal workflow ID, in bytes. PeerDB sets limit.maxIDLength to it because
// Temporal's SQL schema stores workflow IDs as VARCHAR(255).
const maxWorkflowIDLength = 255

// buildWorkflowID returns name+suffix, shortening name if the ID would exceed maxWorkflowIDLength. Temporal rejects a
// child workflow with a longer ID by failing the parent's workflow task, which is retried forever, so the mirror hangs.
// A shortened name ends with a hash of the full name, so names that only differ in the removed part stay distinct.
func buildWorkflowID(name string, suffix string) string {
	if len(name)+len(suffix) <= maxWorkflowIDLength {
		return name + suffix
	}
	hash := sha256.Sum256([]byte(name))
	hashSuffix := "_" + hex.EncodeToString(hash[:8]) + suffix
	// the cut can split a multi-byte character
	return strings.ToValidUTF8(name[:maxWorkflowIDLength-len(hashSuffix)], "") + hashSuffix
}

func GetSideEffect[T any](ctx workflow.Context, f func(workflow.Context) T) T {
	sideEffect := workflow.SideEffect(ctx, func(ctx workflow.Context) any {
		return f(ctx)
	})

	var result T
	if err := sideEffect.Get(&result); err != nil {
		panic(err)
	}
	return result
}

// waitForCancellation keeps a cancelled workflow alive until its children/activities have stopped.
// Futures must be configured with WaitForCancellation so they do not resolve on the cancel request.
func waitForCancellation(ctx workflow.Context, futures ...workflow.Future) {
	if ctx.Err() == nil {
		return
	}
	waitCtx, cancel := workflow.NewDisconnectedContext(ctx)
	defer cancel()
	for _, future := range futures {
		_ = future.Get(waitCtx, nil)
	}
}

func GetFlowMetadataContext(
	ctx workflow.Context,
	input *protos.FlowContextMetadataInput,
) (workflow.Context, error) {
	metadataCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: time.Minute,
		RetryPolicy:         &temporal.RetryPolicy{MaximumInterval: time.Minute},
	})
	getMetadataFuture := workflow.ExecuteActivity(metadataCtx, flowable.GetFlowMetadata, input)
	var metadata *protos.FlowContextMetadata
	if err := getMetadataFuture.Get(metadataCtx, &metadata); err != nil {
		return ctx, err
	}
	return workflow.WithValue(ctx, internal.FlowMetadataKey, metadata), nil
}

func GetSetupFlowHeartbeatTimeout(ctx workflow.Context) time.Duration {
	return time.Duration(GetSideEffect(ctx, func(workflow.Context) int {
		return internal.PeerDBSetupFlowHeartbeatTimeoutSeconds()
	})) * time.Second
}

func GetSetupFlowWorkflowTaskTimeout(ctx workflow.Context) time.Duration {
	return time.Duration(GetSideEffect(ctx, func(workflow.Context) int {
		return internal.PeerDBSetupFlowWorkflowTaskTimeoutSeconds()
	})) * time.Second
}

func ShouldWorkflowContinueAsNew(ctx workflow.Context) bool {
	info := workflow.GetInfo(ctx)
	return info.GetContinueAsNewSuggested() &&
		(info.GetCurrentHistoryLength() > 40960 || info.GetCurrentHistorySize() > 40*1024*1024)
}

func getQRepOverwriteFullRefreshMode(wCtx workflow.Context, logger log.Logger, env map[string]string) bool {
	checkCtx := workflow.WithActivityOptions(wCtx, workflow.ActivityOptions{
		StartToCloseTimeout: time.Minute,
	})

	var fullRefreshEnabled bool
	getFullRefreshFuture := workflow.ExecuteActivity(checkCtx, flowable.PeerDBFullRefreshOverwriteMode, env)
	if err := getFullRefreshFuture.Get(checkCtx, &fullRefreshEnabled); err != nil {
		logger.Warn("Failed to check if full refresh mode is enabled", slog.Any("error", err))
		return false
	}
	return fullRefreshEnabled
}

func getClickHouseInitialLoadAllowNonEmptyTables(wCtx workflow.Context, logger log.Logger, env map[string]string) bool {
	checkCtx := workflow.WithActivityOptions(wCtx, workflow.ActivityOptions{
		StartToCloseTimeout: time.Minute,
	})

	var allow bool
	future := workflow.ExecuteActivity(checkCtx, flowable.PeerDBClickHouseInitialLoadAllowNonEmptyTables, env)
	if err := future.Get(checkCtx, &allow); err != nil {
		logger.Warn("Failed to check ClickHouse initial load allow non-empty tables", slog.Any("error", err))
		return false
	}
	return allow
}
