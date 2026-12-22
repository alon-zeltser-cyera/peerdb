package peerflow

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/PeerDB-io/peerdb/flow/activities"
	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/shared/exceptions"
)

func TestPartitionKeyMayBeNull(t *testing.T) {
	schema := &protos.TableSchema{
		Columns: []*protos.FieldDescription{
			{Name: "id", Nullable: false},
			{Name: "updated_at", Nullable: true},
		},
	}

	tests := []struct {
		name         string
		partitionKey string
		exclude      []string
		expected     bool
	}{
		{name: "nullable key", partitionKey: "updated_at", expected: true},
		{name: "not null key", partitionKey: "id", expected: false},
		{name: "excluded key", partitionKey: "created_at", exclude: []string{"created_at"}, expected: true},
		{name: "unrelated exclusion", partitionKey: "id", exclude: []string{"created_at"}, expected: false},
		{name: "ctid", partitionKey: "ctid", expected: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mapping := &protos.TableMapping{PartitionKey: tc.partitionKey, Exclude: tc.exclude}
			require.Equal(t, tc.expected, partitionKeyMayBeNull(schema, mapping))
		})
	}
}

func TestFailOnNoProgressCancelsSnapshot(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterActivity(&activities.SnapshotActivity{})
	env.OnActivity(snapshot.FailSnapshotWithoutProgress, mock.Anything, "stalled-mirror", mock.Anything, mock.Anything).
		Return(nil).Twice()
	env.OnActivity(snapshot.FailSnapshotWithoutProgress, mock.Anything, "stalled-mirror", mock.Anything, mock.Anything).
		Return(temporal.NewNonRetryableApplicationError("initial load made no progress",
			exceptions.ApplicationErrorTypeIrrecoverableSnapshotNoProgress.String(), nil)).Once()

	var elapsed time.Duration
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		start := workflow.Now(ctx)
		snapshotCtx, noProgressErr := failOnNoProgress(ctx, &protos.FlowConnectionConfigsCore{FlowJobName: "stalled-mirror"})
		if err := workflow.Await(snapshotCtx, func() bool { return false }); !temporal.IsCanceledError(err) {
			return fmt.Errorf("expected the snapshot context to be cancelled, got %v", err)
		}
		elapsed = workflow.Now(ctx).Sub(start)
		return noProgressErr()
	})

	var appErr *temporal.ApplicationError
	require.ErrorAs(t, env.GetWorkflowError(), &appErr)
	require.Equal(t, exceptions.ApplicationErrorTypeIrrecoverableSnapshotNoProgress.String(), appErr.Type())
	require.Equal(t, 3*time.Hour, elapsed, "two passing hourly checks, then the third fails and stops the snapshot")
	env.AssertExpectations(t)
}

func TestGetCloneWorkflowID(t *testing.T) {
	require.Equal(t,
		"clone_my_mirror_public_users_11111111_2222_3333_4444_555555555555",
		getCloneWorkflowID("my-mirror", "public.users", testRunID))

	mirror := strings.Repeat("m", 100)
	table := strings.Repeat("s", 63) + "." + strings.Repeat("t", 62)
	first := getCloneWorkflowID(mirror, table+"1", testRunID)
	second := getCloneWorkflowID(mirror, table+"2", testRunID)
	require.Len(t, first, maxWorkflowIDLength)
	require.Len(t, second, maxWorkflowIDLength)
	require.NotEqual(t, first, second, "two tables of one snapshot must not share an ID")
}
