package peerflow

import (
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
)

const testRunID = "11111111-2222-3333-4444-555555555555"

func makePartitions(n int) []*protos.QRepPartition {
	partitions := make([]*protos.QRepPartition, n)
	for i := range partitions {
		partitions[i] = &protos.QRepPartition{PartitionId: string(rune('A' + i))}
	}
	return partitions
}

func TestDistributePartitions(t *testing.T) {
	tests := []struct {
		name       string
		numParts   int
		numBatches int
		expected   [][]string
	}{
		{
			name:       "12 partitions 3 batches",
			numParts:   12,
			numBatches: 3,
			expected:   [][]string{{"A", "D", "G", "J"}, {"B", "E", "H", "K"}, {"C", "F", "I", "L"}},
		},
		{
			name:       "10 partitions 3 batches",
			numParts:   10,
			numBatches: 3,
			expected:   [][]string{{"A", "D", "G", "J"}, {"B", "E", "H"}, {"C", "F", "I"}},
		},
		{
			name:       "5 partitions 2 batches",
			numParts:   5,
			numBatches: 2,
			expected:   [][]string{{"A", "C", "E"}, {"B", "D"}},
		},
		{
			name:       "3 partitions 5 batches",
			numParts:   3,
			numBatches: 5,
			expected:   [][]string{{"A"}, {"B"}, {"C"}},
		},
		{
			name:       "0 partitions",
			numParts:   0,
			numBatches: 3,
			expected:   nil,
		},
		{
			name:       "0 batches",
			numParts:   5,
			numBatches: 0,
			expected:   nil,
		},
		{
			name:       "1 partition 3 batches",
			numParts:   1,
			numBatches: 3,
			expected:   [][]string{{"A"}},
		},
		{
			name:       "5 partitions 1 batch",
			numParts:   5,
			numBatches: 1,
			expected:   [][]string{{"A", "B", "C", "D", "E"}},
		},
		{
			name:       "5 partitions 5 batches",
			numParts:   5,
			numBatches: 5,
			expected:   [][]string{{"A"}, {"B"}, {"C"}, {"D"}, {"E"}},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			partitions := makePartitions(tc.numParts)
			batches := distributePartitions(partitions, tc.numBatches)

			if tc.expected == nil {
				require.Nil(t, batches)
				return
			}

			require.Len(t, batches, len(tc.expected))
			for i, batch := range batches {
				require.Len(t, batch, len(tc.expected[i]))
				for j, p := range batch {
					require.Equal(t, tc.expected[i][j], p.PartitionId)
				}
			}
		})
	}
}

func TestBuildWorkflowID(t *testing.T) {
	suffix := "-" + testRunID
	longestName := strings.Repeat("a", maxWorkflowIDLength-len(suffix))

	require.Equal(t, "qrep-part-mirror"+suffix, buildWorkflowID("qrep-part-mirror", suffix))
	require.Equal(t, longestName+suffix, buildWorkflowID(longestName, suffix), "an ID at the limit is unchanged")

	shortened := buildWorkflowID(longestName+"b", suffix)
	require.Len(t, shortened, maxWorkflowIDLength)
	require.True(t, strings.HasSuffix(shortened, suffix))
	require.Equal(t, shortened, buildWorkflowID(longestName+"b", suffix), "the ID must be deterministic")
	require.NotEqual(t, shortened, buildWorkflowID(longestName+"c", suffix))

	// one of these offsets puts the cut inside a two-byte character
	for _, offset := range []string{"", "a"} {
		multiByte := buildWorkflowID(offset+strings.Repeat("é", 200), suffix)
		require.LessOrEqual(t, len(multiByte), maxWorkflowIDLength)
		require.True(t, utf8.ValidString(multiByte))
	}
}

func TestPartitionWorkflowIDFitsLimit(t *testing.T) {
	for name, tc := range map[string]struct {
		flowJobName string
		shortened   bool
	}{
		"short name is unchanged": {flowJobName: "clone_mirror_public_users"},
		"long name is shortened":  {flowJobName: strings.Repeat("n", 233), shortened: true},
	} {
		t.Run(name, func(t *testing.T) {
			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestWorkflowEnvironment()
			env.RegisterWorkflow(QRepPartitionWorkflow)
			var childID string
			env.OnWorkflow(QRepPartitionWorkflow, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
				Return(func(ctx workflow.Context, _ *protos.QRepConfig, _ *protos.QRepPartitionBatch, _ string) error {
					childID = workflow.GetInfo(ctx).WorkflowExecution.ID
					return nil
				})

			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				q := &QRepFlowExecution{config: &protos.QRepConfig{FlowJobName: tc.flowJobName}, logger: workflow.GetLogger(ctx)}
				return q.processPartitions(ctx, 1, makePartitions(1))
			})

			require.NoError(t, env.GetWorkflowError())
			if tc.shortened {
				require.Len(t, childID, maxWorkflowIDLength)
			} else {
				require.Regexp(t, "^qrep-part-"+tc.flowJobName+"-[0-9a-f-]{36}$", childID)
			}
		})
	}
}
