package durabletaskscheduler_test

import (
	"context"
	"errors"
	"os"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/microsoft/durabletask-go/api"
	durabletaskclient "github.com/microsoft/durabletask-go/client"
	"github.com/microsoft/durabletask-go/durabletaskscheduler"
	"github.com/microsoft/durabletask-go/internal/helpers"
	"github.com/microsoft/durabletask-go/internal/protos"
	"github.com/microsoft/durabletask-go/task"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

// filterGrace bounds how long a test waits for a work item that must not be
// delivered, after a control work item scheduled later has been delivered on
// the same stream.
const filterGrace = 3 * time.Second

// TestDTSParityEmptyWorkItemFilterKind pins how DTS reads a GetWorkItems
// filter message that leaves one kind's list empty (issue #219):
//   - If another kind's list isn't empty, nothing of the empty kind is
//     delivered.
//   - If every list is empty, the stream is unrestricted.
//
// Each case proves the stream works with a control work item of an allowed
// kind on the same stream. The Go SDK therefore never sends filters with an
// unrestricted kind; see TestWorkItemFiltersToProtoOmitsFiltersWithUnrestrictedKind
// in client. The in-memory host copies this; see
// TestWorkItemFiltersMatchWorkerSemantics and TestEntityWorkItemFilters in
// internal/inmemory. If this test fails after an emulator upgrade, update the
// in-memory host to match.
func TestDTSParityEmptyWorkItemFilterKind(t *testing.T) {
	type names struct {
		orchestrator, activity string
		entity                 api.EntityID
	}
	tests := []struct {
		name    string
		filters func(n names) *protos.WorkItemFilters
		run     func(s *filterScenario)
	}{
		{"orchestrations omitted", func(n names) *protos.WorkItemFilters {
			return &protos.WorkItemFilters{Entities: []*protos.EntityFilter{{Name: n.entity.Name}}}
		}, func(s *filterScenario) {
			s.scheduleOrchestration()
			s.signalEntity()
			s.abandon(s.stream.require(s.isEntity, "the entity control"))
			s.stream.requireNone(s.isOrchestration, "the orchestration")
			s.stream.close()
			s.startWorker(durabletaskclient.WithWorkItemFilters(&durabletaskclient.WorkItemFilters{
				Orchestrations: []durabletaskclient.WorkItemFilter{{Name: s.orchestrator}},
				Activities:     []durabletaskclient.WorkItemFilter{{Name: s.activity}},
				Entities:       []string{s.entityID.Name},
			}))
			s.requireOrchestrationCompleted()
			s.requireEntityRan()
		}},
		{"activities omitted", func(n names) *protos.WorkItemFilters {
			return &protos.WorkItemFilters{
				Orchestrations: []*protos.OrchestrationFilter{{Name: n.orchestrator}},
				Entities:       []*protos.EntityFilter{{Name: n.entity.Name}},
			}
		}, func(s *filterScenario) {
			s.scheduleOrchestration()
			s.completeOrchestration(s.stream.require(s.isOrchestration, "the orchestration"),
				helpers.NewScheduleTaskAction(0, s.activity, nil))
			s.signalEntity()
			s.abandon(s.stream.require(s.isEntity, "the entity control"))
			s.stream.requireNone(s.isActivity, "the activity")
			s.startWorker(durabletaskclient.WithWorkItemFilters(&durabletaskclient.WorkItemFilters{
				Activities:              []durabletaskclient.WorkItemFilter{{Name: s.activity}},
				Entities:                []string{s.entityID.Name},
				RejectAllOrchestrations: true,
			}))
			require.Eventually(s.t, func() bool { return s.activityCalls.Load() > 0 }, 30*time.Second, 50*time.Millisecond)
			// The activity's result resumes the orchestration on this stream.
			s.completeOrchestration(s.stream.require(s.isOrchestration, "the resumed orchestration"),
				helpers.NewCompleteOrchestrationAction(1, protos.OrchestrationStatus_ORCHESTRATION_STATUS_COMPLETED, nil, nil, nil))
			s.requireOrchestrationCompleted()
			// The stream may have taken the signal again; closing it releases it.
			s.stream.close()
			s.requireEntityRan()
		}},
		{"entities omitted", func(n names) *protos.WorkItemFilters {
			return &protos.WorkItemFilters{
				Orchestrations: []*protos.OrchestrationFilter{{Name: n.orchestrator}},
				Activities:     []*protos.ActivityFilter{{Name: n.activity}},
			}
		}, func(s *filterScenario) {
			s.signalEntity()
			s.scheduleOrchestration()
			s.completeOrchestration(s.stream.require(s.isOrchestration, "the orchestration control"),
				helpers.NewCompleteOrchestrationAction(0, protos.OrchestrationStatus_ORCHESTRATION_STATUS_COMPLETED, nil, nil, nil))
			s.stream.requireNone(s.isEntity, "the entity")
			s.stream.close()
			s.startWorker(durabletaskclient.WithWorkItemFilters(&durabletaskclient.WorkItemFilters{
				Entities:                []string{s.entityID.Name},
				RejectAllOrchestrations: true,
				RejectAllActivities:     true,
			}))
			s.requireEntityRan()
			s.requireOrchestrationCompleted()
		}},
		{"all lists omitted", func(names) *protos.WorkItemFilters {
			return &protos.WorkItemFilters{}
		}, func(s *filterScenario) {
			s.scheduleOrchestration()
			s.signalEntity()
			s.abandon(s.stream.require(s.isEntity, "the entity"))
			s.completeOrchestration(s.stream.require(s.isOrchestration, "the orchestration"),
				helpers.NewScheduleTaskAction(0, s.activity, nil))
			s.abandon(s.stream.require(s.isActivity, "the activity"))
			s.stream.close()
			s.startWorker()
			s.requireOrchestrationCompleted()
			s.requireEntityRan()
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			prefix := "DTSParityFilter_" + uuid.NewString()[:8] + "_"
			s := &filterScenario{
				t:            t,
				orchestrator: prefix + "Orchestrator",
				activity:     prefix + "Activity",
				entityID:     api.NewEntityID(helpers.ToLowerInvariant(prefix+"entity"), "key"),
				id:           api.InstanceID(prefix + "instance"),
				options:      filterHubOptions(t),
			}
			var connection atomic.Pointer[grpc.ClientConn]
			s.options.UnaryInterceptors = append(s.options.UnaryInterceptors, func(
				ctx context.Context,
				method string,
				request, reply any,
				conn *grpc.ClientConn,
				invoker grpc.UnaryInvoker,
				callOptions ...grpc.CallOption,
			) error {
				connection.CompareAndSwap(nil, conn)
				return invoker(ctx, method, request, reply, conn, callOptions...)
			})
			client, err := durabletaskscheduler.NewClient(context.Background(), s.options, api.DefaultLogger())
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, client.Close()) })
			require.NotNil(t, connection.Load(), "the client's Hello must have been observed")
			s.client = client
			s.rpc = protos.NewTaskHubSidecarServiceClient(connection.Load())

			var cancel context.CancelFunc
			s.ctx, cancel = context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			s.stream = openFilteredStream(t, s.ctx, s.rpc, tt.filters(names{s.orchestrator, s.activity, s.entityID}))
			tt.run(s)
		})
	}
}

// filterScenario drives one TestDTSParityEmptyWorkItemFilterKind case. Work
// that this stream must not receive is scheduled before its control, so the
// control's delivery shows the stream was serving when the withheld work was
// queued. The stream finishes every orchestration turn it takes, because the
// emulator doesn't move such an instance's later turns to differently
// filtered workers.
type filterScenario struct {
	t                          *testing.T
	ctx                        context.Context
	options                    *durabletaskscheduler.Options
	client                     *durabletaskscheduler.Client
	rpc                        protos.TaskHubSidecarServiceClient
	stream                     *filteredStream
	orchestrator, activity     string
	entityID                   api.EntityID
	id                         api.InstanceID
	activityCalls, entityCalls atomic.Int32
}

func (s *filterScenario) isOrchestration(item *protos.WorkItem) bool {
	return item.GetOrchestratorRequest().GetInstanceId() == string(s.id)
}

func (s *filterScenario) isActivity(item *protos.WorkItem) bool {
	return item.GetActivityRequest().GetName() == s.activity
}

func (s *filterScenario) isEntity(item *protos.WorkItem) bool {
	return item.GetEntityRequestV2().GetInstanceId() == s.entityID.String() ||
		item.GetEntityRequest().GetInstanceId() == s.entityID.String()
}

func (s *filterScenario) scheduleOrchestration() {
	s.t.Helper()
	_, err := s.client.ScheduleNewOrchestration(s.ctx, s.orchestrator, api.WithInstanceID(s.id))
	require.NoError(s.t, err)
	s.t.Cleanup(func() { cleanupTeardownInstance(s.t, s.client, s.id) })
}

// requireEntityRan waits until a worker has run the entity signal, so no
// signal is left for a later test to receive.
func (s *filterScenario) requireEntityRan() {
	s.t.Helper()
	require.Eventually(s.t, func() bool { return s.entityCalls.Load() > 0 }, 30*time.Second, 50*time.Millisecond)
}

func (s *filterScenario) signalEntity() {
	s.t.Helper()
	require.NoError(s.t, s.client.SignalEntity(s.ctx, s.entityID, "op"))
}

func (s *filterScenario) completeOrchestration(item *protos.WorkItem, action *protos.OrchestratorAction) {
	s.t.Helper()
	_, err := s.rpc.CompleteOrchestratorTask(s.ctx, &protos.OrchestratorResponse{
		InstanceId:      string(s.id),
		CompletionToken: item.GetCompletionToken(),
		Actions:         []*protos.OrchestratorAction{action},
	})
	require.NoError(s.t, err)
}

func (s *filterScenario) abandon(item *protos.WorkItem) {
	s.t.Helper()
	var err error
	switch {
	case item.GetActivityRequest() != nil:
		_, err = s.rpc.AbandonTaskActivityWorkItem(s.ctx, &protos.AbandonActivityTaskRequest{CompletionToken: item.GetCompletionToken()})
	default:
		_, err = s.rpc.AbandonTaskEntityWorkItem(s.ctx, &protos.AbandonEntityTaskRequest{CompletionToken: item.GetCompletionToken()})
	}
	require.NoError(s.t, err)
}

// startWorker starts a worker that runs the case's orchestration, activity and
// entity, which proves that work withheld from the stream was deliverable.
func (s *filterScenario) startWorker(options ...durabletaskclient.TaskHubGrpcWorkerOption) {
	s.t.Helper()
	registry := task.NewTaskRegistry()
	require.NoError(s.t, registry.AddOrchestratorN(s.orchestrator, func(ctx *task.OrchestrationContext) (any, error) {
		return nil, ctx.CallActivity(s.activity).Await(nil)
	}))
	require.NoError(s.t, registry.AddActivityN(s.activity, func(task.ActivityContext) (any, error) {
		s.activityCalls.Add(1)
		return nil, nil
	}))
	require.NoError(s.t, registry.AddEntityN(s.entityID.Name, func(*task.EntityContext) (any, error) {
		s.entityCalls.Add(1)
		return nil, nil
	}))
	startEmulatorWithOptions(s.t, s.options, registry, options...)
}

func (s *filterScenario) requireOrchestrationCompleted() {
	s.t.Helper()
	metadata, err := s.client.WaitForOrchestrationCompletion(s.ctx, s.id)
	require.NoError(s.t, err)
	require.Equal(s.t, api.RUNTIME_STATUS_COMPLETED, metadata.RuntimeStatus)
}

// filteredStream reads a raw GetWorkItems stream and reports any receive
// error before the test closes it.
type filteredStream struct {
	t      *testing.T
	cancel context.CancelFunc
	closed atomic.Bool
	items  chan *protos.WorkItem
	errs   chan error
	seen   []*protos.WorkItem
}

func openFilteredStream(
	t *testing.T,
	ctx context.Context,
	rpc protos.TaskHubSidecarServiceClient,
	filters *protos.WorkItemFilters,
) *filteredStream {
	t.Helper()
	streamCtx, cancel := context.WithCancel(ctx)
	s := &filteredStream{t: t, cancel: cancel, items: make(chan *protos.WorkItem, 64), errs: make(chan error, 1)}
	t.Cleanup(s.close)
	stream, err := rpc.GetWorkItems(streamCtx, &protos.GetWorkItemsRequest{
		MaxConcurrentOrchestrationWorkItems: 4,
		MaxConcurrentActivityWorkItems:      4,
		MaxConcurrentEntityWorkItems:        4,
		Capabilities:                        []protos.WorkerCapability{protos.WorkerCapability_WORKER_CAPABILITY_HISTORY_STREAMING},
		WorkItemFilters:                     filters,
	})
	require.NoError(t, err)
	go func() {
		for {
			item, err := stream.Recv()
			if err != nil {
				if !s.closed.Load() {
					s.errs <- err
				}
				return
			}
			if item.GetHealthPing() == nil {
				s.items <- item
			}
		}
	}()
	return s
}

func (s *filteredStream) close() {
	if s.closed.CompareAndSwap(false, true) {
		s.cancel()
	}
}

// next removes and returns the first received work item that matches, or nil
// after the timeout. It fails the test if the stream ends.
func (s *filteredStream) next(match func(*protos.WorkItem) bool, timeout time.Duration) *protos.WorkItem {
	s.t.Helper()
	if i := slices.IndexFunc(s.seen, match); i >= 0 {
		item := s.seen[i]
		s.seen = slices.Delete(s.seen, i, i+1)
		return item
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		select {
		case item := <-s.items:
			if match(item) {
				return item
			}
			s.seen = append(s.seen, item)
		case err := <-s.errs:
			require.NoError(s.t, errors.Join(errors.New("the filtered stream ended"), err))
		case <-timer.C:
			return nil
		}
	}
}

func (s *filteredStream) require(match func(*protos.WorkItem) bool, what string) *protos.WorkItem {
	s.t.Helper()
	item := s.next(match, 30*time.Second)
	require.NotNil(s.t, item, "%s was not delivered", what)
	return item
}

func (s *filteredStream) requireNone(match func(*protos.WorkItem) bool, what string) {
	s.t.Helper()
	require.Nil(s.t, s.next(match, filterGrace), "%s was delivered", what)
}

// TestDTSMixedWorkersWithUnrestrictedKind checks that work a worker with an
// unrestricted kind rejects locally reaches the worker it belongs to. Such a
// worker sends no filters, so DTS offers it every orchestration (issue #219).
func TestDTSMixedWorkersWithUnrestrictedKind(t *testing.T) {
	prefix := "DTSMixedFilter_" + uuid.NewString()[:8] + "_"
	options := filterHubOptions(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	var offered atomic.Int32
	recording := *options
	recording.StreamInterceptors = append(slices.Clone(options.StreamInterceptors), func(
		ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
		streamer grpc.Streamer, opts ...grpc.CallOption,
	) (grpc.ClientStream, error) {
		stream, err := streamer(ctx, desc, cc, method, opts...)
		if err != nil || method != protos.TaskHubSidecarService_GetWorkItems_FullMethodName {
			return stream, err
		}
		return &offerRecordingStream{ClientStream: stream, name: prefix + "Other", offered: &offered}, nil
	})
	mixed := task.NewTaskRegistry()
	require.NoError(t, mixed.AddOrchestratorN(prefix+"Mine", func(*task.OrchestrationContext) (any, error) { return nil, nil }))
	require.NoError(t, mixed.AddActivityN("*", func(task.ActivityContext) (any, error) { return nil, nil }))
	client, _ := startEmulatorWithOptions(t, &recording, mixed, durabletaskclient.WithAutoWorkItemFilters())

	id, err := client.ScheduleNewOrchestration(ctx, prefix+"Other")
	require.NoError(t, err)
	t.Cleanup(func() { cleanupTeardownInstance(t, client, id) })
	require.Eventually(t, func() bool { return offered.Load() > 0 }, 30*time.Second, 50*time.Millisecond,
		"the mixed worker sends no filters, so it must be offered the other orchestration")

	other := task.NewTaskRegistry()
	require.NoError(t, other.AddOrchestratorN(prefix+"Other", func(*task.OrchestrationContext) (any, error) { return "other", nil }))
	startEmulatorWithOptions(t, options, other, durabletaskclient.WithAutoWorkItemFilters())
	metadata, err := client.WaitForOrchestrationCompletion(ctx, id)
	require.NoError(t, err)
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, metadata.RuntimeStatus)
	var result string
	require.NoError(t, metadata.ReadOutput(&result))
	require.Equal(t, "other", result)
}

type offerRecordingStream struct {
	grpc.ClientStream
	name    string
	offered *atomic.Int32
}

func (s *offerRecordingStream) RecvMsg(message any) error {
	if err := s.ClientStream.RecvMsg(message); err != nil {
		return err
	}
	if item, ok := message.(*protos.WorkItem); ok {
		for _, event := range item.GetOrchestratorRequest().GetNewEvents() {
			if event.GetExecutionStarted().GetName() == s.name {
				s.offered.Add(1)
			}
		}
	}
	return nil
}

// TestDTSAutoWorkItemFiltersWithWildcardOrchestrator checks that a worker
// with automatic filters and a wildcard orchestrator receives orchestrations
// and its named activities. See issue #219.
func TestDTSAutoWorkItemFiltersWithWildcardOrchestrator(t *testing.T) {
	prefix := "DTSWildcardFilter_" + uuid.NewString()[:8] + "_"
	registry := task.NewTaskRegistry()
	require.NoError(t, registry.AddOrchestratorN("*", func(ctx *task.OrchestrationContext) (any, error) {
		var result string
		err := ctx.CallActivity(prefix + "Activity").Await(&result)
		return result, err
	}))
	require.NoError(t, registry.AddActivityN(prefix+"Activity", func(task.ActivityContext) (any, error) {
		return "done", nil
	}))
	client, _ := startEmulatorWithOptions(t, filterHubOptions(t), registry, durabletaskclient.WithAutoWorkItemFilters())

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	id, err := client.ScheduleNewOrchestration(ctx, prefix+"Orchestrator")
	require.NoError(t, err)
	t.Cleanup(func() { cleanupTeardownInstance(t, client, id) })
	metadata, err := client.WaitForOrchestrationCompletion(ctx, id)
	require.NoError(t, err)
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, metadata.RuntimeStatus)
	var result string
	require.NoError(t, metadata.ReadOutput(&result))
	require.Equal(t, "done", result)
}

// filterHubOptions returns options for a task hub used only by work-item
// filter tests. Their workers and raw streams accept work by name or not at
// all, so on a shared hub they could take other tests' work items. With
// DTS_CONNECTION_STRING the configured hub is used; against the emulator the
// hub named by DTS_FILTER_TASK_HUB must exist.
func filterHubOptions(t *testing.T) *durabletaskscheduler.Options {
	t.Helper()
	options := emulatorOptions(t)
	if os.Getenv("DTS_CONNECTION_STRING") != "" {
		return options
	}
	hub := os.Getenv("DTS_FILTER_TASK_HUB")
	if hub == "" {
		t.Skip("set DTS_FILTER_TASK_HUB to an emulator task hub reserved for work-item filter tests")
	}
	options.TaskHubName = hub
	return options
}

// TestDTSAutoWorkItemFiltersRouteUnregisteredVersions checks that a worker
// with automatic filters and a wildcard registration leaves a version it
// doesn't register to a worker that does. A versioned name doesn't fall back
// to the wildcard, so the worker would otherwise fail the work item as not
// found. See issue #219.
func TestDTSAutoWorkItemFiltersRouteUnregisteredVersions(t *testing.T) {
	for _, kind := range []string{"orchestration", "activity"} {
		t.Run(kind, func(t *testing.T) {
			prefix := "DTSVersionRoute_" + uuid.NewString()[:8] + "_"
			options := filterHubOptions(t)
			named := prefix + "Named"
			wildcard := task.NewTaskRegistry()
			compatible := task.NewTaskRegistry()
			scheduled := named
			if kind == "orchestration" {
				noop := func(*task.OrchestrationContext) (any, error) { return "wildcard", nil }
				require.NoError(t, wildcard.AddOrchestratorN("*", noop))
				require.NoError(t, wildcard.AddOrchestratorNVersion(named, "1.0", noop))
				require.NoError(t, compatible.AddOrchestratorNVersion(named, "2.0", func(*task.OrchestrationContext) (any, error) {
					return "2.0", nil
				}))
			} else {
				scheduled = prefix + "Caller"
				require.NoError(t, wildcard.AddOrchestratorN(scheduled, func(ctx *task.OrchestrationContext) (any, error) {
					var result string
					err := ctx.CallActivity(named, task.WithActivityVersion("2.0")).Await(&result)
					return result, err
				}))
				noop := func(task.ActivityContext) (any, error) { return "wildcard", nil }
				require.NoError(t, wildcard.AddActivityN("*", noop))
				require.NoError(t, wildcard.AddActivityNVersion(named, "1.0", noop))
				require.NoError(t, compatible.AddActivityNVersion(named, "2.0", func(task.ActivityContext) (any, error) {
					return "2.0", nil
				}))
			}
			var offered atomic.Int32
			recording := *options
			recording.StreamInterceptors = append(slices.Clone(options.StreamInterceptors), func(
				ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
				streamer grpc.Streamer, opts ...grpc.CallOption,
			) (grpc.ClientStream, error) {
				stream, err := streamer(ctx, desc, cc, method, opts...)
				if err != nil || method != protos.TaskHubSidecarService_GetWorkItems_FullMethodName {
					return stream, err
				}
				return &versionOfferStream{ClientStream: stream, name: named, offered: &offered}, nil
			})
			client, _ := startEmulatorWithOptions(t, &recording, wildcard, durabletaskclient.WithAutoWorkItemFilters())

			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			scheduleOptions := []api.NewOrchestrationOptions{}
			if kind == "orchestration" {
				scheduleOptions = append(scheduleOptions, api.WithVersion("2.0"))
			}
			id, err := client.ScheduleNewOrchestration(ctx, scheduled, scheduleOptions...)
			require.NoError(t, err)
			t.Cleanup(func() { cleanupTeardownInstance(t, client, id) })
			require.Eventually(t, func() bool { return offered.Load() > 0 }, 30*time.Second, 50*time.Millisecond,
				"the wildcard worker sends no filters, so it must be offered version 2.0")

			startEmulatorWithOptions(t, options, compatible, durabletaskclient.WithAutoWorkItemFilters())
			metadata, err := client.WaitForOrchestrationCompletion(ctx, id)
			require.NoError(t, err)
			require.Equal(t, api.RUNTIME_STATUS_COMPLETED, metadata.RuntimeStatus, "%v", metadata.FailureDetails)
			var result string
			require.NoError(t, metadata.ReadOutput(&result))
			require.Equal(t, "2.0", result)
		})
	}
}

// versionOfferStream counts work items for name at version 2.0.
type versionOfferStream struct {
	grpc.ClientStream
	name    string
	offered *atomic.Int32
}

func (s *versionOfferStream) RecvMsg(message any) error {
	if err := s.ClientStream.RecvMsg(message); err != nil {
		return err
	}
	item, ok := message.(*protos.WorkItem)
	if !ok {
		return nil
	}
	if activity := item.GetActivityRequest(); activity.GetName() == s.name && activity.GetVersion().GetValue() == "2.0" {
		s.offered.Add(1)
	}
	for _, event := range item.GetOrchestratorRequest().GetNewEvents() {
		if started := event.GetExecutionStarted(); started.GetName() == s.name && started.GetVersion().GetValue() == "2.0" {
			s.offered.Add(1)
		}
	}
	return nil
}
