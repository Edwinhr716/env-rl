// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package apiservice

import (
	"context"
	"io"
	"log"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/agent-substrate/env/internal/ate"
	"github.com/agent-substrate/env/internal/internaltest/fakecontrol"
	"github.com/agent-substrate/env/internal/internaltest/synctestrapid"
	"github.com/agent-substrate/env/internal/telemetry"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"pgregory.net/rapid"
)

type wf15OpKind int

const (
	wf15OpGetProcess wf15OpKind = iota
	wf15OpResizeProcess
	wf15OpStartProcess
	wf15OpSignalProcess
	wf15OpStreamProcessOutput
	wf15OpReadFile
)

var wf15Ops = []wf15OpKind{
	wf15OpGetProcess,
	wf15OpResizeProcess,
	wf15OpStartProcess,
	wf15OpSignalProcess,
	wf15OpStreamProcessOutput,
	wf15OpReadFile,
}

func (k wf15OpKind) String() string {
	switch k {
	case wf15OpGetProcess:
		return "GetProcess"
	case wf15OpResizeProcess:
		return "ResizeProcess"
	case wf15OpStartProcess:
		return "StartProcess"
	case wf15OpSignalProcess:
		return "SignalProcess"
	case wf15OpStreamProcessOutput:
		return "StreamProcessOutput"
	case wf15OpReadFile:
		return "ReadFile"
	default:
		return "unknown"
	}
}

type wf15Router struct {
	mu               sync.Mutex
	ctrl             *fakecontrol.Server
	exists           bool
	state            ateapipb.ActorState
	modernGuest      bool
	wakeOnProbe      bool
	routerCrashText  bool
	transientDrop    bool
	streamFailOnOpen bool

	routerCalls int
	wakeProbes  int
	guestCalls  int
}

func (r *wf15Router) snapshotCounters() (routerCalls, wakeProbes, guestCalls int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.routerCalls, r.wakeProbes, r.guestCalls
}

func (r *wf15Router) unavailableErrLocked() error {
	if r.state == ateapipb.ActorState_ACTOR_STATE_CRASHED && r.routerCrashText {
		return status.Error(codes.Unavailable, "503: actor ate-env/env-1 is not running "+routerActorCrashedText+" want: ACTOR_STATE_RUNNING)")
	}
	return status.Error(codes.Unavailable, "503: actor ate-env/env-1 unavailable")
}

func (r *wf15Router) attachCaps(opts []grpc.CallOption) {
	md := metadata.Pairs(guestCapsHeader, guestCapStartRequestID)
	for _, opt := range opts {
		if tOpt, ok := opt.(grpc.TrailerCallOption); ok && tOpt.TrailerAddr != nil {
			*tOpt.TrailerAddr = metadata.Join(*tOpt.TrailerAddr, md)
		}
	}
}

func (r *wf15Router) unary(ctx context.Context, method string, req, _ any, _ *grpc.ClientConn, _ grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	if err := ctx.Err(); err != nil {
		return status.FromContextError(err).Err()
	}
	r.mu.Lock()
	r.routerCalls++
	isProbe := false
	if method == "/ateenv.v1alpha.ProcessService/GetProcess" {
		if gp, ok := req.(*ateenvv1alpha.GetProcessRequest); ok && gp.GetProcessId() == "ate-env-wake-probe" {
			isProbe = true
		}
	}
	if isProbe {
		r.wakeProbes++
	} else {
		r.guestCalls++
	}

	if !r.exists {
		r.mu.Unlock()
		return status.Error(codes.Unavailable, "503: no actor ate-env/env-1")
	}
	if r.transientDrop {
		r.transientDrop = false
		r.mu.Unlock()
		return status.Error(codes.Unavailable, "503: transient router unavailable")
	}
	if r.state != ateapipb.ActorState_ACTOR_STATE_RUNNING {
		err := r.unavailableErrLocked()
		if isProbe && r.state == ateapipb.ActorState_ACTOR_STATE_SUSPENDED && r.wakeOnProbe {
			r.state = ateapipb.ActorState_ACTOR_STATE_RUNNING
			r.ctrl.SetState(synctestEnvID, ateapipb.ActorState_ACTOR_STATE_RUNNING)
		}
		r.mu.Unlock()
		return err
	}
	modern := r.modernGuest
	r.mu.Unlock()

	if modern {
		r.attachCaps(opts)
	}
	if isProbe {
		return status.Error(codes.NotFound, "no such process")
	}
	return nil
}

func (r *wf15Router) stream(ctx context.Context, _ *grpc.StreamDesc, _ *grpc.ClientConn, method string, _ grpc.Streamer, _ ...grpc.CallOption) (grpc.ClientStream, error) {
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	r.mu.Lock()
	r.routerCalls++
	r.guestCalls++
	if !r.exists {
		r.mu.Unlock()
		return nil, status.Error(codes.Unavailable, "503: no actor ate-env/env-1")
	}
	if r.transientDrop {
		r.transientDrop = false
		err := status.Error(codes.Unavailable, "503: transient router unavailable")
		failOnOpen := r.streamFailOnOpen
		r.mu.Unlock()
		if failOnOpen {
			return nil, err
		}
		return &wf15ClientStream{ctx: ctx, recvErr: err}, nil
	}
	if r.state != ateapipb.ActorState_ACTOR_STATE_RUNNING {
		err := r.unavailableErrLocked()
		failOnOpen := r.streamFailOnOpen
		r.mu.Unlock()
		if failOnOpen {
			return nil, err
		}
		return &wf15ClientStream{ctx: ctx, recvErr: err}, nil
	}
	modern := r.modernGuest
	r.mu.Unlock()

	return &wf15ClientStream{ctx: ctx, modern: modern, method: method}, nil
}

type wf15ClientStream struct {
	grpc.ClientStream
	ctx     context.Context
	modern  bool
	method  string
	recvErr error
	sent    bool
}

func (s *wf15ClientStream) Context() context.Context     { return s.ctx }
func (s *wf15ClientStream) Header() (metadata.MD, error) { return nil, nil }
func (s *wf15ClientStream) SendMsg(any) error            { return nil }
func (s *wf15ClientStream) CloseSend() error             { return nil }
func (s *wf15ClientStream) Trailer() metadata.MD {
	if s.modern && s.recvErr == nil {
		return metadata.Pairs(guestCapsHeader, guestCapStartRequestID)
	}
	return nil
}

func (s *wf15ClientStream) RecvMsg(m any) error {
	if s.recvErr != nil {
		return s.recvErr
	}
	if s.sent {
		return io.EOF
	}
	s.sent = true
	switch msg := m.(type) {
	case *ateenvv1alpha.ProcessOutput:
		proto.Merge(msg, &ateenvv1alpha.ProcessOutput{Output: &ateenvv1alpha.ProcessOutput_Stdout{Stdout: []byte("ok")}})
	case *ateenvv1alpha.ReadFileResponse:
		proto.Merge(msg, &ateenvv1alpha.ReadFileResponse{Chunk: []byte("ok")})
	}
	return nil
}

type wf15TransportStream struct {
	mu      sync.Mutex
	trailer metadata.MD
}

func (*wf15TransportStream) Method() string               { return "/test/WF15" }
func (*wf15TransportStream) SetHeader(metadata.MD) error  { return nil }
func (*wf15TransportStream) SendHeader(metadata.MD) error { return nil }
func (t *wf15TransportStream) SetTrailer(md metadata.MD) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.trailer = metadata.Join(t.trailer, md)
	return nil
}

func (t *wf15TransportStream) startFailure() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	if v := t.trailer.Get(StartFailureKey); len(v) > 0 {
		return v[0]
	}
	return ""
}

type wf15ServerStream[Res any] struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *wf15ServerStream[Res]) Context() context.Context { return s.ctx }
func (s *wf15ServerStream[Res]) Send(*Res) error          { return nil }

type wf15SM struct {
	bt   *testing.T
	srv  *Server
	ctrl *fakecontrol.Server
	r    *wf15Router

	exists          bool
	state           ateapipb.ActorState
	crashReason     string
	modernGuest     bool
	wakeOnProbe     bool
	routerCrashText bool
	transientDrop   bool
	failGets        int
}

func newWF15SM(bt *testing.T, rt *rapid.T) *wf15SM {
	ctrl := fakecontrol.New()
	srv := New(ate.NewControlClient(ctrl.Client()), "127.0.0.1:1", "")
	srv.RouterPoolSize = 1
	srv.ReactiveWake = rapid.Bool().Draw(rt, "reactive_wake")
	srv.WakeBudget = 4 * time.Second
	srv.WakeRunningBudget = time.Second
	srv.WakeStateReadCap = 500 * time.Millisecond
	srv.Metrics = telemetry.NewMetrics()

	r := &wf15Router{ctrl: ctrl}
	conn, err := grpc.NewClient(
		"passthrough:///wf15-router",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithChainUnaryInterceptor(srv.routerUnaryInterceptor(""), r.unary),
		grpc.WithChainStreamInterceptor(srv.routerStreamInterceptor(""), r.stream),
	)
	if err != nil {
		bt.Fatalf("grpc.NewClient: %v", err)
	}
	srv.routerConns = []*grpc.ClientConn{conn}
	bt.Cleanup(srv.Close)

	return &wf15SM{
		bt:   bt,
		srv:  srv,
		ctrl: ctrl,
		r:    r,
	}
}

func (sm *wf15SM) syncRouter() {
	sm.r.mu.Lock()
	sm.r.exists = sm.exists
	sm.r.state = sm.state
	sm.r.modernGuest = sm.modernGuest
	sm.r.wakeOnProbe = sm.wakeOnProbe
	sm.r.routerCrashText = sm.routerCrashText
	sm.r.transientDrop = sm.transientDrop
	sm.r.mu.Unlock()
}

func (sm *wf15SM) Create(rt *rapid.T) {
	if sm.exists {
		rt.Skip("environment already exists")
	}
	modern := rapid.Bool().Draw(rt, "modern_guest")
	startSuspended := rapid.Bool().Draw(rt, "start_suspended")
	wakeOnProbe := rapid.Bool().Draw(rt, "wake_on_probe")
	_, err := sm.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{Id: synctestEnvID})
	if err != nil {
		rt.Fatalf("CreateEnvironment: %v", err)
	}
	initState := ateapipb.ActorState_ACTOR_STATE_RUNNING
	if startSuspended {
		initState = ateapipb.ActorState_ACTOR_STATE_SUSPENDED
		sm.ctrl.SetState(synctestEnvID, initState)
	}
	sm.exists = true
	sm.state = initState
	sm.crashReason = ""
	sm.modernGuest = modern
	sm.wakeOnProbe = wakeOnProbe
	sm.routerCrashText = false
	sm.transientDrop = false
	sm.syncRouter()
	synctest.Wait()
	targetActor := DefaultAtespace + "/" + synctestEnvID
	if sm.srv.IsAwakeCached(targetActor) {
		rt.Fatal("Create left environment cached awake")
	}
	if sm.srv.hasGuestCap(targetActor, guestCapStartRequestID) {
		rt.Fatal("Create kept stale guest capability")
	}
}

func (sm *wf15SM) Delete(rt *rapid.T) {
	if !sm.exists {
		rt.Skip("no environment")
	}
	if _, err := sm.srv.DeleteEnvironment(context.Background(), &ateenvv1alpha.DeleteEnvironmentRequest{Id: synctestEnvID}); err != nil {
		rt.Fatalf("DeleteEnvironment: %v", err)
	}
	sm.exists = false
	sm.state = ateapipb.ActorState_ACTOR_STATE_UNSPECIFIED
	sm.crashReason = ""
	sm.transientDrop = false
	sm.syncRouter()
	synctest.Wait()
	targetActor := DefaultAtespace + "/" + synctestEnvID
	if sm.srv.IsAwakeCached(targetActor) {
		rt.Fatal("Delete left environment cached awake")
	}
	if sm.srv.hasGuestCap(targetActor, guestCapStartRequestID) {
		rt.Fatal("Delete kept stale guest capability")
	}
}

func (sm *wf15SM) Crash(rt *rapid.T) {
	if !sm.exists || sm.state == ateapipb.ActorState_ACTOR_STATE_CRASHED || sm.state == ateapipb.ActorState_ACTOR_STATE_DELETING {
		rt.Skip("environment not crashable")
	}
	reason := rapid.SampledFrom([]string{"", "OOMKilled", "worker node drained"}).Draw(rt, "crash_reason")
	routerText := rapid.Bool().Draw(rt, "router_crash_text")
	if reason != "" {
		sm.ctrl.Crash(synctestEnvID, reason)
	} else if rapid.Bool().Draw(rt, "nil_crash") {
		sm.ctrl.SetState(synctestEnvID, ateapipb.ActorState_ACTOR_STATE_CRASHED)
	} else {
		sm.ctrl.Crash(synctestEnvID, "")
	}
	sm.state = ateapipb.ActorState_ACTOR_STATE_CRASHED
	sm.crashReason = reason
	sm.routerCrashText = routerText
	sm.syncRouter()
	synctest.Wait()
}

func (sm *wf15SM) MarkDeleting(rt *rapid.T) {
	if !sm.exists || sm.state == ateapipb.ActorState_ACTOR_STATE_DELETING {
		rt.Skip("not transitioning to deleting")
	}
	sm.ctrl.SetState(synctestEnvID, ateapipb.ActorState_ACTOR_STATE_DELETING)
	sm.state = ateapipb.ActorState_ACTOR_STATE_DELETING
	sm.syncRouter()
	synctest.Wait()
}

func (sm *wf15SM) SuspendOutOfBand(rt *rapid.T) {
	if !sm.exists || sm.state != ateapipb.ActorState_ACTOR_STATE_RUNNING {
		rt.Skip("not running")
	}
	wakeOnProbe := rapid.Bool().Draw(rt, "oob_wake_on_probe")
	sm.ctrl.SetState(synctestEnvID, ateapipb.ActorState_ACTOR_STATE_SUSPENDED)
	sm.state = ateapipb.ActorState_ACTOR_STATE_SUSPENDED
	sm.wakeOnProbe = wakeOnProbe
	sm.syncRouter()
	synctest.Wait()
}

func (sm *wf15SM) SuspendViaAPI(rt *rapid.T) {
	if !sm.exists || sm.state == ateapipb.ActorState_ACTOR_STATE_CRASHED || sm.state == ateapipb.ActorState_ACTOR_STATE_DELETING {
		rt.Skip("cannot suspend")
	}
	wakeOnProbe := rapid.Bool().Draw(rt, "api_wake_on_probe")
	if _, err := sm.srv.SuspendEnvironment(context.Background(), &ateenvv1alpha.SuspendEnvironmentRequest{Id: synctestEnvID}); err != nil {
		rt.Fatalf("SuspendEnvironment: %v", err)
	}
	sm.state = ateapipb.ActorState_ACTOR_STATE_SUSPENDED
	sm.wakeOnProbe = wakeOnProbe
	sm.syncRouter()
	synctest.Wait()
}

func (sm *wf15SM) InjectFaults(rt *rapid.T) {
	if !sm.exists {
		rt.Skip("no environment")
	}
	sm.transientDrop = rapid.Bool().Draw(rt, "transient_router_drop")
	failCount := rapid.IntRange(0, 3).Draw(rt, "fail_gets")
	sm.failGets = failCount
	if failCount > 0 {
		code := rapid.SampledFrom([]codes.Code{codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted}).Draw(rt, "fail_gets_code")
		sm.ctrl.FailGets(failCount, code)
	} else {
		sm.ctrl.FailGets(0, codes.OK)
	}
	sm.syncRouter()
}

func (sm *wf15SM) AdvanceClock(rt *rapid.T) {
	d := rapid.SampledFrom([]time.Duration{
		100 * time.Millisecond,
		2 * time.Second,
		defaultAwakeTTL + time.Second,
	}).Draw(rt, "advance_dur")
	time.Sleep(d)
	synctest.Wait()
}

func (sm *wf15SM) GuestCall(rt *rapid.T) {
	if !sm.exists {
		rt.Skip("no environment")
	}
	op := rapid.SampledFrom(wf15Ops).Draw(rt, "op")
	streamFailOnOpen := rapid.Bool().Draw(rt, "stream_fail_on_open")
	sm.r.mu.Lock()
	sm.r.streamFailOnOpen = streamFailOnOpen
	sm.r.mu.Unlock()

	targetActor := DefaultAtespace + "/" + synctestEnvID
	wasCached := sm.srv.IsAwakeCached(targetActor)
	hadStartCap := sm.srv.hasGuestCap(targetActor, guestCapStartRequestID)
	fastPath := sm.srv.ReactiveWake && wasCached
	isIdempotent := op != wf15OpSignalProcess && (op != wf15OpStartProcess || hadStartCap)

	stateBefore := sm.state
	reasonBefore := sm.crashReason
	wakeOnProbeBefore := sm.wakeOnProbe
	crashTextBefore := sm.routerCrashText
	dropBefore := sm.transientDrop
	failGetsBefore := sm.failGets

	getsBefore := sm.ctrl.Gets()
	routerBefore, probesBefore, guestBefore := sm.r.snapshotCounters()

	ts := &wf15TransportStream{}
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(
		"x-env-id", synctestEnvID,
		"x-env-atespace", DefaultAtespace,
	))
	ctx = grpc.NewContextWithServerTransportStream(ctx, ts)

	start := time.Now()
	var err error
	switch op {
	case wf15OpGetProcess:
		_, err = sm.srv.GetProcess(ctx, &ateenvv1alpha.GetProcessRequest{ProcessId: "p-1"})
	case wf15OpResizeProcess:
		_, err = sm.srv.ResizeProcess(ctx, &ateenvv1alpha.ResizeProcessRequest{ProcessId: "p-1", Rows: 24, Cols: 80})
	case wf15OpStartProcess:
		_, err = sm.srv.StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{Command: []string{"true"}})
	case wf15OpSignalProcess:
		_, err = sm.srv.SignalProcess(ctx, &ateenvv1alpha.SignalProcessRequest{ProcessId: "p-1", Signal: ateenvv1alpha.Signal_SIGNAL_TERM})
	case wf15OpStreamProcessOutput:
		err = sm.srv.StreamProcessOutput(&ateenvv1alpha.StreamProcessOutputRequest{ProcessId: "p-1"}, &wf15ServerStream[ateenvv1alpha.ProcessOutput]{ctx: ctx})
	case wf15OpReadFile:
		err = sm.srv.ReadFile(&ateenvv1alpha.ReadFileRequest{Path: "x"}, &wf15ServerStream[ateenvv1alpha.ReadFileResponse]{ctx: ctx})
	}
	elapsed := time.Since(start)
	synctest.Wait()

	getsDelta := sm.ctrl.Gets() - getsBefore
	routerAfter, probesAfter, guestAfter := sm.r.snapshotCounters()
	routerDelta := routerAfter - routerBefore
	probesDelta := probesAfter - probesBefore
	guestDelta := guestAfter - guestBefore
	code := status.Code(err)
	trailer := ts.startFailure()

	// Sync modeled state after router updates (wakeOnProbe, transientDrop, failGets).
	sm.r.mu.Lock()
	sm.state = sm.r.state
	sm.transientDrop = sm.r.transientDrop
	sm.r.mu.Unlock()
	sm.failGets = max(0, failGetsBefore-getsDelta)

	switch {
	case stateBefore == ateapipb.ActorState_ACTOR_STATE_RUNNING && !dropBefore:
		// Healthy guest calls must succeed with zero GetActor calls and zero backoff.
		if err != nil {
			rt.Fatalf("%s on healthy env: %v", op, err)
		}
		if getsDelta != 0 {
			rt.Fatalf("%s on healthy env issued %d GetActor calls, want 0", op, getsDelta)
		}
		if elapsed != 0 {
			rt.Fatalf("%s on healthy env took %s, want 0", op, elapsed)
		}
		if fastPath && (probesDelta != 0 || guestDelta != 1) {
			rt.Fatalf("%s healthy fast-path: probes=%d guest=%d, want 0 and 1", op, probesDelta, guestDelta)
		}
		if !fastPath && (probesDelta != 1 || guestDelta != 1) {
			rt.Fatalf("%s healthy cold: probes=%d guest=%d, want 1 and 1", op, probesDelta, guestDelta)
		}

	case stateBefore == ateapipb.ActorState_ACTOR_STATE_CRASHED && failGetsBefore == 0:
		// WF-15 / WF-2: CRASHED with healthy control plane fails at once on the first attempt.
		if code != codes.FailedPrecondition {
			rt.Fatalf("%s on CRASHED (fastPath=%t) = %v, want FailedPrecondition", op, fastPath, err)
		}
		if trailer != StartFailureCrashed {
			rt.Fatalf("%s on CRASHED trailer = %q, want %q", op, trailer, StartFailureCrashed)
		}
		if reasonBefore != "" && !strings.Contains(err.Error(), reasonBefore) {
			rt.Fatalf("%s on CRASHED err %q missing crash reason %q", op, err, reasonBefore)
		}
		if reasonBefore == "" && !strings.Contains(err.Error(), "unavailable") && !strings.Contains(err.Error(), routerActorCrashedText) {
			rt.Fatalf("%s on CRASHED empty reason err %q missing router fallback", op, err)
		}
		if elapsed != 0 {
			rt.Fatalf("%s on CRASHED took %s, want 0 backoff", op, elapsed)
		}
		if routerDelta != 1 {
			rt.Fatalf("%s on CRASHED (fastPath=%t) routerCalls=%d, want 1 (no second router probe)", op, fastPath, routerDelta)
		}
		if fastPath && probesDelta != 0 {
			rt.Fatalf("%s on CRASHED fast-path wakeProbes=%d, want 0", op, probesDelta)
		}
		if getsDelta != 1 {
			rt.Fatalf("%s on CRASHED getsDelta=%d, want 1", op, getsDelta)
		}
		if sm.srv.IsAwakeCached(targetActor) {
			rt.Fatalf("%s on CRASHED left environment cached awake", op)
		}

	case stateBefore == ateapipb.ActorState_ACTOR_STATE_DELETING && failGetsBefore == 0:
		// WF-15 / WF-2: DELETING with healthy control plane fails at once with NotFound.
		if code != codes.NotFound {
			rt.Fatalf("%s on DELETING (fastPath=%t) = %v, want NotFound", op, fastPath, err)
		}
		if trailer != "" {
			rt.Fatalf("%s on DELETING trailer = %q, want empty", op, trailer)
		}
		if elapsed != 0 {
			rt.Fatalf("%s on DELETING took %s, want 0 backoff", op, elapsed)
		}
		if routerDelta != 1 {
			rt.Fatalf("%s on DELETING (fastPath=%t) routerCalls=%d, want 1", op, fastPath, routerDelta)
		}
		if fastPath && probesDelta != 0 {
			rt.Fatalf("%s on DELETING fast-path wakeProbes=%d, want 0", op, probesDelta)
		}
		if sm.srv.IsAwakeCached(targetActor) {
			rt.Fatalf("%s on DELETING left environment cached awake", op)
		}

	case fastPath && !isIdempotent && (dropBefore || stateBefore == ateapipb.ActorState_ACTOR_STATE_SUSPENDED) && failGetsBefore == 0:
		// WF-15: non-idempotent fast-path Unavailable in non-terminal state returns Unavailable without replaying.
		if code != codes.Unavailable || trailer != "" {
			rt.Fatalf("%s non-idempotent fastPath = (%v, %q), want (Unavailable, empty)", op, err, trailer)
		}
		if routerDelta != 1 || probesDelta != 0 || getsDelta != 1 || elapsed != 0 {
			rt.Fatalf("%s non-idempotent fastPath router=%d probes=%d gets=%d elapsed=%s, want 1/0/1/0s",
				op, routerDelta, probesDelta, getsDelta, elapsed)
		}
		if sm.srv.IsAwakeCached(targetActor) {
			rt.Fatalf("%s non-idempotent fastPath left environment cached awake", op)
		}

	case fastPath && isIdempotent && stateBefore == ateapipb.ActorState_ACTOR_STATE_RUNNING && dropBefore && failGetsBefore == 0:
		// WF-11 / WF-15: idempotent fast-path Unavailable on a running actor wakes and retries once.
		if err != nil || trailer != "" {
			rt.Fatalf("%s idempotent fastPath after transient drop = (%v, %q), want (nil, empty)", op, err, trailer)
		}
		if probesDelta != 1 || guestDelta != 2 {
			rt.Fatalf("%s idempotent fastPath after drop: probes=%d guest=%d, want 1 and 2", op, probesDelta, guestDelta)
		}
		if !sm.srv.IsAwakeCached(targetActor) {
			rt.Fatalf("%s idempotent fastPath after drop did not re-cache awake", op)
		}

	case fastPath && isIdempotent && stateBefore == ateapipb.ActorState_ACTOR_STATE_SUSPENDED && wakeOnProbeBefore && !dropBefore && failGetsBefore == 0:
		// WF-11 / WF-15: idempotent fast-path Unavailable on a suspended actor wakes on probe and succeeds.
		if err != nil || trailer != "" {
			rt.Fatalf("%s idempotent fastPath on suspended actor = (%v, %q), want (nil, empty)", op, err, trailer)
		}
		if !sm.srv.IsAwakeCached(targetActor) {
			rt.Fatalf("%s idempotent fastPath on suspended actor did not re-cache awake", op)
		}

	case fastPath && (dropBefore || stateBefore != ateapipb.ActorState_ACTOR_STATE_RUNNING) && !isIdempotent && failGetsBefore > 0:
		// WF-15: non-idempotent fast-path Unavailable whose actor read fails returns original Unavailable without replaying.
		if code != codes.Unavailable {
			rt.Fatalf("%s non-idempotent fastPath + GetActor failure = %v, want Unavailable", op, err)
		}
		if routerDelta != 1 || probesDelta != 0 || getsDelta != 1 {
			rt.Fatalf("%s non-idempotent fastPath + GetActor failure: router=%d probes=%d gets=%d, want 1/0/1",
				op, routerDelta, probesDelta, getsDelta)
		}
		if sm.srv.IsAwakeCached(targetActor) {
			rt.Fatalf("%s non-idempotent fastPath left environment cached awake", op)
		}

	case fastPath && isIdempotent && stateBefore == ateapipb.ActorState_ACTOR_STATE_CRASHED && !dropBefore && crashTextBefore && failGetsBefore >= 2:
		// WF-15 + WF-17: fast-path read fails transiently, falls through to wake, and WF-17 fails fast on first probe.
		if code != codes.FailedPrecondition || trailer != StartFailureCrashed {
			rt.Fatalf("%s WF-15+WF-17 = (%v, %q), want (FailedPrecondition, %q)", op, err, trailer, StartFailureCrashed)
		}
		if elapsed != 0 || probesDelta != 1 || routerDelta != 2 {
			rt.Fatalf("%s WF-15+WF-17 elapsed=%s probes=%d router=%d, want 0s/1/2", op, elapsed, probesDelta, routerDelta)
		}
	}
}

func (sm *wf15SM) Check(rt *rapid.T) {
	if !sm.exists && sm.srv.IsAwakeCached(DefaultAtespace+"/"+synctestEnvID) {
		rt.Fatal("deleted environment still cached awake")
	}
}

// TestPropWF15ReactiveWakeCrashedStateMachine runs a rapid state machine inside
// synctestrapid.Check covering WF-15 (with WF-11, WF-12, WF-13, WF-17) across
// unary and streaming guest calls, reactive wake on/off, empty and non-empty
// crash reasons, deleting, out-of-band suspend, delete/recreate under the same
// ID, and transient router/control-plane faults.
func TestPropWF15ReactiveWakeCrashedStateMachine(t *testing.T) {
	prevOut := log.Writer()
	log.SetOutput(io.Discard)
	t.Cleanup(func() { log.SetOutput(prevOut) })

	synctestrapid.Check(t, func(bt *testing.T, rt *rapid.T) {
		sm := newWF15SM(bt, rt)
		rt.Repeat(rapid.StateMachineActions(sm))
	})
}
