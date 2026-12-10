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

package apiservice_test

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/agent-substrate/env/internal/apiservice"
	"github.com/agent-substrate/env/internal/ate"
	"github.com/agent-substrate/env/internal/internaltest/fakecontrol"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/timestamppb"
	"pgregory.net/rapid"
)

var allAE20ActorStates = []ateapipb.ActorState{
	ateapipb.ActorState_ACTOR_STATE_UNSPECIFIED,
	ateapipb.ActorState_ACTOR_STATE_RESUMING,
	ateapipb.ActorState_ACTOR_STATE_RUNNING,
	ateapipb.ActorState_ACTOR_STATE_SUSPENDING,
	ateapipb.ActorState_ACTOR_STATE_SUSPENDED,
	ateapipb.ActorState_ACTOR_STATE_CRASHED,
	ateapipb.ActorState_ACTOR_STATE_DELETING,
	ateapipb.ActorState(99),
	ateapipb.ActorState(1234),
}

var allAE20EnvStatuses = []ateenvv1alpha.EnvironmentStatus{
	ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_UNSPECIFIED,
	ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RESUMING,
	ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING,
	ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_PAUSED,
	ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_SUSPENDING,
	ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_SUSPENDED,
	ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_CRASHED,
	ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_DELETING,
}

func truncateUTF8Bytes(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	s = s[:maxBytes]
	for len(s) > 0 && !utf8.ValidString(s) {
		s = s[:len(s)-1]
	}
	return s
}

func genCrashReason(rt *rapid.T) string {
	kind := rapid.IntRange(0, 4).Draw(rt, "reasonKind")
	switch kind {
	case 0:
		return ""
	case 1:
		return rapid.StringOf(rapid.RuneFrom([]rune("abcXYZ0123-_:./ "))).Draw(rt, "asciiReason")
	case 2:
		return "line1: restore failed 🔥\nline2: δ-state\r\nline3: 日本語"
	case 3:
		// Up to 4,096 UTF-8 bytes including multibyte runes.
		unit := rapid.SampledFrom([]string{"x", "é", "🚀", "中", "\n"}).Draw(rt, "unit")
		n := rapid.IntRange(1, 4096).Draw(rt, "bytes")
		repeated := strings.Repeat(unit, n)
		return truncateUTF8Bytes(repeated, min(n, 4096))
	default:
		s := rapid.String().Draw(rt, "utf8Reason")
		return truncateUTF8Bytes(s, 4096)
	}
}

// TestPropAE20CrashReasonInvariant checks AE-20: Environment.crash_reason
// equals status.crash.message iff status is CRASHED, and GetEnvironment and
// paginated ListEnvironments return identical status and crash_reason across
// arbitrary crash strings, page sizes, and status filters.
func TestPropAE20CrashReasonInvariant(t *testing.T) {
	if apiservice.ActorToEnvironment(nil) != nil {
		t.Fatal("ActorToEnvironment(nil) != nil")
	}

	cert := propCert(t)
	control := fakecontrol.New()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{Certificates: []tls.Certificate{cert}})))
	ateapipb.RegisterControlServer(gs, control)
	go gs.Serve(lis)
	t.Cleanup(gs.Stop)

	client, err := ate.New(ate.Options{ControlAddr: lis.Addr().String(), SkipVerify: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })

	srv := apiservice.New(client, "127.0.0.1:1", "")
	t.Cleanup(srv.Close)

	iter := 0
	rapid.Check(t, func(rt *rapid.T) {
		iter++
		atespace := fmt.Sprintf("ae20-space-%d", iter)
		ctx := context.Background()

		n := rapid.IntRange(0, 20).Draw(rt, "actors")
		type actorSpec struct {
			id         string
			wantStatus ateenvv1alpha.EnvironmentStatus
			wantReason string
		}
		specs := make(map[string]actorSpec, n)

		for i := range n {
			id := fmt.Sprintf("env-%d-%02d", iter, i)
			state := rapid.SampledFrom(allAE20ActorStates).Draw(rt, fmt.Sprintf("state-%d", i))
			hasCrashMsg := rapid.Bool().Draw(rt, fmt.Sprintf("hasCrash-%d", i))
			msg := genCrashReason(rt)

			var crash *ateapipb.ActorCrash
			if hasCrashMsg {
				crash = &ateapipb.ActorCrash{
					Message:   msg,
					CrashTime: timestamppb.Now(),
				}
			}

			actor := &ateapipb.Actor{
				Metadata:      &ateapipb.ResourceMetadata{Atespace: atespace, Name: id},
				ActorTemplate: &ateapipb.ObjectRef{Atespace: atespace, Name: "tmpl"},
				Status: &ateapipb.ActorStatus{
					State: state,
					Crash: crash,
				},
			}
			if _, err := control.CreateActor(ctx, &ateapipb.CreateActorRequest{Actor: actor}); err != nil {
				rt.Fatalf("CreateActor(%s): %v", id, err)
			}
			control.MutateActor(id, func(a *ateapipb.Actor) {
				a.Status = &ateapipb.ActorStatus{
					State: state,
					Crash: crash,
				}
			})

			wantReason := ""
			if state == ateapipb.ActorState_ACTOR_STATE_CRASHED && crash != nil {
				wantReason = msg
			}
			wantStatus := apiservice.ActorStatusToEnvStatus(actor.Status)
			specs[id] = actorSpec{
				id:         id,
				wantStatus: wantStatus,
				wantReason: wantReason,
			}

			// Direct converter check.
			direct := apiservice.ActorToEnvironment(actor)
			if direct.GetStatus() != wantStatus || direct.GetCrashReason() != wantReason {
				rt.Fatalf("ActorToEnvironment(%s): got (%v, %q), want (%v, %q)",
					id, direct.GetStatus(), direct.GetCrashReason(), wantStatus, wantReason)
			}
		}

		// GetEnvironment check for every actor.
		for id, want := range specs {
			gotResp, err := srv.GetEnvironment(ctx, &ateenvv1alpha.GetEnvironmentRequest{
				Atespace: atespace,
				Id:       id,
			})
			if err != nil {
				rt.Fatalf("GetEnvironment(%s): %v", id, err)
			}
			gotEnv := gotResp.GetEnvironment()
			if gotEnv.GetStatus() != want.wantStatus || gotEnv.GetCrashReason() != want.wantReason {
				rt.Fatalf("GetEnvironment(%s): got (%v, %q), want (%v, %q)",
					id, gotEnv.GetStatus(), gotEnv.GetCrashReason(), want.wantStatus, want.wantReason)
			}
		}

		// Paginated ListEnvironments check with arbitrary page_size (including up to MaxListPageSize) and statuses filter.
		pageSize := rapid.IntRange(0, apiservice.MaxListPageSize+50).Draw(rt, "pageSize")
		var filterStatuses []ateenvv1alpha.EnvironmentStatus
		filterSet := map[ateenvv1alpha.EnvironmentStatus]bool{}
		for _, st := range allAE20EnvStatuses {
			if rapid.Bool().Draw(rt, fmt.Sprintf("filter-%v", st)) {
				filterStatuses = append(filterStatuses, st)
				filterSet[st] = true
			}
		}

		listed := make(map[string]*ateenvv1alpha.Environment)
		token := ""
		for steps := 0; ; steps++ {
			if steps > n+2 {
				rt.Fatalf("pagination did not terminate after %d steps", steps)
			}
			resp, err := srv.ListEnvironments(ctx, &ateenvv1alpha.ListEnvironmentsRequest{
				Atespace:  atespace,
				PageSize:  int32(pageSize),
				PageToken: token,
				Statuses:  filterStatuses,
			})
			if err != nil {
				rt.Fatalf("ListEnvironments: %v", err)
			}
			for _, env := range resp.GetEnvironments() {
				if _, dup := listed[env.GetId()]; dup {
					rt.Fatalf("duplicate environment %q in ListEnvironments", env.GetId())
				}
				listed[env.GetId()] = env
			}
			token = resp.GetNextPageToken()
			if token == "" {
				break
			}
		}

		for id, want := range specs {
			inFilter := len(filterSet) == 0 || filterSet[want.wantStatus]
			gotEnv, ok := listed[id]
			if ok != inFilter {
				rt.Fatalf("ListEnvironments(%s): present=%v want %v (status=%v filter=%v)",
					id, ok, inFilter, want.wantStatus, filterStatuses)
			}
			if ok && (gotEnv.GetStatus() != want.wantStatus || gotEnv.GetCrashReason() != want.wantReason) {
				rt.Fatalf("ListEnvironments(%s): got (%v, %q), want (%v, %q)",
					id, gotEnv.GetStatus(), gotEnv.GetCrashReason(), want.wantStatus, want.wantReason)
			}
		}
	})
}

// TestAE20GetAndListCrashReason checks AE-20 over gRPC across crashed,
// non-crashed with a stale crash message, unknown actor state, status filters,
// and a full MaxListPageSize page of 4,096-byte crash reasons.
func TestAE20GetAndListCrashReason(t *testing.T) {
	te := newFullTestEnv(t)
	ctx := context.Background()

	// Dial an additional client connection with a 32 MiB receive limit so
	// listing 1,000 crashed environments with 4,096-byte reasons fits.
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer()
	ateenvv1alpha.RegisterEnvironmentServiceServer(gs, te.srv)
	go gs.Serve(lis)
	t.Cleanup(gs.Stop)

	conn, err := grpc.NewClient(lis.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(32<<20)),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	client := ateenvv1alpha.NewEnvironmentServiceClient(conn)

	// 1. Crashed environment with multiline UTF-8 reason; crashed with empty reason.
	for _, id := range []string{"crashed-msg", "crashed-empty", "running-stale-crash", "unknown-stale-crash"} {
		if _, err := client.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: id}); err != nil {
			t.Fatalf("CreateEnvironment(%s): %v", id, err)
		}
	}
	wantMsg := "restore failed on node-7 🔥\nexit status 137"
	te.control.Crash("crashed-msg", wantMsg)
	te.control.Crash("crashed-empty", "")
	te.control.MutateActor("running-stale-crash", func(a *ateapipb.Actor) {
		a.Status = &ateapipb.ActorStatus{
			State: ateapipb.ActorState_ACTOR_STATE_RUNNING,
			Crash: &ateapipb.ActorCrash{Message: "stale message from prior crash"},
		}
	})
	te.control.MutateActor("unknown-stale-crash", func(a *ateapipb.Actor) {
		a.Status = &ateapipb.ActorStatus{
			State: ateapipb.ActorState(99),
			Crash: &ateapipb.ActorCrash{Message: "stale message on unknown state"},
		}
	})

	cases := []struct {
		id         string
		wantStatus ateenvv1alpha.EnvironmentStatus
		wantReason string
	}{
		{"crashed-msg", ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_CRASHED, wantMsg},
		{"crashed-empty", ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_CRASHED, ""},
		{"running-stale-crash", ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING, ""},
		{"unknown-stale-crash", ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_UNSPECIFIED, ""},
	}
	for _, tc := range cases {
		got, err := client.GetEnvironment(ctx, &ateenvv1alpha.GetEnvironmentRequest{Id: tc.id})
		if err != nil {
			t.Fatalf("GetEnvironment(%s): %v", tc.id, err)
		}
		if got.GetEnvironment().GetStatus() != tc.wantStatus || got.GetEnvironment().GetCrashReason() != tc.wantReason {
			t.Errorf("GetEnvironment(%s) = (%v, %q), want (%v, %q)",
				tc.id, got.GetEnvironment().GetStatus(), got.GetEnvironment().GetCrashReason(), tc.wantStatus, tc.wantReason)
		}
	}

	listed, err := client.ListEnvironments(ctx, &ateenvv1alpha.ListEnvironmentsRequest{
		Statuses: []ateenvv1alpha.EnvironmentStatus{ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_CRASHED},
	})
	if err != nil {
		t.Fatalf("ListEnvironments(CRASHED): %v", err)
	}
	if ids := envIDs(listed.GetEnvironments()); !slices.Equal(ids, []string{"crashed-empty", "crashed-msg"}) {
		t.Errorf("ListEnvironments(CRASHED) ids = %v, want [crashed-empty crashed-msg]", ids)
	}
	if listed.GetEnvironments()[0].GetCrashReason() != "" || listed.GetEnvironments()[1].GetCrashReason() != wantMsg {
		t.Errorf("ListEnvironments(CRASHED) reasons = [%q %q], want [%q %q]",
			listed.GetEnvironments()[0].GetCrashReason(), listed.GetEnvironments()[1].GetCrashReason(), "", wantMsg)
	}

	// 2. Full MaxListPageSize (1,000) page of crashed environments with 4,096-byte reasons.
	const fullPageAtespace = "ae20-full"
	names := seedActors(t, te.control, fullPageAtespace, "c", apiservice.MaxListPageSize)
	largePrefix := strings.Repeat("a", 4090)
	for i, name := range names {
		msg := fmt.Sprintf("%s%06d", largePrefix, i)
		if len(msg) != 4096 {
			t.Fatalf("len(msg) = %d, want 4096", len(msg))
		}
		te.control.Crash(name, msg)
	}
	fullResp, err := client.ListEnvironments(ctx, &ateenvv1alpha.ListEnvironmentsRequest{
		Atespace: fullPageAtespace,
		PageSize: apiservice.MaxListPageSize,
	})
	if err != nil {
		t.Fatalf("ListEnvironments(1000): %v", err)
	}
	if len(fullResp.GetEnvironments()) != apiservice.MaxListPageSize {
		t.Fatalf("ListEnvironments(1000) returned %d envs, want %d", len(fullResp.GetEnvironments()), apiservice.MaxListPageSize)
	}
	for i, env := range fullResp.GetEnvironments() {
		want := fmt.Sprintf("%s%06d", largePrefix, i)
		if env.GetCrashReason() != want {
			t.Fatalf("env[%d].CrashReason len=%d, want 4096 suffix %06d", i, len(env.GetCrashReason()), i)
		}
	}
}
