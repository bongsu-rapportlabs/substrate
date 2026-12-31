//go:build linux

// Copyright 2026 The Agent Substrate Authors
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

package main

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"sync"
	"testing"
	"testing/synctest"

	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"

	"go.ate.dev/substrate/cmd/ateworker-gvisor/internal/cgroupstats"
	"go.ate.dev/substrate/internal/actorlock"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/ateworker/cgroup"
	"go.ate.dev/substrate/internal/ateworker/memborrow"
	"go.ate.dev/substrate/internal/resources"
)

func TestAdmitActorEnforcesTheCeilingConcurrently(t *testing.T) {
	const ceiling = 8
	s := &AteWorkerService{
		locks:     actorlock.New(),
		actors:    map[string]*hostedActor{},
		maxActors: ceiling,
	}

	var wg sync.WaitGroup
	for i := range ceiling * 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _, _ = s.admitActor(resources.ActorAttribution{UID: fmt.Sprintf("actor-%d", i)}, "", 0)
		}()
	}
	wg.Wait()

	if got := len(s.hostedActors()); got != ceiling {
		t.Errorf("admitted %d actors, want the ceiling of %d", got, ceiling)
	}
}

// Re-admitting an actor that is already hosted keeps its slot, so it succeeds
// on a full worker and a retry cannot lose its place to another actor.
func TestAdmitActorKeepsAHostedActorsSlot(t *testing.T) {
	const firstUID = "754f3dc4-2996-41c4-8e5a-a1b79e6678d5"
	const nextUID = "a6ba5a75-ad36-48fc-ad2e-e845527a25b1"
	s := &AteWorkerService{actors: map[string]*hostedActor{}, maxActors: 1}
	first, _, err := s.admitActor(resources.ActorAttribution{UID: "actor-a"}, firstUID, 0)
	if err != nil {
		t.Fatal(err)
	}
	again, _, err := s.admitActor(resources.ActorAttribution{UID: "actor-a"}, nextUID, 0)
	if err != nil {
		t.Fatalf("re-admitting a hosted actor on a full worker: %v", err)
	}
	if first.activationUID != firstUID || again.activationUID != nextUID {
		t.Errorf("activation UIDs = %q, %q, want %q, %q", first.activationUID, again.activationUID, firstUID, nextUID)
	}
	if again == first {
		t.Error("re-admission kept the old record; readers could not tell the incarnations apart")
	}
	// ResourceExhausted, so the control plane treats it as a capacity miss.
	if _, _, err := s.admitActor(resources.ActorAttribution{UID: "actor-b"}, "", 0); apierror.Code(err) != codes.ResourceExhausted {
		t.Errorf("admitting past the ceiling: got %v, want ResourceExhausted", err)
	}
	if got := len(s.hostedActors()); got != 1 {
		t.Errorf("hosting %d actors, want 1", got)
	}
}

// TestDrainingActorsStillCountAgainstTheCeiling checks capacity during teardown.
func TestDrainingActorsStillCountAgainstTheCeiling(t *testing.T) {
	s := &AteWorkerService{
		locks:     actorlock.New(),
		actors:    map[string]*hostedActor{},
		maxActors: 1,
		draining:  1,
	}
	if _, err := s.hostActor(context.Background(), resources.ActorAttribution{UID: "actor-a"}, "", nil, 0); err == nil {
		t.Error("admitted an actor while a draining one still held the only place")
	}
}

// TestGracefulShutdownStopsAnActorRestoredDuringTheWait checks that an actor
// whose restore finishes while shutdown waits still gets SIGTERM.
func TestGracefulShutdownStopsAnActorRestoredDuringTheWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &AteWorkerService{
			locks:     actorlock.New(),
			inFlight:  actorlock.NewInFlight(),
			actors:    map[string]*hostedActor{},
			maxActors: 1,
			readSandboxCgroup: func(string) (cgroupstats.Sample, error) {
				return cgroupstats.Sample{}, fs.ErrNotExist
			},
		}
		release := s.inFlight.Add("actor-a", rpcRestoreWorkload)

		returned := make(chan struct{})
		go func() {
			defer close(returned)
			s.gracefulShutdown(context.Background())
		}()
		synctest.Wait()

		// The restore finishes.
		if _, _, err := s.admitActor(resources.ActorAttribution{UID: "actor-a"}, "", 0); err != nil {
			t.Fatal(err)
		}
		f := newFakeRunsc("app")
		s.setSession("actor-a", &workloadSession{rcmd: f, containers: []string{"app"}})
		release()
		<-returned

		assertCalls(t, f, "kill app SIGTERM", "wait app")
	})
}

// TestGracefulShutdownLetsASuspendFinish checks that shutdown never signals an
// actor whose checkpoint is in flight.
func TestGracefulShutdownLetsASuspendFinish(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &AteWorkerService{
			locks:     actorlock.New(),
			inFlight:  actorlock.NewInFlight(),
			actors:    map[string]*hostedActor{},
			maxActors: 1,
			readSandboxCgroup: func(string) (cgroupstats.Sample, error) {
				return cgroupstats.Sample{}, fs.ErrNotExist
			},
		}
		if _, _, err := s.admitActor(resources.ActorAttribution{UID: "actor-a"}, "", 0); err != nil {
			t.Fatal(err)
		}
		f := newFakeRunsc("app")
		s.setSession("actor-a", &workloadSession{rcmd: f, containers: []string{"app"}})
		release := s.inFlight.Add("actor-a", rpcCheckpointWorkload)

		returned := make(chan struct{})
		go func() {
			defer close(returned)
			s.gracefulShutdown(context.Background())
		}()
		synctest.Wait()

		select {
		case <-returned:
			t.Fatal("gracefulShutdown returned while the checkpoint was in flight")
		default:
		}
		assertCalls(t, f)

		// The checkpoint finishes and unhosts the actor.
		if err := s.unhostActor(context.Background(), "actor-a"); err != nil {
			t.Fatal(err)
		}
		release()
		<-returned

		assertCalls(t, f)
	})
}

// TestBeginRPCRegistersBeforeCheckingForADrain checks registration and drain rejection.
func TestBeginRPCRegistersBeforeCheckingForADrain(t *testing.T) {
	s := &AteWorkerService{locks: actorlock.New(), inFlight: actorlock.NewInFlight()}

	release, err := s.beginRPC("actor-a", rpcRunWorkload)
	if err != nil {
		t.Fatalf("beginRPC on a live ateworker: %v", err)
	}
	if _, ok := s.inFlight.Names()["actor-a"]; !ok {
		t.Error("an admitted RPC is not visible to shutdown")
	}
	release()

	// Draining: refused, and nothing left behind for shutdown to wait on.
	s.shuttingDown.Store(true)
	if _, err := s.beginRPC("actor-b", rpcRunWorkload); err == nil {
		t.Error("beginRPC admitted an RPC while draining")
	}
	if got := s.inFlight.Names(); len(got) != 0 {
		t.Errorf("a refused RPC stayed registered: %v", got)
	}
}

func TestUnbookedMemory(t *testing.T) {
	const limit = 4 << 30
	s := &AteWorkerService{actors: map[string]*hostedActor{
		"a": {memoryBytes: 1 << 30},
		"b": {memoryBytes: 256 << 20},
	}}
	if got, want := s.unbookedMemory(limit), int64(limit-memoryReservedBytes-1<<30-256<<20); got != want {
		t.Errorf("unbookedMemory() = %d, want %d", got, want)
	}
}

func TestCheckpointCacheLimitUnderOvercommit(t *testing.T) {
	const (
		podLimit = 4 << 30
		margin   = 32 << 20
	)
	// Peer bursts above its request, leaving only 150 MiB of free pod memory
	// (after the 32 MiB margin). Actor A booked 1 GiB and currently uses
	// 400 MiB (624 MiB unused booking). checkpointCacheLimit must cap memory.high
	// at actual free pod memory (150 MiB) instead of double-counting booked-used
	// on top of borrowed (624 + 150 = 774 MiB).
	s := &AteWorkerService{
		actors: map[string]*hostedActor{
			"a": {memoryBytes: 1 << 30},
			"b": {memoryBytes: 1 << 30},
		},
		readActorLeafMemory: func(string) (int64, error) { return 400 << 20, nil },
	}
	s.borrow = &memborrow.Ledger{
		Unbooked:  s.unbookedMemory,
		PodMemory: func() (int64, int64, error) { return podLimit, podLimit - (150<<20 + margin), nil },
	}
	high, borrowed, done := s.checkpointCacheLimit(s.actors["a"], "a")
	if high != 150<<20 || borrowed != 150<<20 {
		t.Fatalf("checkpointCacheLimit() = (%d, %d), want (%d, %d)", high, borrowed, int64(150<<20), int64(150<<20))
	}
	// A second concurrent checkpoint sees podFree exhausted and gets headroom.
	high2, borrowed2, done2 := s.checkpointCacheLimit(s.actors["b"], "b")
	if high2 != checkpointWriteHeadroom || borrowed2 != 0 {
		t.Fatalf("concurrent checkpointCacheLimit() = (%d, %d), want (%d, 0)", high2, borrowed2, int64(checkpointWriteHeadroom))
	}
	done2()
	done()
	s.borrow.Return(borrowed)

	// When the pod has enough actual free memory and unbooked capacity to cover
	// the entire checkpoint (used = 400 MiB), memory.high is left unset (0).
	s.borrow.PodMemory = func() (int64, int64, error) { return podLimit, 1 << 30, nil }
	high, borrowed, done = s.checkpointCacheLimit(s.actors["a"], "a")
	defer done()
	if high != 0 || borrowed != 400<<20 {
		t.Fatalf("checkpointCacheLimit() with ample pod memory = (%d, %d), want (0, %d)", high, borrowed, int64(400<<20))
	}
}

func TestStartGuard(t *testing.T) {
	const mib = 1 << 20
	var limit, used int64 = 2000 * mib, 800 * mib
	a := &hostedActor{memoryBytes: 256 * mib}
	b := &hostedActor{memoryBytes: 512 * mib}
	s := &AteWorkerService{throttleMemory: true, actors: map[string]*hostedActor{"a": a, "b": b}}
	s.borrow = &memborrow.Ledger{Unbooked: s.unbookedMemory, PodMemory: func() (int64, int64, error) { return limit, used, nil }}
	start := func(h *hostedActor, n int64, ok bool) func() {
		t.Helper()
		release, err := s.reserveStart(h, n)
		if ok && err != nil || !ok && apierror.Code(err) != codes.ResourceExhausted {
			t.Fatalf("reserveStart(%d) = %v, want success %t", n, err, ok)
		}
		return release
	}
	// A second activation cannot spend what the first has not yet faulted in.
	done := start(a, 768*mib, true)
	start(b, 512*mib, false)
	done()
	done()
	// A checkpoint also holds memory until the write completes.
	_, borrowed, _, finish := s.borrow.CacheBudget(600*mib, 256*mib, checkpointWriteHeadroom)
	start(b, 512*mib, false)
	finish()
	s.borrow.Return(borrowed)
	start(b, 512*mib, true)()
	used = 1550 * mib
	start(b, 512*mib, false)
	used = 800 * mib
	start(b, 512*mib, true)()
	limit = 0
	start(a, 768*mib, false)
	s.borrow.PodMemory = func() (int64, int64, error) { return 0, 0, fs.ErrPermission }
	start(a, 768*mib, false)
	delete(s.actors, "a")
	start(b, 512*mib, true)()
}

func TestConcurrentStartGuard(t *testing.T) {
	const mib = 1 << 20
	s := &AteWorkerService{throttleMemory: true, actors: map[string]*hostedActor{}}
	s.borrow = &memborrow.Ledger{Unbooked: s.unbookedMemory, PodMemory: func() (int64, int64, error) { return 4000 * mib, 1600 * mib, nil }}
	for i := range 32 {
		s.actors[fmt.Sprint(i)] = &hostedActor{memoryBytes: 64 * mib}
	}
	var wg sync.WaitGroup
	releases := make(chan func(), 32)
	for _, actor := range s.actors {
		wg.Go(func() {
			release, err := s.reserveStart(actor, 500*mib)
			if err == nil {
				releases <- release
			} else if apierror.Code(err) != codes.ResourceExhausted {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	close(releases)
	if len(releases) != 4 {
		t.Errorf("accepted %d concurrent starts, want 4", len(releases))
	}
	for release := range releases {
		release()
	}
}

func TestOvercommitRequiresPressureMonitor(t *testing.T) {
	a := &hostedActor{memoryBytes: 256 << 20}
	s := &AteWorkerService{actors: map[string]*hostedActor{"a": a}}
	s.borrow = &memborrow.Ledger{Unbooked: s.unbookedMemory, PodMemory: func() (int64, int64, error) { return 2 << 30, 128 << 20, nil }}
	if _, err := s.reserveStart(a, 512<<20); apierror.Code(err) != codes.ResourceExhausted {
		t.Fatalf("unmonitored activation returned %v", err)
	}
}

// Exercise admission against a real, isolated cgroup when explicitly requested.
// Touch a bounded mapping and prove both rejection and recovery without an OOM.
func TestStartGuardCgroup(t *testing.T) {
	if os.Getenv("SUBSTRATE_TEST_MEMORY_GUARD") != "1" {
		t.Skip("requires a dedicated container with a finite memory limit")
	}
	const mib = 1 << 20
	limit, used, err := cgroup.PodMemory()
	if err != nil || limit < 512*mib || limit > 8<<30 || used > limit/2 {
		t.Fatalf("bad test cgroup limit=%d used=%d err=%v", limit, used, err)
	}
	s := &AteWorkerService{actors: map[string]*hostedActor{}, throttleMemory: cgroup.PSIEnabled(cgroup.Root)}
	s.borrow = &memborrow.Ledger{Unbooked: s.unbookedMemory}
	t.Logf("pressure monitor available=%t", s.throttleMemory)
	reserve := s.reserveStart
	if !s.throttleMemory {
		// Verify the worker refuses overcommit, then exercise only the
		// accounting layer on this kernel.
		if _, err := s.reserveStart(&hostedActor{memoryBytes: limit / 16}, limit/8); apierror.Code(err) != codes.ResourceExhausted {
			t.Fatal("missing PSI did not block admission")
		}
		t.Log("no PSI: worker refused overcommit, testing ledger directly")
		reserve = func(_ *hostedActor, n int64) (func(), error) {
			release, ok := s.borrow.ReserveStart(n, memoryReservedBytes, func() bool { return true })
			if !ok {
				return nil, apierror.ResourceExhausted("full")
			}
			return release, nil
		}
	}
	a := &hostedActor{memoryBytes: limit / 16}
	s.actors["a"] = a
	ceiling := limit - used - max(memoryReservedBytes, limit/10) - 64*mib
	done, err := reserve(a, ceiling)
	if err != nil {
		t.Fatal(err)
	}
	done()
	buf, err := unix.Mmap(-1, 0, 128*mib, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE|unix.MAP_ANON)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < len(buf); i += os.Getpagesize() {
		buf[i] = 1
	}
	_, peak, err := cgroup.PodMemory()
	if err != nil {
		t.Fatal(err)
	}
	if release, err := reserve(a, ceiling); apierror.Code(err) != codes.ResourceExhausted {
		if err == nil {
			release()
		}
		t.Errorf("expected pressure rejection, got %v", err)
	}
	if err := unix.Munmap(buf); err != nil {
		t.Fatal(err)
	}
	done, err = reserve(a, ceiling)
	if err != nil {
		t.Fatalf("did not recover after release: %v", err)
	}
	done()
	t.Logf("limit=%d MiB baseline=%d MiB loaded=%d MiB recovery=ok", limit/mib, used/mib, peak/mib)
	delete(s.actors, "a")
	for _, n := range []int{10, 30, 50} {
		s.actors = map[string]*hostedActor{}
		for i := range n {
			s.actors[fmt.Sprint(i)] = &hostedActor{memoryBytes: limit / 64}
		}
		var wg sync.WaitGroup
		accepted := make(chan func(), n)
		for _, actor := range s.actors {
			wg.Go(func() {
				release, err := reserve(actor, limit/24)
				if err == nil {
					accepted <- release
				} else if apierror.Code(err) != codes.ResourceExhausted {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		close(accepted)
		t.Logf("parallel=%d accepted=%d rejected=%d", n, len(accepted), n-len(accepted))
		if len(accepted) == 0 || len(accepted) > 21 || (n == 10 && len(accepted) != 10) {
			t.Errorf("unexpected admission count %d", len(accepted))
		}
		for release := range accepted {
			release()
		}
	}
}
