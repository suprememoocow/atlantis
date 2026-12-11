// Copyright 2026 The Atlantis Authors
// SPDX-License-Identifier: Apache-2.0

package events_test

import (
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/go-github/v93/github"
	. "github.com/petergtz/pegomock/v4"
	"github.com/runatlantis/atlantis/server/events"
	"github.com/runatlantis/atlantis/server/events/command"
	"github.com/runatlantis/atlantis/server/events/models"
	"github.com/runatlantis/atlantis/server/events/models/testdata"
	vcsmocks "github.com/runatlantis/atlantis/server/events/vcs/mocks"
	"github.com/runatlantis/atlantis/server/logging"
	. "github.com/runatlantis/atlantis/testing"
)

// blockingPreWorkflowHooksRunner records the head commit of every autoplan
// that reaches pre-workflow hooks. The first call blocks until release is
// closed, which keeps that autoplan "running" while the test sends more
// webhooks.
type blockingPreWorkflowHooksRunner struct {
	mutex   sync.Mutex
	heads   []string
	started chan struct{}
	release chan struct{}
}

func newBlockingPreWorkflowHooksRunner() *blockingPreWorkflowHooksRunner {
	return &blockingPreWorkflowHooksRunner{
		started: make(chan struct{}, 10),
		release: make(chan struct{}),
	}
}

func (r *blockingPreWorkflowHooksRunner) RunPreHooks(ctx *command.Context, _ *events.CommentCommand) error {
	r.mutex.Lock()
	r.heads = append(r.heads, ctx.Pull.HeadCommit)
	first := len(r.heads) == 1
	r.mutex.Unlock()

	r.started <- struct{}{}
	if first {
		<-r.release
	}
	return nil
}

func (r *blockingPreWorkflowHooksRunner) Heads() []string {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	return append([]string(nil), r.heads...)
}

func waitForSignal(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func coalescingPull(head string) models.PullRequest {
	return models.PullRequest{
		BaseRepo:   testdata.GithubRepo,
		State:      models.OpenPullState,
		Num:        testdata.Pull.Num,
		HeadCommit: head,
	}
}

// setupAutoplanCoalescing configures the shared command runner with a
// coalescer, a blocking hook runner and an autoplan that finds no projects,
// which is what a PR with no Terraform changes looks like.
func setupAutoplanCoalescing(t *testing.T) (*blockingPreWorkflowHooksRunner, *vcsmocks.MockClient) {
	vcsClient := setup(t)
	hooks := newBlockingPreWorkflowHooksRunner()
	ch.AutoplanCoalescer = events.NewAutoplanCoalescer()
	ch.PreWorkflowHooksCommandRunner = hooks

	When(projectCommandBuilder.BuildAutoplanCommands(Any[*command.Context]())).ThenReturn([]command.ProjectContext{}, nil)
	When(workingDir.GetPullDir(Any[models.Repo](), Any[models.PullRequest]())).ThenReturn(t.TempDir(), nil)
	return hooks, vcsClient
}

// stubCurrentGithubPull makes the refresh before a queued autoplan see pull.
func stubCurrentGithubPull(pull models.PullRequest) {
	ghPull := &github.PullRequest{}
	When(githubGetter.GetPullRequest(Any[logging.SimpleLogging](), Eq(testdata.GithubRepo), Eq(testdata.Pull.Num))).ThenReturn(ghPull, nil)
	When(eventParsing.ParseGithubPull(Any[logging.SimpleLogging](), Eq(ghPull))).ThenReturn(pull, testdata.GithubRepo, testdata.GithubRepo, nil)
}

func startAutoplan(pull models.PullRequest, deliveryID string) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		ch.RunAutoplanCommand(testdata.GithubRepo, testdata.GithubRepo, pull, testdata.User, deliveryID)
	}()
	return done
}

// assertNoLockComments fails if any comment posted to the pull request is a
// working dir lock error.
func assertNoLockComments(t *testing.T, vcsClient *vcsmocks.MockClient) {
	t.Helper()
	_, _, _, comments, _ := vcsClient.VerifyWasCalled(AtLeast(0)).CreateComment(
		Any[logging.SimpleLogging](), Any[models.Repo](), Any[int](), Any[string](), Any[string]()).GetAllCapturedArguments()
	for _, comment := range comments {
		Assert(t, !strings.Contains(comment, "currently locked"), "unexpected lock error comment %q", comment)
	}
}

func TestRunAutoplanCommand_DuplicateHeadIsDropped(t *testing.T) {
	hooks, vcsClient := setupAutoplanCoalescing(t)
	pull := coalescingPull("aaa")

	done := startAutoplan(pull, "delivery-1")
	waitForSignal(t, hooks.started, "first autoplan")

	// Duplicate "opened" for the same head while the first autoplan runs.
	ch.RunAutoplanCommand(testdata.GithubRepo, testdata.GithubRepo, pull, testdata.User, "delivery-2")

	close(hooks.release)
	waitForSignal(t, done, "first autoplan to finish")

	Equals(t, []string{"aaa"}, hooks.Heads())
	projectCommandBuilder.VerifyWasCalledOnce().BuildAutoplanCommands(Any[*command.Context]())
	githubGetter.VerifyWasCalled(Never()).GetPullRequest(Any[logging.SimpleLogging](), Any[models.Repo](), Any[int]())
	assertNoLockComments(t, vcsClient)
}

func TestRunAutoplanCommand_QueuedHeadRunsAfterCurrent(t *testing.T) {
	hooks, vcsClient := setupAutoplanCoalescing(t)
	stubCurrentGithubPull(coalescingPull("ccc"))

	done := startAutoplan(coalescingPull("aaa"), "delivery-1")
	waitForSignal(t, hooks.started, "first autoplan")

	// Two pushes land while the first autoplan runs. Only the latest is kept.
	ch.RunAutoplanCommand(testdata.GithubRepo, testdata.GithubRepo, coalescingPull("bbb"), testdata.User, "delivery-2")
	ch.RunAutoplanCommand(testdata.GithubRepo, testdata.GithubRepo, coalescingPull("ccc"), testdata.User, "delivery-3")

	close(hooks.release)
	waitForSignal(t, done, "autoplans to finish")

	Equals(t, []string{"aaa", "ccc"}, hooks.Heads())
	projectCommandBuilder.VerifyWasCalled(Times(2)).BuildAutoplanCommands(Any[*command.Context]())
	assertNoLockComments(t, vcsClient)
}

func TestRunAutoplanCommand_QueuedRunsAgainstCurrentHead(t *testing.T) {
	hooks, vcsClient := setupAutoplanCoalescing(t)
	// The VCS already has a newer head than the queued webhook.
	stubCurrentGithubPull(coalescingPull("ddd"))

	done := startAutoplan(coalescingPull("aaa"), "delivery-1")
	waitForSignal(t, hooks.started, "first autoplan")
	ch.RunAutoplanCommand(testdata.GithubRepo, testdata.GithubRepo, coalescingPull("bbb"), testdata.User, "delivery-2")

	close(hooks.release)
	waitForSignal(t, done, "autoplans to finish")

	Equals(t, []string{"aaa", "ddd"}, hooks.Heads())
	assertNoLockComments(t, vcsClient)
}

func TestRunAutoplanCommand_OutOfOrderQueuedHeadIsSkipped(t *testing.T) {
	hooks, vcsClient := setupAutoplanCoalescing(t)
	// The newer "synchronize" (bbb) was handled first. The older "opened"
	// (aaa) arrives late, but the PR head is still bbb.
	stubCurrentGithubPull(coalescingPull("bbb"))

	done := startAutoplan(coalescingPull("bbb"), "delivery-2")
	waitForSignal(t, hooks.started, "first autoplan")
	ch.RunAutoplanCommand(testdata.GithubRepo, testdata.GithubRepo, coalescingPull("aaa"), testdata.User, "delivery-1")

	close(hooks.release)
	waitForSignal(t, done, "autoplans to finish")

	Equals(t, []string{"bbb"}, hooks.Heads())
	projectCommandBuilder.VerifyWasCalledOnce().BuildAutoplanCommands(Any[*command.Context]())
	assertNoLockComments(t, vcsClient)
}

func TestRunAutoplanCommand_QueuedSkippedWhenPullClosed(t *testing.T) {
	hooks, vcsClient := setupAutoplanCoalescing(t)
	closed := coalescingPull("bbb")
	closed.State = models.ClosedPullState
	stubCurrentGithubPull(closed)

	done := startAutoplan(coalescingPull("aaa"), "delivery-1")
	waitForSignal(t, hooks.started, "first autoplan")
	ch.RunAutoplanCommand(testdata.GithubRepo, testdata.GithubRepo, coalescingPull("bbb"), testdata.User, "delivery-2")

	close(hooks.release)
	waitForSignal(t, done, "autoplans to finish")

	Equals(t, []string{"aaa"}, hooks.Heads())
	assertNoLockComments(t, vcsClient)
}

func TestRunAutoplanCommand_CoalescerReleasedAfterPanic(t *testing.T) {
	setup(t)
	ch.AutoplanCoalescer = events.NewAutoplanCoalescer()
	When(projectCommandBuilder.BuildAutoplanCommands(Any[*command.Context]())).ThenPanic("panic test - if you're seeing this in a test failure this isn't the failing test")
	pull := coalescingPull("aaa")

	ch.RunAutoplanCommand(testdata.GithubRepo, testdata.GithubRepo, pull, testdata.User, "delivery-1")
	// The same head must run again rather than being dropped as a duplicate.
	ch.RunAutoplanCommand(testdata.GithubRepo, testdata.GithubRepo, pull, testdata.User, "delivery-2")

	projectCommandBuilder.VerifyWasCalled(Times(2)).BuildAutoplanCommands(Any[*command.Context]())
}
