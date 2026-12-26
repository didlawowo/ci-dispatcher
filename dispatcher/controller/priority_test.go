package controller

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/actions/scaleset"
	"github.com/actions/scaleset/dispatcher/catalog"
	"github.com/actions/scaleset/dispatcher/claim"
	"github.com/actions/scaleset/dispatcher/gh"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
)

// prioWorld fakes the cluster, the sessions and the label lookup: every
// created pod runs on its node, every acquired job is assigned.
type prioWorld struct {
	PodAPI
	gh.API
	Mailbox
	t *testing.T
	c *Controller

	mu         sync.Mutex
	now        time.Time
	pods       []*corev1.Pod
	order      []int64        // acquisitions, in order
	assigned   map[string]int // queue → TotalAssignedJobs
	labelled   map[int64]bool // runs of labelled pull requests
	lookupErr  error
	acquireErr error
	lookups    int
}

func (w *prioWorld) Managed() []*corev1.Pod {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.pods)
}
func (w *prioWorld) RunnerPods() []*corev1.Pod { return w.Managed() }
func (w *prioWorld) Create(_ context.Context, p *corev1.Pod) (*corev1.Pod, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	p.UID, p.Spec.NodeName, p.Status.Phase = types.UID(p.Name), "node-a", corev1.PodRunning
	w.pods = append(w.pods, p)
	return p, nil
}
func (w *prioWorld) Delete(context.Context, string, types.UID) error {
	w.t.Error("a pod was deleted: priority must never stop a job")
	return nil
}
func (w *prioWorld) GenerateJIT(context.Context, string, int, string) (gh.JIT, error) {
	return gh.JIT{RunnerID: 1, Config: "jit"}, nil
}
func (w *prioWorld) Deposit(string, string, claim.Payload) error { return nil }
func (w *prioWorld) Ready(string) (time.Time, bool)              { return time.Time{}, false }

func (w *prioWorld) Delivered(string) bool { return true }
func (w *prioWorld) Forget(string)         {}

func (w *prioWorld) PriorityRuns(context.Context, string, string) (map[int64]bool, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.lookups++
	if w.lookupErr != nil {
		return nil, w.lookupErr
	}
	out := map[int64]bool{}
	for k := range w.labelled {
		out[k] = true
	}
	return out, nil
}

// newPrioWorld serves repositories a and b (queues qa and qb).
func newPrioWorld(t *testing.T, enforce bool, places, maxRunners int) *prioWorld {
	t.Helper()
	w := &prioWorld{t: t, now: time.Now(), assigned: map[string]int{}, labelled: map[int64]bool{}}
	cfg, q := newColdTestConfig(t, w, w, w, "registry/dispatcher@sha256:abc")
	cfg.Catalog.Capacity = catalog.Capacity{Enforce: enforce, Nodes: map[string]catalog.NodeCapacity{"node-a": {Places: places}}}
	cfg.Catalog.Priority.Label = "ci:priority"
	cfg.Priority = w
	cfg.Now = func() time.Time { w.mu.Lock(); defer w.mu.Unlock(); return w.now }
	q.MaxRunners = maxRunners
	qa, qb := q, q
	qa.Name, qa.Repo, qb.Name, qb.Repo = "qa", "a", "qb", "b"
	cfg.Queues = []catalog.Queue{qa, qb}
	w.c = New(cfg)
	w.c.OnScaleSet("qa", 1)
	w.c.OnScaleSet("qb", 1)
	return w
}

// offer hands jobs to a queue; the run ID of a job is its request ID.
func (w *prioWorld) offer(queue string, ids ...int64) {
	var jobs []*scaleset.JobAvailable
	for _, id := range ids {
		jobs = append(jobs, &scaleset.JobAvailable{JobMessageBase: scaleset.JobMessageBase{RunnerRequestID: id, WorkflowRunID: id}})
	}
	w.c.OnOffers(queue, jobs, func(_ context.Context, ids []int64) ([]int64, error) {
		w.mu.Lock()
		defer w.mu.Unlock()
		if w.acquireErr != nil {
			return nil, w.acquireErr
		}
		w.order = append(w.order, ids...)
		w.assigned[queue] += len(ids)
		return ids, nil
	})
	w.settle()
}

// settle reconciles until nothing moves, the statistics following.
func (w *prioWorld) settle() {
	for range 6 {
		w.c.Reconcile(context.Background())
		deadline := time.Now().Add(2 * time.Second)
		for {
			w.c.mu.Lock()
			busy := len(w.c.prio.acquiring) + w.c.queues["qa"].inflight + w.c.queues["qb"].inflight
			w.c.mu.Unlock()
			if busy == 0 {
				break
			}
			if time.Now().After(deadline) {
				w.t.Fatal("still busy")
			}
			time.Sleep(time.Millisecond)
		}
		time.Sleep(2 * time.Millisecond) // background label lookups
		for _, q := range []string{"qa", "qb"} {
			w.mu.Lock()
			n := w.assigned[q]
			w.mu.Unlock()
			w.c.OnStatistics(q, &scaleset.RunnerScaleSetStatistic{TotalAssignedJobs: n})
		}
	}
}

// finish ends the oldest running job of a queue.
func (w *prioWorld) finish(queue string) {
	w.t.Helper()
	repo := strings.TrimPrefix(queue, "q")
	w.mu.Lock()
	i := slices.IndexFunc(w.pods, func(p *corev1.Pod) bool { return p.Labels[w.c.cfg.Labels.Repo()] == repo })
	if i < 0 {
		w.mu.Unlock()
		w.t.Fatalf("no running job in %s", queue)
	}
	pod := w.pods[i]
	w.pods = slices.Delete(w.pods, i, i+1)
	w.assigned[queue]--
	n := w.assigned[queue]
	w.mu.Unlock()
	// The pod goes before GitHub reports the end of its job.
	w.c.OnPod(pod, true)
	w.c.Reconcile(context.Background())
	w.c.OnJobCompleted(queue, &scaleset.JobCompleted{RunnerName: pod.Name})
	w.c.OnStatistics(queue, &scaleset.RunnerScaleSetStatistic{TotalAssignedJobs: n})
	w.settle()
}

func (w *prioWorld) label(ids ...int64) {
	w.mu.Lock()
	for _, id := range ids {
		w.labelled[id] = true
	}
	w.now = w.now.Add(priorityRefresh)
	w.mu.Unlock()
	w.settle()
}

func (w *prioWorld) want(ids ...int64) {
	w.t.Helper()
	w.mu.Lock()
	defer w.mu.Unlock()
	if !slices.Equal(w.order, ids) {
		w.t.Fatalf("jobs acquired in order %v, want %v", w.order, ids)
	}
}

func (w *prioWorld) metrics() string {
	rec := httptest.NewRecorder()
	w.c.cfg.Metrics.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	return rec.Body.String()
}

// Last to arrive in its repository, the priority job takes the next place,
// with or without an enforced budget.
func TestPriorityJobArrivedLastGoesFirstInItsRepository(t *testing.T) {
	for _, enforce := range []bool{true, false} {
		t.Run(fmt.Sprint("enforce=", enforce), func(t *testing.T) {
			w := newPrioWorld(t, enforce, 1, 1)
			w.labelled[4] = true
			w.offer("qa", 1, 2, 3)
			w.offer("qa", 4)
			w.want(1) // the running job is left alone
			w.finish("qa")
			w.want(1, 4)
			w.finish("qa")
			w.want(1, 4, 2)
			if line := `ci_dispatcher_priority_jobs_total{repository="a"} 1`; !strings.Contains(w.metrics(), line) {
				t.Fatalf("metric %s not exposed", line)
			}
		})
	}
}

func TestPriorityJobGoesFirstAcrossRepositories(t *testing.T) {
	w := newPrioWorld(t, true, 1, 6)
	w.labelled[9] = true
	w.offer("qa", 1, 2, 3)
	w.offer("qb", 8, 9)
	w.want(1)
	w.finish("qa")
	w.want(1, 9)
}

// A queue that keeps idle runners does not refill them before the job.
func TestPriorityJobGoesBeforeIdleRunners(t *testing.T) {
	w := newPrioWorld(t, true, 2, 6)
	w.offer("qa", 1, 2)
	w.c.queues["qa"].q.MinRunners = 1
	w.labelled[9] = true
	w.offer("qb", 9)
	w.finish("qa")
	w.want(1, 2, 9)
}

func TestLabelAddedAfterTheJobIsQueued(t *testing.T) {
	w := newPrioWorld(t, true, 1, 6)
	w.offer("qa", 1, 2, 3, 4)
	w.label(4)
	w.finish("qa")
	w.want(1, 4)
}

// With no label readable, jobs are served in order and none is stuck.
func TestLabelLookupFailureKeepsTheOrder(t *testing.T) {
	w := newPrioWorld(t, true, 1, 6)
	w.labelled[3] = true
	w.offer("qa", 1, 2, 3) // 3 is known as priority
	w.mu.Lock()
	w.lookupErr = errors.New("HTTP 502")
	w.now = w.now.Add(priorityRefresh)
	w.mu.Unlock()
	w.settle()
	w.finish("qa")
	w.want(1, 2)
	w.finish("qa")
	w.want(1, 2, 3)
}

// Normal jobs get one place in four while priority jobs keep coming, in the
// same repository and in another one.
func TestPriorityDoesNotStarveNormalJobs(t *testing.T) {
	for _, queue := range []string{"qa", "qb"} {
		t.Run(queue, func(t *testing.T) {
			w := newPrioWorld(t, true, 1, 6)
			for id := int64(100); id < 120; id++ {
				w.labelled[id] = true
			}
			w.offer("qa", 1)
			w.offer(queue, 2, 3)
			for id := int64(100); id < 120; id++ {
				w.offer("qa", id)
			}
			for range 8 {
				w.mu.Lock()
				running := "q" + w.pods[0].Labels[w.c.cfg.Labels.Repo()]
				w.mu.Unlock()
				w.finish(running)
			}
			w.want(1, 100, 101, 102, 2, 103, 104, 105, 3)
		})
	}
}

func TestFreePlacesAreUsedWithoutWaitingForALabel(t *testing.T) {
	w := newPrioWorld(t, true, 4, 2)
	w.offer("qa", 1, 2)
	w.offer("qb", 3, 4)
	if len(w.order) != 4 || w.lookups != 0 {
		t.Fatalf("acquired %v with %d label lookups, want 4 jobs and no lookup", w.order, w.lookups)
	}
}

func TestFailedAcquisitionIsRetried(t *testing.T) {
	w := newPrioWorld(t, true, 1, 6)
	w.acquireErr = errors.New("HTTP 502")
	w.offer("qa", 1)
	w.want()
	w.mu.Lock()
	w.acquireErr = nil
	w.now = w.now.Add(acquireRetry)
	w.mu.Unlock()
	w.settle()
	w.want(1)
}

func TestHeldJobsLeaveWithTheirSession(t *testing.T) {
	w := newPrioWorld(t, true, 1, 6)
	w.offer("qa", 1, 2, 3)
	w.offer("qa", 2) // redelivered
	w.c.OnJobCompleted("qa", &scaleset.JobCompleted{JobMessageBase: scaleset.JobMessageBase{RunnerRequestID: 3}, Result: "canceled"})
	if ids := w.c.CloseOffers("qa"); !slices.Equal(ids, []int64{2}) {
		t.Fatalf("held jobs %v, want [2]", ids)
	}
}
