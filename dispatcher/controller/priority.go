package controller

import (
	"context"
	"maps"
	"slices"
	"strconv"
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/actions/scaleset"

	"github.com/actions/scaleset/dispatcher/budget"
	"github.com/actions/scaleset/dispatcher/sessions"
)

// Pull request priority. GitHub alone decides which acquired job goes to
// which runner of a scale set, so the only lever is the acquisition: the
// offered jobs are held here and acquired one place at a time, the jobs of a
// labelled pull request first. Nothing in this file touches a running job.

const (
	// priorityRefresh spaces the label lookups of one repository.
	priorityRefresh = time.Minute
	// maxOvertakes bounds the starvation: after that many priority jobs went
	// past a waiting normal job, the oldest normal job goes first.
	maxOvertakes = 3
	// acquireRetry is the pause of an offer whose acquisition failed.
	acquireRetry = 5 * time.Second
	// correctionMaxAge bounds how long an acquired job or an exited runner is
	// counted before the statistics show it.
	correctionMaxAge = 30 * time.Second
)

// PriorityAPI finds the workflow runs of the labelled pull requests.
type PriorityAPI interface {
	PriorityRuns(ctx context.Context, repo, label string) (map[int64]bool, error)
}

// offer is a job GitHub offers to a queue, not acquired yet.
type offer struct {
	id, run   int64
	name      string
	seq       int // arrival order
	queue     string
	urgent    bool
	notBefore time.Time
}

// offerSession is the open message session of a queue; its address tells a
// session from the next one.
type offerSession struct{ acquire sessions.Acquire }

// reservation is what an offer being acquired will use.
type reservation struct {
	queue string
	node  string // place charged on a node (enforced budget)
	warm  string // or a ready warm pod of this profile
}

// priorityState is guarded by Controller.mu.
type priorityState struct {
	offers    []*offer // in arrival order
	seq       int
	sessions  map[string]*offerSession
	acquiring map[*offer]reservation
	// overtakes counts, per scope, the priority jobs that went past a
	// waiting normal job since a normal job last had its turn.
	overtakes map[string]int
	checked   map[string]time.Time // repository → last label lookup
	runs      map[string]map[int64]bool
	planner   budget.Planner
}

// OnOffers implements sessions.Gate.
func (c *Controller) OnOffers(queue string, jobs []*scaleset.JobAvailable, acquire sessions.Acquire) {
	c.mu.Lock()
	qs, ok := c.queues[queue]
	if ok {
		if c.prio.sessions[queue] == nil {
			c.prio.sessions[queue] = &offerSession{acquire: acquire}
		}
		for _, j := range jobs {
			if c.offered(queue, j.RunnerRequestID) {
				continue // redelivered message
			}
			c.prio.seq++
			c.prio.offers = append(c.prio.offers, &offer{
				id: j.RunnerRequestID, run: j.WorkflowRunID, name: j.JobDisplayName, seq: c.prio.seq,
				queue: queue, urgent: c.prio.runs[qs.q.Repo][j.WorkflowRunID],
			})
		}
	}
	c.mu.Unlock()
	c.kick()
}

// offered reports a job already held or being acquired. Called with c.mu held.
func (c *Controller) offered(queue string, id int64) bool {
	same := func(o *offer) bool { return o.queue == queue && o.id == id }
	if slices.ContainsFunc(c.prio.offers, same) {
		return true
	}
	for o := range c.prio.acquiring {
		if same(o) {
			return true
		}
	}
	return false
}

// CloseOffers implements sessions.Gate: the session acquires what is still
// held before it closes, so no job waits on a dispatcher that is gone.
func (c *Controller) CloseOffers(queue string) []int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.prio.sessions, queue)
	var ids []int64
	c.prio.offers = slices.DeleteFunc(c.prio.offers, func(o *offer) bool {
		if o.queue == queue {
			ids = append(ids, o.id)
		}
		return o.queue == queue
	})
	return ids
}

// dropOffer forgets a job that ended (cancelled) while held and reports
// whether it was. Called with c.mu held.
func (c *Controller) dropOffer(queue string, id int64) bool {
	n := len(c.prio.offers)
	c.prio.offers = slices.DeleteFunc(c.prio.offers, func(o *offer) bool { return o.queue == queue && o.id == id })
	return len(c.prio.offers) < n
}

// jobs is the number of jobs that need a runner. Called with c.mu held.
func (qs *queueState) jobs() int {
	return max(qs.assigned-qs.completed-len(qs.exited), 0) + len(qs.admitted)
}

// settle takes new statistics in. Called with c.mu held.
func (qs *queueState) settle(assigned int) {
	seen := assigned - qs.assigned + qs.completed
	qs.assigned, qs.completed = assigned, 0
	qs.admitted = qs.admitted[min(max(seen, 0), len(qs.admitted)):]
	qs.updateDesired()
}

// expireCorrections forgets the corrections the statistics never confirmed.
// Called with c.mu held.
func (qs *queueState) expireCorrections(now time.Time) {
	n := len(qs.admitted) + len(qs.exited)
	old := func(at time.Time) bool { return now.Sub(at) > correctionMaxAge }
	qs.admitted = slices.DeleteFunc(qs.admitted, old)
	maps.DeleteFunc(qs.exited, func(_ string, at time.Time) bool { return old(at) })
	if len(qs.admitted)+len(qs.exited) != n {
		qs.updateDesired()
	}
}

// runnerExited notes a runner gone before the message ending its job: the
// place it leaves must not go to a replacement in the same queue, ahead of a
// priority job elsewhere.
func (c *Controller) runnerExited(p *corev1.Pod) {
	if c.cfg.Priority == nil || !c.claimed(p) {
		return
	}
	id, err := strconv.Atoi(p.Labels[c.cfg.Labels.ScaleSetID()])
	if err != nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	qs, ok := c.byID[scaleSetKey{repo: p.Labels[c.cfg.Labels.Repo()], id: id}]
	if !ok || c.done[p.Name] {
		return
	}
	if _, again := c.finishing[p.Name]; again {
		return // noted when it terminated
	}
	qs.exited[p.Name] = c.cfg.Now()
	qs.updateDesired()
}

// admit acquires held jobs for the places left once the acquired jobs have
// theirs, and charges those places to usage. actives counts the runners of
// every queue, acquiring lists the acquisitions already under way.
func (c *Controller) admit(ctx context.Context, managed []*corev1.Pod, usage budget.Usage, actives map[string]int, acquiring []reservation, now time.Time) {
	if c.cfg.Priority == nil {
		return
	}
	capacity := c.cfg.Catalog.Capacity
	c.mu.Lock()
	defer c.mu.Unlock()

	room, idle, warm := map[string]int{}, map[string]int{}, map[string]int{}
	for name, qs := range c.queues {
		if qs.scaleSetID == 0 || now.Before(qs.retryAt) {
			continue
		}
		taken := qs.jobs()
		room[name] = qs.q.MaxRunners - taken
		idle[name] = actives[name] - taken
		if _, ok := warm[qs.q.Profile]; !ok {
			warm[qs.q.Profile] = c.warm.Count(managed, qs.q.Profile, now).Ready
		}
	}
	for _, r := range acquiring {
		room[r.queue]--
		switch {
		case r.warm != "":
			warm[r.warm]--
		case r.node != "":
			usage[r.node]++
		default:
			idle[r.queue]--
		}
	}

	batches := map[string][]*offer{}
	take := func(o *offer, r reservation) {
		r.queue = o.queue
		room[o.queue]--
		c.prio.acquiring[o] = r
		c.prio.offers = slices.DeleteFunc(c.prio.offers, func(x *offer) bool { return x == o })
		batches[o.queue] = append(batches[o.queue], o)
	}
	can := func(o *offer) bool { return room[o.queue] > 0 && !now.Before(o.notBefore) }
	// takeSpare uses a runner or a warm pod that already holds its place.
	takeSpare := func(o *offer) bool {
		qs := c.queues[o.queue]
		switch {
		case !can(o):
			return false
		case idle[o.queue] > 0:
			idle[o.queue]--
			take(o, reservation{})
		case qs.warmOK && warm[qs.q.Profile] > 0:
			warm[qs.q.Profile]--
			take(o, reservation{warm: qs.q.Profile})
		default:
			return false
		}
		return true
	}
	// takePlace asks the budget for new places for n jobs of each queue.
	takePlace := func(p *budget.Planner, next map[string][]*offer) bool {
		var demands []budget.Demand
		for _, name := range c.queueNames {
			if n := min(len(next[name]), room[name]); n > 0 {
				q := c.queues[name].q
				demands = append(demands, budget.Demand{
					Queue: name, Repo: q.Repo, Profile: q.Profile, Priority: q.Priority,
					Nodes: preferred(q.Spec), Missing: n,
				})
			}
		}
		grants := p.Plan(demands, usage, capacity).Grants
		for _, g := range grants {
			if g.Node != "" {
				usage[g.Node]++
			}
			take(next[g.Queue][0], reservation{node: g.Node})
			next[g.Queue] = next[g.Queue][1:]
		}
		return len(grants) > 0
	}
	takeOne := func(o *offer) bool {
		return can(o) && (takeSpare(o) || takePlace(&budget.Planner{}, map[string][]*offer{o.queue: {o}}))
	}
	// Jobs compete for the places of the nodes when the budget is enforced;
	// otherwise only for the runners of their own queue.
	scope := func(o *offer) string {
		if capacity.Enforce {
			return ""
		}
		return o.queue
	}
	oldestNormal := func(s string) *offer {
		for _, o := range c.prio.offers {
			if !o.urgent && scope(o) == s {
				return o
			}
		}
		return nil
	}

	for progress := true; progress; {
		progress = false
		for _, o := range slices.Clone(c.prio.offers) {
			if !o.urgent {
				continue
			}
			s := scope(o)
			normal := oldestNormal(s)
			if normal != nil && c.prio.overtakes[s] >= maxOvertakes && takeOne(normal) {
				c.prio.overtakes[s] = 0
				progress = true
				break
			}
			if !takeOne(o) {
				continue
			}
			progress = true
			if normal != nil && normal.seq < o.seq {
				c.prio.overtakes[s]++
				repo := c.queues[o.queue].q.Repo
				c.cfg.Metrics.PriorityJobs.WithLabelValues(repo).Inc()
				c.log.Info("priority job goes first", "queue", o.queue, "repo", repo, "run", o.run, "job", o.name, "ahead_of_queue", normal.queue, "ahead_of_run", normal.run)
			}
			break
		}
	}

	normals := map[string][]*offer{}
	for _, o := range slices.Clone(c.prio.offers) {
		if !o.urgent && can(o) && !takeSpare(o) {
			normals[o.queue] = append(normals[o.queue], o)
		}
	}
	takePlace(&c.prio.planner, normals)

	held := map[bool]int{}
	for _, o := range c.prio.offers {
		held[o.urgent]++
	}
	c.cfg.Metrics.HeldJobs.WithLabelValues("priority").Set(float64(held[true]))
	c.cfg.Metrics.HeldJobs.WithLabelValues("normal").Set(float64(held[false]))

	for queue, batch := range batches {
		go c.acquireOffers(ctx, queue, c.prio.sessions[queue], batch)
	}
	c.refreshPriority(ctx, now)
}

// acquireOffers acquires a batch of jobs of one queue. The runners start at
// the next reconciliation, for the jobs GitHub confirmed.
func (c *Controller) acquireOffers(ctx context.Context, queue string, s *offerSession, batch []*offer) {
	ids := make([]int64, 0, len(batch))
	for _, o := range batch {
		ids = append(ids, o.id)
	}
	ctx, cancel := context.WithTimeout(ctx, apiCallTimeout)
	defer cancel()
	acquired, err := s.acquire(ctx, ids)

	c.mu.Lock()
	now := c.cfg.Now()
	qs := c.queues[queue]
	for _, o := range batch {
		delete(c.prio.acquiring, o)
		switch {
		case err == nil && slices.Contains(acquired, o.id):
			qs.admitted = append(qs.admitted, now)
		case err != nil && c.prio.sessions[queue] == s:
			o.notBefore = now.Add(acquireRetry)
			c.prio.offers = append(c.prio.offers, o)
		}
	}
	slices.SortFunc(c.prio.offers, func(a, b *offer) int { return a.seq - b.seq })
	qs.updateDesired()
	c.mu.Unlock()
	if err != nil {
		c.log.Warn("jobs not acquired", "queue", queue, "jobs", len(ids), "error", err)
		time.AfterFunc(acquireRetry, c.kick)
		return
	}
	if len(acquired) < len(ids) {
		c.log.Info("offered jobs gone", "queue", queue, "asked", len(ids), "acquired", len(acquired))
	}
	c.kick()
}

// refreshPriority looks the label up for the repositories with held jobs, in
// the background: a repository whose jobs all have a place costs no call.
// Called with c.mu held.
func (c *Controller) refreshPriority(ctx context.Context, now time.Time) {
	for _, o := range c.prio.offers {
		repo := c.queues[o.queue].q.Repo
		if at, ok := c.prio.checked[repo]; ok && now.Sub(at) < priorityRefresh {
			continue
		}
		c.prio.checked[repo] = now
		go c.lookupPriority(ctx, repo)
	}
}

// lookupPriority marks the held jobs of the labelled pull requests. On any
// error every job of the repository is a normal one.
func (c *Controller) lookupPriority(ctx context.Context, repo string) {
	ctx, cancel := context.WithTimeout(ctx, apiCallTimeout)
	defer cancel()
	runs, err := c.cfg.Priority.PriorityRuns(ctx, repo, c.cfg.Catalog.Priority.Label)
	if err != nil {
		runs = nil
		c.log.Warn("priority label not read, jobs keep their order", "repo", repo, "error", err)
	}
	changed := false
	c.mu.Lock()
	c.prio.runs[repo] = runs
	for _, o := range c.prio.offers {
		if c.queues[o.queue].q.Repo == repo && o.urgent != runs[o.run] {
			o.urgent = runs[o.run]
			changed = true
		}
	}
	c.mu.Unlock()
	if changed {
		c.kick()
	}
}

var _ sessions.Gate = (*Controller)(nil)
