package gh

import (
	"context"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func priorityClient(t *testing.T, h http.HandlerFunc) *Client {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	file := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(file, []byte("test"), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := New(Config{Owner: "example-owner", APIURL: srv.URL, HTTPClient: srv.Client(), Credentials: Credentials{AudienceJWTFile: file}})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// A labelled pull request from a fork is never priority, nor is a fork run
// on a branch named like a labelled one.
func TestPriorityRunsIgnoresForks(t *testing.T) {
	var branches []string
	c := priorityClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/repos/example-owner/demo/pulls":
			_, _ = io.WriteString(w, `[
				{"head":{"ref":"fix/urgent","repo":{"full_name":"example-owner/demo"}},"labels":[{"name":"ci:priority"}]},
				{"head":{"ref":"other","repo":{"full_name":"example-owner/demo"}},"labels":[{"name":"bug"}]},
				{"head":{"ref":"gone","repo":null},"labels":[{"name":"ci:priority"}]},
				{"head":{"ref":"from-fork","repo":{"full_name":"someone/demo"}},"labels":[{"name":"ci:priority"}]}]`)
		case "/repos/example-owner/demo/actions/runs":
			branches = append(branches, r.URL.Query().Get("branch"))
			_, _ = io.WriteString(w, `{"workflow_runs":[
				{"id":1,"head_repository":{"full_name":"example-owner/demo"}},
				{"id":2,"head_repository":{"full_name":"someone/demo"}}]}`)
		default:
			t.Errorf("unexpected call %s", r.URL)
		}
	})
	runs, err := c.PriorityRuns(context.Background(), "demo", "ci:priority")
	if err != nil {
		t.Fatal(err)
	}
	if got := slices.Collect(maps.Keys(runs)); !slices.Equal(got, []int64{1}) || !slices.Equal(branches, []string{"fix/urgent"}) {
		t.Fatalf("runs %v from branches %v", got, branches)
	}
}

func TestPriorityRunsReportsAnAPIFailure(t *testing.T) {
	c := priorityClient(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusForbidden) })
	if _, err := c.PriorityRuns(context.Background(), "demo", "ci:priority"); err == nil {
		t.Fatal("no error")
	}
}
