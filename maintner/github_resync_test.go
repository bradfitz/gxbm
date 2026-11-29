package maintner

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bradfitz/gxbm/maintner/maintpb"
	"golang.org/x/oauth2"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// fakeGitHub serves canned GitHub REST and GraphQL responses keyed by
// request path, and records the request URLs it saw.
type fakeGitHub struct {
	mu       sync.Mutex
	rest     map[string]string // URL path (and query, if any) -> JSON body
	graphql  string
	requests []string
}

func (f *fakeGitHub) RoundTrip(req *http.Request) (*http.Response, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.requests = append(f.requests, req.Method+" "+req.URL.RequestURI())
	body, ok := "", false
	if req.URL.Path == "/graphql" {
		body, ok = f.graphql, f.graphql != ""
	} else if body, ok = f.rest[req.URL.RequestURI()]; !ok {
		body, ok = f.rest[req.URL.Path]
	}
	status := http.StatusOK
	if !ok {
		status, body = http.StatusNotFound, `{"message":"Not Found"}`
	}
	return &http.Response{
		StatusCode: status,
		Header: http.Header{
			"Content-Type": {"application/json"},
			"Date":         {time.Date(2026, 11, 19, 23, 0, 0, 0, time.UTC).Format(http.TimeFormat)},
		},
		Body:    io.NopCloser(bytes.NewReader([]byte(body))),
		Request: req,
	}, nil
}

func (f *fakeGitHub) sawRequest(prefix string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, r := range f.requests {
		if strings.HasPrefix(r, prefix) {
			return true
		}
	}
	return false
}

const resyncIssueJSON = `{
  "id": 9001, "number": 5, "title": "a test issue", "state": "open",
  "body": "body text",
  "user": {"id": 1, "login": "alice"},
  "labels": [], "assignees": [],
  "created_at": "2026-01-01T00:00:00Z", "updated_at": "2026-01-02T00:00:00Z"
}`

func newResyncTestCorpus(t *testing.T, gh *fakeGitHub) *Corpus {
	t.Helper()
	c := new(Corpus)
	c.SetGitHubBaseTransport(gh)
	// Seed the issue with 100 events, as if an earlier sync stored a full
	// page. The incremental sync would then skip page 1 entirely.
	var evs []*maintpb.GithubIssueEvent
	for i := int64(1); i <= 100; i++ {
		evs = append(evs, &maintpb.GithubIssueEvent{
			Id: i, EventType: "subscribed",
			Created: timestamppb.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)),
		})
	}
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner: "tailscale", Repo: "tailscale", Number: 5, Id: 9001,
			User:    &maintpb.GithubUser{Id: 1, Login: "alice"},
			Title:   "a test issue",
			Created: timestamppb.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)),
			Updated: timestamppb.New(time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)),
			Event:   evs,
		},
	})
	return c
}

func TestResyncGitHubIssue(t *testing.T) {
	gh := &fakeGitHub{
		rest: map[string]string{
			"/repos/tailscale/tailscale/issues/5": resyncIssueJSON,
			"/repos/tailscale/tailscale/issues/5/comments": `[
			  {"id": 77, "body": "hello", "user": {"id": 2, "login": "bob"},
			   "created_at": "2026-01-03T00:00:00Z", "updated_at": "2026-01-03T00:00:00Z"}
			]`,
			// Page 1 holds an event the corpus doesn't have. The incremental
			// sync would never request page 1 because the corpus already has
			// 100 events.
			"/repos/tailscale/tailscale/issues/5/events?per_page=100&page=1": `[
			  {"id": 1, "event": "subscribed", "created_at": "2026-01-01T00:00:00Z", "actor": {"id": 1, "login": "alice"}},
			  {"id": 500, "event": "labeled", "created_at": "2026-01-04T00:00:00Z", "actor": {"id": 1, "login": "alice"}, "label": {"name": "bug"}}
			]`,
			"/repos/tailscale/tailscale/issues/5/reactions":           `[]`,
			"/repos/tailscale/tailscale/issues/comments/77/reactions": `[]`,
		},
		graphql: string(relationsResponse(`
        "parent": null,
        "subIssues": { "pageInfo": { "hasNextPage": false }, "nodes": [
          { "number": 6, "repository": { "nameWithOwner": "tailscale/tailscale" } }
        ] },
        "blockedBy": { "pageInfo": { "hasNextPage": false }, "nodes": [] },
        "blocking": { "pageInfo": { "hasNextPage": false }, "nodes": [] }`)),
	}
	c := newResyncTestCorpus(t, gh)
	ts := oauth2.StaticTokenSource(&oauth2.Token{AccessToken: "test"})

	res, err := c.ResyncGitHubIssue(context.Background(), ts, "tailscale", "tailscale", 5, GitHubResyncParts{REST: true, GraphQL: true})
	if err != nil {
		t.Fatalf("ResyncGitHubIssue: %v", err)
	}
	if !gh.sawRequest("GET /repos/tailscale/tailscale/issues/5/events?per_page=100&page=1") {
		t.Errorf("resync didn't fetch events page 1; requests: %q", gh.requests)
	}

	b, a := res.Before, res.After
	if !b.Exists || b.Events != 100 || b.Comments != 0 || b.RelationsSynced {
		t.Errorf("Before = %+v; want 100 events, no comments, relations unsynced", b)
	}
	if a.Events != 101 {
		t.Errorf("After.Events = %d, want 101 (the missing page-1 event added)", a.Events)
	}
	if a.Comments != 1 {
		t.Errorf("After.Comments = %d, want 1", a.Comments)
	}
	if !a.RelationsSynced || a.SubIssues != 1 {
		t.Errorf("After relations = synced %v, %d sub-issues; want synced, 1", a.RelationsSynced, a.SubIssues)
	}
	gi := c.GitHub().Repo("tailscale", "tailscale").Issue(5)
	if !gi.HasEvent("labeled") {
		t.Error("issue lacks the labeled event after resync")
	}
}

func TestResyncGitHubIssue_Parts(t *testing.T) {
	gh := &fakeGitHub{
		rest: map[string]string{"/repos/tailscale/tailscale/issues/5": resyncIssueJSON},
		graphql: string(relationsResponse(`
        "parent": null,
        "subIssues": { "pageInfo": { "hasNextPage": false }, "nodes": [] },
        "blockedBy": { "pageInfo": { "hasNextPage": false }, "nodes": [] },
        "blocking": { "pageInfo": { "hasNextPage": false }, "nodes": [] }`)),
	}
	c := newResyncTestCorpus(t, gh)
	ts := oauth2.StaticTokenSource(&oauth2.Token{AccessToken: "test"})

	res, err := c.ResyncGitHubIssue(context.Background(), ts, "tailscale", "tailscale", 5, GitHubResyncParts{GraphQL: true})
	if err != nil {
		t.Fatalf("ResyncGitHubIssue(GraphQL only): %v", err)
	}
	if gh.sawRequest("GET ") {
		t.Errorf("GraphQL-only resync made REST requests: %q", gh.requests)
	}
	if !res.After.RelationsSynced {
		t.Error("GraphQL-only resync didn't sync relations")
	}

	if _, err := c.ResyncGitHubIssue(context.Background(), ts, "tailscale", "tailscale", 5, GitHubResyncParts{}); err == nil {
		t.Error("resync with no parts succeeded; want error")
	}
	if _, err := c.ResyncGitHubIssue(context.Background(), ts, "tailscale", "nope", 5, GitHubResyncParts{REST: true}); err == nil {
		t.Error("resync of untracked repo succeeded; want error")
	}
	if _, err := c.ResyncGitHubIssue(context.Background(), ts, "tailscale", "tailscale", 99, GitHubResyncParts{GraphQL: true}); err == nil {
		t.Error("GraphQL-only resync of unknown issue succeeded; want error")
	}
}

func TestResyncGitHubIssue_Gone(t *testing.T) {
	gh := &fakeGitHub{rest: map[string]string{}} // every request is a 404
	c := newResyncTestCorpus(t, gh)
	ts := oauth2.StaticTokenSource(&oauth2.Token{AccessToken: "test"})

	res, err := c.ResyncGitHubIssue(context.Background(), ts, "tailscale", "tailscale", 5, GitHubResyncParts{REST: true, GraphQL: true})
	if err != nil {
		t.Fatalf("ResyncGitHubIssue: %v", err)
	}
	if !res.Before.Exists || res.After.Exists {
		t.Errorf("Exists before/after = %v/%v; want true/false (marked NotExist)", res.Before.Exists, res.After.Exists)
	}
}

// TestResyncGitHubIssue_PRReviewComments verifies that resyncing a pull
// request also refetches its review (line) comments.
func TestResyncGitHubIssue_PRReviewComments(t *testing.T) {
	gh := &fakeGitHub{
		rest: map[string]string{
			"/repos/tailscale/tailscale/issues/5": `{
			  "id": 9001, "number": 5, "title": "a test PR", "state": "open",
			  "body": "body text",
			  "user": {"id": 1, "login": "alice"},
			  "labels": [], "assignees": [],
			  "pull_request": {"url": "https://api.github.com/repos/tailscale/tailscale/pulls/5"},
			  "created_at": "2026-01-01T00:00:00Z", "updated_at": "2026-01-02T00:00:00Z"
			}`,
			"/repos/tailscale/tailscale/issues/5/comments":  `[]`,
			"/repos/tailscale/tailscale/issues/5/events":    `[]`,
			"/repos/tailscale/tailscale/issues/5/reactions": `[]`,
			"/repos/tailscale/tailscale/pulls/5": `{
			  "number": 5, "state": "open",
			  "head": {"ref": "feature", "sha": "2222222222222222222222222222222222222222"},
			  "base": {"ref": "main", "sha": "1111111111111111111111111111111111111111"}
			}`,
			"/repos/tailscale/tailscale/pulls/5/reviews": `[]`,
			"/repos/tailscale/tailscale/pulls/5/comments": `[
			  {"id": 300, "body": "nit", "user": {"id": 2, "login": "bob"},
			   "created_at": "2026-01-03T00:00:00Z", "updated_at": "2026-01-03T00:00:00Z",
			   "path": "foo.go", "line": 7, "side": "RIGHT", "subject_type": "line"}
			]`,
		},
	}
	c := newResyncTestCorpus(t, gh)
	ts := oauth2.StaticTokenSource(&oauth2.Token{AccessToken: "test"})

	res, err := c.ResyncGitHubIssue(context.Background(), ts, "tailscale", "tailscale", 5, GitHubResyncParts{REST: true})
	if err != nil {
		t.Fatalf("ResyncGitHubIssue: %v; requests: %q", err, gh.requests)
	}
	if !res.After.Exists || !res.After.IsPullRequest {
		t.Fatalf("After = %+v; want an existing PR; requests: %q", res.After, gh.requests)
	}
	if res.Before.ReviewComments != 0 || res.After.ReviewComments != 1 {
		t.Errorf("ReviewComments before/after = %d/%d; want 0/1; requests: %q",
			res.Before.ReviewComments, res.After.ReviewComments, gh.requests)
	}
}
