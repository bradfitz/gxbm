package maintner

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/bradfitz/gxbm/maintner/maintpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func tsRef(n int32) GitHubRelatedIssue {
	return GitHubRelatedIssue{Repo: GitHubRepoID{"tailscale", "tailscale"}, Number: n}
}

func TestProcessMutation_IssueRelations(t *testing.T) {
	c := new(Corpus)
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner: "tailscale", Repo: "tailscale", Number: 10,
			User: &maintpb.GithubUser{Id: 1},
		},
	})
	gi := c.github.repos[GitHubRepoID{"tailscale", "tailscale"}].issues[10]
	if gi.RelationsSynced() {
		t.Fatal("RelationsSynced = true before any relations mutation")
	}
	if _, ok := gi.ParentIssue(); ok {
		t.Error("ParentIssue ok before sync")
	}

	ref := func(owner, repo string, n int32) *maintpb.GithubIssueRef {
		return &maintpb.GithubIssueRef{Owner: owner, Repo: repo, Number: n}
	}
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner: "tailscale", Repo: "tailscale", Number: 10,
			Relations: &maintpb.GithubIssueRelations{
				Parent:    ref("tailscale", "tailscale", 1),
				SubIssue:  []*maintpb.GithubIssueRef{ref("tailscale", "tailscale", 30), ref("tailscale", "tailscale", 20)},
				BlockedBy: []*maintpb.GithubIssueRef{ref("tailscale", "tb", 5)},
				Blocking:  []*maintpb.GithubIssueRef{ref("tailscale", "tailscale", 40)},
			},
		},
	})
	if !gi.RelationsSynced() {
		t.Fatal("RelationsSynced = false after relations mutation")
	}
	if p, ok := gi.ParentIssue(); !ok || p != tsRef(1) {
		t.Errorf("ParentIssue = %v, %v; want %v, true", p, ok, tsRef(1))
	}
	// Sub-issue order is GitHub's ranked order, not sorted.
	if got, want := slices.Collect(gi.SubIssues()), []GitHubRelatedIssue{tsRef(30), tsRef(20)}; !slices.Equal(got, want) {
		t.Errorf("SubIssues = %v, want %v", got, want)
	}
	wantBlockedBy := GitHubRelatedIssue{Repo: GitHubRepoID{"tailscale", "tb"}, Number: 5}
	if got := slices.Collect(gi.BlockedBy()); !slices.Equal(got, []GitHubRelatedIssue{wantBlockedBy}) {
		t.Errorf("BlockedBy = %v, want [%v]", got, wantBlockedBy)
	}
	if got := slices.Collect(gi.Blocking()); !slices.Equal(got, []GitHubRelatedIssue{tsRef(40)}) {
		t.Errorf("Blocking = %v, want [%v]", got, tsRef(40))
	}
	if got, want := wantBlockedBy.String(), "tailscale/tb#5"; got != want {
		t.Errorf("String = %q, want %q", got, want)
	}

	// A mutation that doesn't touch relations must not clear them.
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{Owner: "tailscale", Repo: "tailscale", Number: 10},
	})
	if got := slices.Collect(gi.Blocking()); len(got) != 1 {
		t.Errorf("Blocking = %v after no-op mutation, want unchanged", got)
	}

	// An empty snapshot clears everything but leaves the issue synced.
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner: "tailscale", Repo: "tailscale", Number: 10,
			Relations: &maintpb.GithubIssueRelations{},
		},
	})
	if !gi.RelationsSynced() {
		t.Error("RelationsSynced = false after empty snapshot")
	}
	if _, ok := gi.ParentIssue(); ok {
		t.Error("ParentIssue ok after empty snapshot")
	}
	for name, seq := range map[string]func() []GitHubRelatedIssue{
		"SubIssues": func() []GitHubRelatedIssue { return slices.Collect(gi.SubIssues()) },
		"BlockedBy": func() []GitHubRelatedIssue { return slices.Collect(gi.BlockedBy()) },
		"Blocking":  func() []GitHubRelatedIssue { return slices.Collect(gi.Blocking()) },
	} {
		if got := seq(); len(got) != 0 {
			t.Errorf("%s = %v after empty snapshot, want none", name, got)
		}
	}
}

func TestRelatedIssue(t *testing.T) {
	c := new(Corpus)
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner: "tailscale", Repo: "tailscale", Number: 10,
			User: &maintpb.GithubUser{Id: 1},
		},
	})
	g := c.GitHub()
	if gi := g.RelatedIssue(tsRef(10)); gi == nil || gi.Number != 10 {
		t.Errorf("RelatedIssue(tailscale#10) = %v, want issue 10", gi)
	}
	if gi := g.RelatedIssue(tsRef(11)); gi != nil {
		t.Errorf("RelatedIssue(tailscale#11) = %v, want nil", gi)
	}
	untracked := GitHubRelatedIssue{Repo: GitHubRepoID{"tailscale", "tb"}, Number: 10}
	if gi := g.RelatedIssue(untracked); gi != nil {
		t.Errorf("RelatedIssue(untracked repo) = %v, want nil", gi)
	}
	var nilGitHub *GitHub
	if gi := nilGitHub.RelatedIssue(tsRef(10)); gi != nil {
		t.Errorf("nil GitHub RelatedIssue = %v, want nil", gi)
	}
}

// datedGraphQLRoundTripper is like graphqlRoundTripper but also sets a Date
// response header, which the sync uses as the observation time for
// snapshot-style metadata changes.
type datedGraphQLRoundTripper struct {
	body []byte
	date time.Time
}

func (rt *datedGraphQLRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	return &http.Response{
		StatusCode: 200,
		Header: http.Header{
			"Content-Type": []string{"application/json"},
			"Date":         []string{rt.date.UTC().Format(http.TimeFormat)},
		},
		Body: io.NopCloser(bytes.NewReader(rt.body)),
	}, nil
}

// relationsResponse returns a canned GraphQL response for an issue with the
// given relations JSON fragment spliced in.
func relationsResponse(relationsJSON string) []byte {
	return []byte(`{
  "data": {
    "repository": {
      "issueOrPullRequest": {
        "issueType": null,
        "issueFieldValues": { "pageInfo": { "hasNextPage": false }, "nodes": [] },
        "issueFieldChanges": { "pageInfo": { "hasNextPage": false }, "nodes": [] },
        ` + relationsJSON + `,
        "projectItems": { "nodes": [] },
        "timelineItems": { "nodes": [] }
      }
    }
  }
}`)
}

func newRelationsTestCorpus(t *testing.T) (*Corpus, *GitHubIssue) {
	t.Helper()
	c := new(Corpus)
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner: "tailscale", Repo: "tailscale", Number: 100,
			User:    &maintpb.GithubUser{Id: 1},
			Updated: mustTimestamp(t, "2026-07-02T22:38:26Z"),
		},
	})
	return c, c.github.repos[GitHubRepoID{"tailscale", "tailscale"}].issues[100]
}

func mustTimestamp(t *testing.T, s string) *timestamppb.Timestamp {
	t.Helper()
	tm, err := time.Parse(time.RFC3339, s)
	if err != nil {
		t.Fatal(err)
	}
	return timestamppb.New(tm)
}

func TestSyncProjectsForIssue_MockRelations(t *testing.T) {
	// Shape matches a real GitHub GraphQL response, plus a cross-repo blocker.
	resp := relationsResponse(`
        "parent": { "number": 7, "repository": { "nameWithOwner": "tailscale/tailscale" } },
        "subIssues": {
          "pageInfo": { "hasNextPage": false },
          "nodes": [
            { "number": 201, "repository": { "nameWithOwner": "tailscale/tailscale" } },
            { "number": 202, "repository": { "nameWithOwner": "tailscale/tailscale" } }
          ]
        },
        "blockedBy": {
          "pageInfo": { "hasNextPage": false },
          "nodes": [
            { "number": 203, "repository": { "nameWithOwner": "tailscale/tailscale" } },
            { "number": 12, "repository": { "nameWithOwner": "tailscale/tb" } }
          ]
        },
        "blocking": {
          "pageInfo": { "hasNextPage": false },
          "nodes": [
            { "number": 204, "repository": { "nameWithOwner": "tailscale/tailscale" } }
          ]
        }`)
	observed := time.Date(2026, 11, 19, 22, 40, 0, 0, time.UTC)
	hc := &http.Client{Transport: &datedGraphQLRoundTripper{body: resp, date: observed}}
	c, gi := newRelationsTestCorpus(t)

	if err := c.SyncProjectsForIssue(context.Background(), hc, "tailscale", "tailscale", 100); err != nil {
		t.Fatalf("SyncProjectsForIssue: %v", err)
	}
	if !gi.RelationsSynced() {
		t.Fatal("RelationsSynced = false after sync")
	}
	if p, ok := gi.ParentIssue(); !ok || p != tsRef(7) {
		t.Errorf("ParentIssue = %v, %v; want %v, true", p, ok, tsRef(7))
	}
	if got, want := slices.Collect(gi.SubIssues()), []GitHubRelatedIssue{tsRef(201), tsRef(202)}; !slices.Equal(got, want) {
		t.Errorf("SubIssues = %v, want %v", got, want)
	}
	wantBlockedBy := []GitHubRelatedIssue{tsRef(203), {Repo: GitHubRepoID{"tailscale", "tb"}, Number: 12}}
	if got := slices.Collect(gi.BlockedBy()); !slices.Equal(got, wantBlockedBy) {
		t.Errorf("BlockedBy = %v, want %v", got, wantBlockedBy)
	}
	if got := slices.Collect(gi.Blocking()); !slices.Equal(got, []GitHubRelatedIssue{tsRef(204)}) {
		t.Errorf("Blocking = %v, want [%v]", got, tsRef(204))
	}

	// Relation changes don't bump updated_at, so they must advance
	// LastModified via the observation time.
	if got := gi.LastModified(); !got.Equal(observed) {
		t.Errorf("LastModified = %v, want %v (relations change observation time)", got, observed)
	}

	// Re-syncing the identical response must not emit another mutation, which
	// replay would apply as a fresh, equal-but-distinct snapshot.
	before := gi.relations
	hc.Transport.(*datedGraphQLRoundTripper).date = observed.Add(time.Hour)
	if err := c.SyncProjectsForIssue(context.Background(), hc, "tailscale", "tailscale", 100); err != nil {
		t.Fatalf("second SyncProjectsForIssue: %v", err)
	}
	if gi.relations != before {
		t.Error("identical re-sync replaced the stored relations (a redundant mutation was emitted)")
	}
	if got := gi.LastModified(); !got.Equal(observed) {
		t.Errorf("LastModified = %v after no-op re-sync, want unchanged %v", got, observed)
	}

	// Removing every relation is a real change: an empty snapshot.
	hc.Transport.(*datedGraphQLRoundTripper).body = relationsResponse(`
        "parent": null,
        "subIssues": { "pageInfo": { "hasNextPage": false }, "nodes": [] },
        "blockedBy": { "pageInfo": { "hasNextPage": false }, "nodes": [] },
        "blocking": { "pageInfo": { "hasNextPage": false }, "nodes": [] }`)
	if err := c.SyncProjectsForIssue(context.Background(), hc, "tailscale", "tailscale", 100); err != nil {
		t.Fatalf("third SyncProjectsForIssue: %v", err)
	}
	if _, ok := gi.ParentIssue(); ok {
		t.Error("ParentIssue still set after relations were removed")
	}
	if got := slices.Collect(gi.SubIssues()); len(got) != 0 {
		t.Errorf("SubIssues = %v after removal, want none", got)
	}
	if !gi.RelationsSynced() {
		t.Error("RelationsSynced = false after removal")
	}
}

func TestSyncProjectsForIssue_RelationsSkipped(t *testing.T) {
	seeded := &maintpb.GithubIssueRelations{
		BlockedBy: []*maintpb.GithubIssueRef{{Owner: "tailscale", Repo: "tailscale", Number: 1}},
	}
	tests := []struct {
		name      string
		relations string // JSON fragment, or "" for a response without relation fields
	}{
		{
			// A pull request, or any response that didn't select relations.
			name: "absent",
		},
		{
			name: "truncated",
			relations: `
        "parent": null,
        "subIssues": { "pageInfo": { "hasNextPage": false }, "nodes": [] },
        "blockedBy": {
          "pageInfo": { "hasNextPage": true },
          "nodes": [ { "number": 2, "repository": { "nameWithOwner": "tailscale/tailscale" } } ]
        },
        "blocking": { "pageInfo": { "hasNextPage": false }, "nodes": [] }`,
		},
		{
			name: "malformed-repo",
			relations: `
        "parent": null,
        "subIssues": { "pageInfo": { "hasNextPage": false }, "nodes": [] },
        "blockedBy": {
          "pageInfo": { "hasNextPage": false },
          "nodes": [ { "number": 2, "repository": { "nameWithOwner": "" } } ]
        },
        "blocking": { "pageInfo": { "hasNextPage": false }, "nodes": [] }`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var body []byte
			if tt.relations == "" {
				body = []byte(`{"data":{"repository":{"issueOrPullRequest":{"projectItems":{"nodes":[]},"timelineItems":{"nodes":[]}}}}}`)
			} else {
				body = relationsResponse(tt.relations)
			}
			hc := &http.Client{Transport: &graphqlRoundTripper{body: body}}

			// Without prior relations, the issue stays unsynced.
			c, gi := newRelationsTestCorpus(t)
			if err := c.SyncProjectsForIssue(context.Background(), hc, "tailscale", "tailscale", 100); err != nil {
				t.Fatalf("SyncProjectsForIssue: %v", err)
			}
			if gi.RelationsSynced() {
				t.Error("RelationsSynced = true; want the skipped response not to count as a sync")
			}

			// With prior relations, they're kept as-is.
			c.processMutationLocked(&maintpb.Mutation{
				GithubIssue: &maintpb.GithubIssueMutation{
					Owner: "tailscale", Repo: "tailscale", Number: 100, Relations: seeded,
				},
			})
			if err := c.SyncProjectsForIssue(context.Background(), hc, "tailscale", "tailscale", 100); err != nil {
				t.Fatalf("SyncProjectsForIssue: %v", err)
			}
			if got := slices.Collect(gi.BlockedBy()); !slices.Equal(got, []GitHubRelatedIssue{tsRef(1)}) {
				t.Errorf("BlockedBy = %v, want existing [%v] kept", got, tsRef(1))
			}
		})
	}
}

func TestIssueRelationsEqual(t *testing.T) {
	a := &issueRelations{subIssues: []GitHubRelatedIssue{tsRef(1), tsRef(2)}}
	if a.equal(nil) || (*issueRelations)(nil).equal(a) || (*issueRelations)(nil).equal(nil) {
		t.Error("nil (never synced) relations must not equal anything")
	}
	if !a.equal(&issueRelations{subIssues: []GitHubRelatedIssue{tsRef(1), tsRef(2)}}) {
		t.Error("identical relations not equal")
	}
	if a.equal(&issueRelations{subIssues: []GitHubRelatedIssue{tsRef(2), tsRef(1)}}) {
		t.Error("reordered sub-issues compare equal; order is meaningful")
	}
	p := tsRef(9)
	if a.equal(&issueRelations{parent: &p, subIssues: a.subIssues}) {
		t.Error("parent difference not detected")
	}
	if !(&issueRelations{}).equal(&issueRelations{}) {
		t.Error("empty relations not equal")
	}
}
