package maintner

import (
	"context"
	"fmt"
	"time"

	"github.com/bradfitz/gxbm/maintner/maintpb"
	"golang.org/x/oauth2"
)

// GitHubResyncParts selects which parts of an issue or pull request
// ResyncGitHubIssue refreshes.
type GitHubResyncParts struct {
	// REST refetches, via GitHub's REST API, the issue itself and all of its
	// comments, events, and reactions, plus the PR details, reviews, and
	// review (line) comments if it's a pull request.
	REST bool

	// GraphQL refetches, via GitHub's GraphQL API, the issue's project
	// items and project events, issue type, org-level issue fields, and
	// issue relations.
	GraphQL bool
}

// GitHubIssueSummary counts what the corpus knows about one issue or pull
// request. ResyncGitHubIssue reports it before and after a resync.
type GitHubIssueSummary struct {
	Exists         bool // the corpus has the issue and it isn't NotExist
	IsPullRequest  bool `json:",omitempty"`
	Closed         bool `json:",omitempty"`
	Comments       int
	Events         int
	Reviews        int `json:",omitempty"`
	ReviewComments int `json:",omitempty"` // PR review (line) comments
	Reactions      int // on the issue body
	ProjectItems   int

	RelationsSynced bool
	HasParent       bool `json:",omitempty"`
	SubIssues       int  `json:",omitempty"`
	BlockedBy       int  `json:",omitempty"`
	Blocking        int  `json:",omitempty"`

	LastModified time.Time
}

// GitHubResyncResult is the result of ResyncGitHubIssue.
type GitHubResyncResult struct {
	Before, After GitHubIssueSummary
}

// ResyncGitHubIssue forces a refresh of one issue or pull request in a
// tracked repo, fetching the selected parts from GitHub and adding mutations
// for anything the corpus is missing or has wrong. Unlike the sync loop, it
// doesn't skip work based on the issue's updated time or on how much the
// corpus already has, so it repairs data the incremental sync missed.
//
// Comments, events, and reviews that GitHub has deleted are not removed from
// the corpus.
//
// It can run concurrently with the sync loop. The tokenSource must be able to
// read the repo.
func (c *Corpus) ResyncGitHubIssue(ctx context.Context, tokenSource oauth2.TokenSource, owner, repo string, number int32, parts GitHubResyncParts) (*GitHubResyncResult, error) {
	if !parts.REST && !parts.GraphQL {
		return nil, fmt.Errorf("no parts selected")
	}
	c.mu.RLock()
	var gr *GitHubRepo
	if c.github != nil {
		gr = c.github.repos[GitHubRepoID{owner, repo}]
	}
	c.mu.RUnlock()
	if gr == nil {
		return nil, fmt.Errorf("repo %s/%s is not tracked", owner, repo)
	}

	res := &GitHubResyncResult{Before: c.githubIssueSummary(gr, number)}
	p := gr.newPoller(tokenSource, nil)
	p.staleReactionIssues = make(map[int32]bool)

	if parts.REST {
		if err := p.resyncIssueREST(ctx, number); err != nil {
			return nil, err
		}
	}
	if parts.GraphQL {
		c.mu.RLock()
		gi := gr.issues[number]
		exists := gi != nil && !gi.NotExist
		c.mu.RUnlock()
		if !exists {
			if !parts.REST {
				return nil, fmt.Errorf("issue %s/%s#%d is not in the corpus; resync its REST part first", owner, repo, number)
			}
		} else if err := p.syncProjectsForIssue(ctx, number); err != nil {
			return nil, err
		}
	}

	res.After = c.githubIssueSummary(gr, number)
	return res, nil
}

// resyncIssueREST refetches the issue and everything hanging off it via the
// REST API, without the incremental sync's shortcuts.
func (p *githubRepoPoller) resyncIssueREST(ctx context.Context, number int32) error {
	owner, repo := p.Owner(), p.Repo()
	is, _, err := p.githubDirect.Issues.Get(ctx, owner, repo, int(number))
	if isIssueGoneError(err) {
		p.logf("resync: issue %d is gone, marking as NotExist", number)
		p.c.addMutation(&maintpb.Mutation{
			GithubIssue: &maintpb.GithubIssueMutation{
				Owner: owner, Repo: repo, Number: number, NotExist: true,
			},
		})
		return nil
	}
	if err != nil {
		return fmt.Errorf("fetching issue %s/%s#%d: %w", owner, repo, number, err)
	}
	if is.GetNumber() != int(number) {
		// GitHub followed a transfer redirect to an issue in another repo.
		return fmt.Errorf("fetching issue %s/%s#%d: got issue number %d", owner, repo, number, is.GetNumber())
	}

	p.c.mu.RLock()
	mp, _ := p.gr.newMutationFromIssue(p.gr.issues[number], is)
	p.c.mu.RUnlock()
	if mp != nil {
		p.c.addMutation(mp)
	}

	p.c.mu.RLock()
	gi := p.gr.issues[number]
	isPR := gi != nil && gi.IsPullRequest()
	p.c.mu.RUnlock()
	if gi == nil {
		return fmt.Errorf("issue %s/%s#%d not in corpus after fetching it", owner, repo, number)
	}

	if err := p.syncCommentsOnIssue(ctx, number, true); err != nil {
		return fmt.Errorf("comments: %w", err)
	}
	if err := p.syncEventsOnIssue(ctx, number, true); err != nil {
		return fmt.Errorf("events: %w", err)
	}
	if err := p.syncReactionsOnIssue(ctx, number); err != nil {
		return fmt.Errorf("reactions: %w", err)
	}
	if isPR {
		if err := p.syncPullRequestDetails(ctx, number); err != nil {
			return fmt.Errorf("PR details: %w", err)
		}
		if err := p.syncReviewsOnPullRequest(ctx, number, true); err != nil {
			return fmt.Errorf("reviews: %w", err)
		}
		if err := p.syncReviewCommentsOnPullRequest(ctx, number); err != nil {
			return fmt.Errorf("review comments: %w", err)
		}
	}
	return nil
}

func (c *Corpus) githubIssueSummary(gr *GitHubRepo, number int32) GitHubIssueSummary {
	c.mu.RLock()
	defer c.mu.RUnlock()
	gi := gr.issues[number]
	if gi == nil || gi.NotExist {
		return GitHubIssueSummary{}
	}
	s := GitHubIssueSummary{
		Exists:          true,
		IsPullRequest:   gi.IsPullRequest(),
		Closed:          gi.Closed,
		Comments:        len(gi.comments),
		Events:          len(gi.events),
		Reviews:         len(gi.reviews),
		ReviewComments:  len(gi.reviewComments),
		Reactions:       len(gi.reactions),
		ProjectItems:    len(gi.projectItems),
		RelationsSynced: gi.RelationsSynced(),
		LastModified:    gi.LastModified(),
	}
	if r := gi.relations; r != nil {
		s.HasParent = r.parent != nil
		s.SubIssues = len(r.subIssues)
		s.BlockedBy = len(r.blockedBy)
		s.Blocking = len(r.blocking)
	}
	return s
}
