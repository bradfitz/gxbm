// Copyright 2017 The Go Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package maintner

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"log"
	"maps"
	"net/http"
	"net/url"
	"reflect"
	"regexp"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/bradfitz/gxbm/maintner/maintpb"
	"github.com/google/go-github/v74/github"
	"github.com/gregjones/httpcache"
	"golang.org/x/oauth2"
	"golang.org/x/sync/errgroup"
	"golang.org/x/time/rate"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// xFromCache is the synthetic response header added by the httpcache
// package for responses fulfilled from cache due to a 304 from the server.
const xFromCache = "X-From-Cache"

// GitHubRepoID is a GitHub org & repo, lowercase.
type GitHubRepoID struct {
	Owner, Repo string
}

func (id GitHubRepoID) String() string { return id.Owner + "/" + id.Repo }

func (id GitHubRepoID) valid() bool {
	if id.Owner == "" || id.Repo == "" {
		// TODO: more validation. whatever GitHub requires.
		return false
	}
	return true
}

// GitHub holds data about a GitHub repo.
type GitHub struct {
	c              *Corpus
	users          map[int64]*GitHubUser
	teams          map[int64]*GitHubTeam
	repos          map[GitHubRepoID]*GitHubRepo
	projects       map[string]*GitHubProject // project node ID ("PVT_xxx") -> project
	projectsSorted []*GitHubProject          // kept sorted by owner, then number
}

// ForeachRepo calls fn serially for each GitHubRepo, stopping if fn
// returns an error. The function is called with lexically increasing
// repo IDs.
func (g *GitHub) ForeachRepo(fn func(*GitHubRepo) error) error {
	var ids []GitHubRepoID
	for id := range g.repos {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool {
		if ids[i].Owner < ids[j].Owner {
			return true
		}
		return ids[i].Owner == ids[j].Owner && ids[i].Repo < ids[j].Repo
	})
	for _, id := range ids {
		if err := fn(g.repos[id]); err != nil {
			return err
		}
	}
	return nil
}

// Repo returns the repo if it's known. Otherwise it returns nil.
func (g *GitHub) Repo(owner, repo string) *GitHubRepo {
	return g.repos[GitHubRepoID{owner, repo}]
}

// Project returns the project with the given node ID, or nil if unknown.
func (g *GitHub) Project(nodeID string) *GitHubProject {
	return g.projects[nodeID]
}

// ForeachProject calls fn for each known project, sorted by owner
// then project number.
func (g *GitHub) ForeachProject(fn func(*GitHubProject) error) error {
	for _, p := range g.projectsSorted {
		if err := fn(p); err != nil {
			return err
		}
	}
	return nil
}

func (g *GitHub) getOrCreateRepo(owner, repo string) *GitHubRepo {
	if g == nil {
		panic("cannot call methods on nil GitHub")
	}
	id := GitHubRepoID{owner, repo}
	if !id.valid() {
		return nil
	}
	r, ok := g.repos[id]
	if ok {
		return r
	}
	r = &GitHubRepo{
		github: g,
		id:     id,
		issues: map[int32]*GitHubIssue{},
	}
	g.repos[id] = r
	return r
}

type GitHubRepo struct {
	github          *GitHub
	id              GitHubRepoID
	issues          map[int32]*GitHubIssue // num -> issue
	milestones      map[int64]*GitHubMilestone
	labels          map[int64]*GitHubLabel
	workflowRuns    map[int64]*GitHubWorkflowRun // run ID -> run
	numComments     int                          // running total across all issues
	numWorkflowJobs int                          // running total across all runs
	projects        map[string]bool              // project node IDs seen via project items
	openIssues      int
	closedIssues    int
	openPRs         int
	closedPRs       int
}

func (gr *GitHubRepo) ID() GitHubRepoID { return gr.id }

// Issue returns the provided issue number, or nil if it's not known.
func (gr *GitHubRepo) Issue(n int32) *GitHubIssue { return gr.issues[n] }

// NumIssues returns the number of issues (including PRs) known in this repo.
func (gr *GitHubRepo) NumIssues() int { return len(gr.issues) }

// NumComments returns the total number of comments across all issues in this repo.
func (gr *GitHubRepo) NumComments() int { return gr.numComments }

// NumLabels returns the number of labels defined in this repo.
func (gr *GitHubRepo) NumLabels() int { return len(gr.labels) }

// NumMilestones returns the number of milestones defined in this repo.
func (gr *GitHubRepo) NumMilestones() int { return len(gr.milestones) }

// NumProjects returns the number of distinct projects that issues in this repo belong to.
func (gr *GitHubRepo) NumProjects() int { return len(gr.projects) }

// NumWorkflowRuns returns the number of GitHub Actions workflow runs in this repo.
func (gr *GitHubRepo) NumWorkflowRuns() int { return len(gr.workflowRuns) }

// NumWorkflowJobs returns the total number of jobs across all workflow runs in this repo.
func (gr *GitHubRepo) NumWorkflowJobs() int { return gr.numWorkflowJobs }

// OpenIssues returns the number of open issues (not PRs) in this repo.
func (gr *GitHubRepo) OpenIssues() int { return gr.openIssues }

// ClosedIssues returns the number of closed issues (not PRs) in this repo.
func (gr *GitHubRepo) ClosedIssues() int { return gr.closedIssues }

// OpenPRs returns the number of open pull requests in this repo.
func (gr *GitHubRepo) OpenPRs() int { return gr.openPRs }

// ClosedPRs returns the number of closed (or merged) pull requests in this repo.
func (gr *GitHubRepo) ClosedPRs() int { return gr.closedPRs }

// ForeachLabel calls fn for each label in the repo, in unsorted order.
//
// Iteration ends if fn returns an error, with that error.
func (gr *GitHubRepo) ForeachLabel(fn func(*GitHubLabel) error) error {
	for _, lb := range gr.labels {
		if err := fn(lb); err != nil {
			return err
		}
	}
	return nil
}

// ForeachMilestone calls fn for each milestone in the repo, in unsorted order.
//
// Iteration ends if fn returns an error, with that error.
func (gr *GitHubRepo) ForeachMilestone(fn func(*GitHubMilestone) error) error {
	for _, m := range gr.milestones {
		if err := fn(m); err != nil {
			return err
		}
	}
	return nil
}

// ForeachIssue calls fn for each issue in the repo.
//
// If fn returns an error, iteration ends and ForeachIssue returns
// with that error.
//
// The fn function is called serially, with increasingly numbered
// issues.
func (gr *GitHubRepo) ForeachIssue(fn func(*GitHubIssue) error) error {
	s := make([]*GitHubIssue, 0, len(gr.issues))
	for _, gi := range gr.issues {
		s = append(s, gi)
	}
	sort.Slice(s, func(i, j int) bool { return s[i].Number < s[j].Number })
	for _, gi := range s {
		if err := fn(gi); err != nil {
			return err
		}
	}
	return nil
}

// ForeachWorkflowRun calls fn for each workflow run in the repo,
// sorted by run ID.
func (gr *GitHubRepo) ForeachWorkflowRun(fn func(*GitHubWorkflowRun) error) error {
	s := make([]*GitHubWorkflowRun, 0, len(gr.workflowRuns))
	for _, r := range gr.workflowRuns {
		s = append(s, r)
	}
	sort.Slice(s, func(i, j int) bool { return s[i].ID < s[j].ID })
	for _, r := range s {
		if err := fn(r); err != nil {
			return err
		}
	}
	return nil
}

// ForeachJob calls fn for each job in the workflow run, sorted by job ID.
func (r *GitHubWorkflowRun) ForeachJob(fn func(*GitHubWorkflowJob) error) error {
	s := make([]*GitHubWorkflowJob, 0, len(r.Jobs))
	for _, j := range r.Jobs {
		s = append(s, j)
	}
	sort.Slice(s, func(i, j int) bool { return s[i].ID < s[j].ID })
	for _, j := range s {
		if err := fn(j); err != nil {
			return err
		}
	}
	return nil
}

// ForeachReview calls fn for each review event on the issue
//
// If the issue is not a PullRequest, then it returns early with no error.
//
// If fn returns an error, iteration ends and ForeachReview returns
// with that error.
//
// The fn function is called serially, in chronological order.
func (pr *GitHubIssue) ForeachReview(fn func(*GitHubReview) error) error {
	if !pr.IsPullRequest() {
		return nil
	}
	s := make([]*GitHubReview, 0, len(pr.reviews))
	for _, rv := range pr.reviews {
		s = append(s, rv)
	}
	sort.Slice(s, func(i, j int) bool { return s[i].Created.Before(s[j].Created) })
	for _, rv := range s {
		if err := fn(rv); err != nil {
			return err
		}
	}

	return nil
}

// ForeachReviewComment calls fn for each review (line) comment on the
// pull request's diff, i.e. the comments from GitHub's
// pulls/{number}/comments API, as opposed to the top-level conversation
// comments (see ForeachComment) or review summaries (see ForeachReview).
//
// If the issue is not a pull request, it returns early with no error.
//
// If fn returns an error, iteration ends and ForeachReviewComment returns
// with that error.
//
// The fn function is called serially, in order of the comment's creation
// time (ties broken by comment ID).
func (pr *GitHubIssue) ForeachReviewComment(fn func(*GitHubReviewComment) error) error {
	if !pr.IsPullRequest() {
		return nil
	}
	s := make([]*GitHubReviewComment, 0, len(pr.reviewComments))
	for _, rc := range pr.reviewComments {
		s = append(s, rc)
	}
	sort.Slice(s, func(i, j int) bool {
		ci, cj := s[i].Created, s[j].Created
		if ci.Before(cj) {
			return true
		}
		return ci.Equal(cj) && s[i].ID < s[j].ID
	})
	for _, rc := range s {
		if err := fn(rc); err != nil {
			return err
		}
	}
	return nil
}

func (g *GitHubRepo) getOrCreateMilestone(id int64) *GitHubMilestone {
	if id == 0 {
		panic("zero id")
	}
	m, ok := g.milestones[id]
	if ok {
		return m
	}
	if g.milestones == nil {
		g.milestones = map[int64]*GitHubMilestone{}
	}
	m = &GitHubMilestone{ID: id}
	g.milestones[id] = m
	return m
}

func (g *GitHubRepo) getOrCreateLabel(id int64) *GitHubLabel {
	if id == 0 {
		panic("zero id")
	}
	lb, ok := g.labels[id]
	if ok {
		return lb
	}
	if g.labels == nil {
		g.labels = map[int64]*GitHubLabel{}
	}
	lb = &GitHubLabel{ID: id}
	g.labels[id] = lb
	return lb
}

func (g *GitHubRepo) verbose() bool {
	return g.github != nil && g.github.c != nil && g.github.c.verbose
}

// GitHubUser represents a GitHub user.
// It is a subset of https://developer.github.com/v3/users/#get-a-single-user
type GitHubUser struct {
	ID    int64
	Login string
}

// GitHubTeam represents a GitHub team.
// It is a subset of https://developer.github.com/v3/orgs/teams/#get-team
type GitHubTeam struct {
	ID int64

	// Slug is a URL-friendly representation of the team name.
	// It is unique across a GitHub organization.
	Slug string
}

// GitHubIssueRef is a reference to an issue (or pull request) number
// in a repo. These are parsed from text making references such as
// "golang/go#1234" or just "#1234" (with an implicit Repo).
type GitHubIssueRef struct {
	Repo   *GitHubRepo // must be non-nil
	Number int32       // GitHubIssue.Number
}

func (r GitHubIssueRef) String() string { return fmt.Sprintf("%s#%d", r.Repo.ID(), r.Number) }

// GitHubIssue represents a GitHub issue.
// This is maintner's in-memory representation. It differs slightly
// from the API's *github.Issue type, notably in the lack of pointers
// for all fields.
// See https://developer.github.com/v3/issues/#get-a-single-issue
type GitHubIssue struct {
	ID          int64
	Number      int32
	NotExist    bool // if true, rest of fields should be ignored.
	Closed      bool
	Locked      bool
	PullRequest *GitHubPullRequest // non-nil if this issue is a pull request
	User        *GitHubUser
	Assignees   []*GitHubUser
	Created     time.Time
	Updated     time.Time
	ClosedAt    time.Time
	ClosedBy    *GitHubUser // TODO(dmitshur): Implement (see golang.org/issue/28745).
	Title       string
	Body        string
	Milestone   *GitHubMilestone       // nil for unknown, noMilestone for none
	Labels      map[int64]*GitHubLabel // label ID => label

	commentsUpdatedTil       time.Time                      // max comment modtime seen
	commentsSyncedAsOf       time.Time                      // as of server's Date header
	comments                 map[int64]*GitHubComment       // by comment.ID
	eventMaxTime             time.Time                      // latest time of any event in events map
	eventsSyncedAsOf         time.Time                      // as of server's Date header
	reviewsSyncedAsOf        time.Time                      // as of server's Date header
	events                   map[int64]*GitHubIssueEvent    // by event.ID
	reviews                  map[int64]*GitHubReview        // by event.ID
	reviewComments           map[int64]*GitHubReviewComment // by comment ID; PR diff (line) comments
	reviewCommentsUpdatedTil time.Time                      // max review comment modtime seen
	reviewCommentsSyncedAsOf time.Time                      // as of server's Date header
	reactions                map[int64]*GitHubReaction      // by reaction.ID, on the issue body
	reactionsSyncedAsOf      time.Time                      // as of server's Date header
	prDetailsSyncedAsOf      time.Time                      // as of server's Date header

	projectItems            map[string]*GitHubIssueProjectItem // project node ID -> item
	projectEvents           map[string]*GitHubProjectEvent     // event node ID -> event
	projectsSyncedAsOf      time.Time
	projectEventsSyncedAsOf time.Time

	issueFieldChanges []*GitHubIssueFieldChange // oldest first, as GitHub returns them

	// metaChangedAt is the observation time at which a snapshot-style metadata
	// change (org-level IssueFields, IssueType, or issue relations) was last
	// detected. GitHub gives no authoritative change time for these and they
	// don't bump Updated, so this approximate timestamp feeds LastModified. See
	// the meta_changed_date proto field.
	metaChangedAt time.Time

	// relations is the issue's GitHub issue relations (parent, sub-issues,
	// blocked-by, blocking), or nil if they have never been synced.
	relations *issueRelations

	IssueType string // native GitHub issue type name, e.g. "Bug", "Feature"; "" for PRs or unset

	// IssueFields holds GitHub's org-level "Issue fields" (a distinct feature
	// from Projects V2 fields) by field name -> display value. nil if the issue
	// has no fields set (or they have not been synced yet). These are the
	// current values only; see ForeachIssueFieldChange for when they changed.
	IssueFields map[string]string
}

// IsPullRequest reports whether the issue is a pull request.
func (gi *GitHubIssue) IsPullRequest() bool {
	return gi != nil && gi.PullRequest != nil
}

// IssueFieldValue returns the display value of the named org-level GitHub
// "Issue field", or "" if the field is unset.
func (gi *GitHubIssue) IssueFieldValue(name string) string {
	if gi == nil {
		return ""
	}
	return gi.IssueFields[name]
}

// GitHubRelatedIssue identifies the issue at the other end of a GitHub issue
// relation (parent, sub-issue, blocked-by, or blocking). Relations can cross
// repositories, including into repos the corpus doesn't track, so unlike
// GitHubIssueRef it names the repo by ID rather than by *GitHubRepo.
type GitHubRelatedIssue struct {
	Repo   GitHubRepoID
	Number int32
}

// String returns the issue in "owner/repo#number" form.
func (r GitHubRelatedIssue) String() string {
	return fmt.Sprintf("%s#%d", r.Repo, r.Number)
}

// issueRelations is a snapshot of an issue's GitHub issue relations, exactly
// as GitHub reports them for that issue.
type issueRelations struct {
	parent    *GitHubRelatedIssue  // nil if none
	subIssues []GitHubRelatedIssue // in GitHub's (user-ranked) order
	blockedBy []GitHubRelatedIssue
	blocking  []GitHubRelatedIssue
}

// RelationsSynced reports whether the issue's GitHub issue relations (parent,
// sub-issues, and dependencies) have been synced. If false, ParentIssue,
// SubIssues, BlockedBy, and Blocking report nothing, but that doesn't mean the
// issue has no relations on GitHub.
func (gi *GitHubIssue) RelationsSynced() bool {
	return gi != nil && gi.relations != nil
}

// ParentIssue returns the issue's parent issue, if it is a sub-issue.
func (gi *GitHubIssue) ParentIssue() (_ GitHubRelatedIssue, ok bool) {
	if gi == nil || gi.relations == nil || gi.relations.parent == nil {
		return GitHubRelatedIssue{}, false
	}
	return *gi.relations.parent, true
}

// SubIssues returns the issue's sub-issues, in the order GitHub shows them.
func (gi *GitHubIssue) SubIssues() iter.Seq[GitHubRelatedIssue] {
	return gi.relationSeq(func(r *issueRelations) []GitHubRelatedIssue { return r.subIssues })
}

// BlockedBy returns the issues that GitHub records as blocking this issue,
// meaning they need to be done before this one.
func (gi *GitHubIssue) BlockedBy() iter.Seq[GitHubRelatedIssue] {
	return gi.relationSeq(func(r *issueRelations) []GitHubRelatedIssue { return r.blockedBy })
}

// Blocking returns the issues that GitHub records as blocked by this issue.
// It's the reverse of BlockedBy: if A is blocked by B, then B is blocking A.
func (gi *GitHubIssue) Blocking() iter.Seq[GitHubRelatedIssue] {
	return gi.relationSeq(func(r *issueRelations) []GitHubRelatedIssue { return r.blocking })
}

func (gi *GitHubIssue) relationSeq(list func(*issueRelations) []GitHubRelatedIssue) iter.Seq[GitHubRelatedIssue] {
	return func(yield func(GitHubRelatedIssue) bool) {
		if gi == nil || gi.relations == nil {
			return
		}
		for _, r := range list(gi.relations) {
			if !yield(r) {
				return
			}
		}
	}
}

// RelatedIssue returns the issue that r identifies, or nil if its repo isn't
// tracked or the corpus doesn't know about the issue.
func (g *GitHub) RelatedIssue(r GitHubRelatedIssue) *GitHubIssue {
	if g == nil {
		return nil
	}
	gr := g.repos[r.Repo]
	if gr == nil {
		return nil
	}
	return gr.Issue(r.Number)
}

func relatedIssueFromProto(p *maintpb.GithubIssueRef) GitHubRelatedIssue {
	return GitHubRelatedIssue{
		Repo:   GitHubRepoID{Owner: p.GetOwner(), Repo: p.GetRepo()},
		Number: p.GetNumber(),
	}
}

func (r GitHubRelatedIssue) proto() *maintpb.GithubIssueRef {
	return &maintpb.GithubIssueRef{Owner: r.Repo.Owner, Repo: r.Repo.Repo, Number: r.Number}
}

func issueRelationsFromProto(p *maintpb.GithubIssueRelations) *issueRelations {
	r := &issueRelations{}
	if p.GetParent() != nil {
		ref := relatedIssueFromProto(p.GetParent())
		r.parent = &ref
	}
	refs := func(ps []*maintpb.GithubIssueRef) []GitHubRelatedIssue {
		if len(ps) == 0 {
			return nil
		}
		out := make([]GitHubRelatedIssue, len(ps))
		for i, p := range ps {
			out[i] = relatedIssueFromProto(p)
		}
		return out
	}
	r.subIssues = refs(p.GetSubIssue())
	r.blockedBy = refs(p.GetBlockedBy())
	r.blocking = refs(p.GetBlocking())
	return r
}

func (r *issueRelations) proto() *maintpb.GithubIssueRelations {
	p := &maintpb.GithubIssueRelations{}
	if r.parent != nil {
		p.Parent = r.parent.proto()
	}
	refs := func(rs []GitHubRelatedIssue) []*maintpb.GithubIssueRef {
		var out []*maintpb.GithubIssueRef
		for _, r := range rs {
			out = append(out, r.proto())
		}
		return out
	}
	p.SubIssue = refs(r.subIssues)
	p.BlockedBy = refs(r.blockedBy)
	p.Blocking = refs(r.blocking)
	return p
}

// equal reports whether r and o hold the same relations. A nil
// *issueRelations (never synced) equals nothing, not even another nil.
func (r *issueRelations) equal(o *issueRelations) bool {
	if r == nil || o == nil {
		return false
	}
	if (r.parent == nil) != (o.parent == nil) || r.parent != nil && *r.parent != *o.parent {
		return false
	}
	return slices.Equal(r.subIssues, o.subIssues) &&
		slices.Equal(r.blockedBy, o.blockedBy) &&
		slices.Equal(r.blocking, o.blocking)
}

// GitHubPullRequest holds PR-specific metadata for a GitHub pull request.
// All PRs are also issues; the common fields (number, title, body, labels,
// assignees, created, updated, etc.) live on the parent GitHubIssue.
type GitHubPullRequest struct {
	Issue          *GitHubIssue // back-pointer to the parent issue; always non-nil
	Draft          bool
	Merged         bool
	MergedAt       time.Time
	MergedBy       *GitHubUser
	MergeCommitSHA GitHash
	Head           GitHubPullRequestBranch
	Base           GitHubPullRequestBranch
}

// GitHubPullRequestBranch identifies a branch in a pull request (head or base).
type GitHubPullRequestBranch struct {
	Ref   string  // branch name, e.g. "main" or "feature-x"
	Hash  GitHash // commit SHA
	Owner string  // repo owner (may differ from issue owner for fork PRs)
	Repo  string  // repo name
}

// GitHubProject represents a GitHub Projects v2 project.
type GitHubProject struct {
	NodeID string // "PVT_xxx"
	Number int64
	Owner  string
	Title  string
	Closed bool
	// Fields maps field name to field schema for each custom field on the project.
	// Common field names include "Status" (the default single-select field,
	// present on all new projects but may be renamed), "Priority", etc.
	// Mirror fields (Title, Assignees, Labels, Milestone, etc.) are not included.
	Fields           map[string]*GitHubProjectField
	sortedFieldNames []string // kept sorted; used by ForeachField and ForeachFieldValue
}

// Field returns the project field with the given name, or nil.
// See Fields for common field names.
func (p *GitHubProject) Field(name string) *GitHubProjectField {
	if p == nil {
		return nil
	}
	return p.Fields[name]
}

// ForeachField calls fn for each custom field on the project,
// sorted by field name.
func (p *GitHubProject) ForeachField(fn func(*GitHubProjectField) error) error {
	if p == nil {
		return nil
	}
	for _, name := range p.sortedFieldNames {
		if f := p.Fields[name]; f != nil {
			if err := fn(f); err != nil {
				return err
			}
		}
	}
	return nil
}

// GitHubProjectFieldOption is one option in a single-select project field.
type GitHubProjectFieldOption struct {
	ID   string
	Name string
}

// GitHubProjectFieldType is the type of a project custom field.
type GitHubProjectFieldType string

const (
	GitHubProjectFieldSingleSelect GitHubProjectFieldType = "single_select"
	GitHubProjectFieldIteration    GitHubProjectFieldType = "iteration"
	GitHubProjectFieldText         GitHubProjectFieldType = "text"
	GitHubProjectFieldNumber       GitHubProjectFieldType = "number"
	GitHubProjectFieldDate         GitHubProjectFieldType = "date"
)

// GitHubProjectField is the schema of one custom field on a GitHub Project V2.
type GitHubProjectField struct {
	Name       string
	Type       GitHubProjectFieldType
	Options    map[string]*GitHubProjectFieldOption // for single_select: option ID -> option
	Iterations map[string]*GitHubProjectIteration   // for iteration: iteration ID -> iteration
}

// OptionName returns the display name for an option ID, or "".
// Only meaningful for single-select fields.
func (f *GitHubProjectField) OptionName(optionID string) string {
	if f == nil || optionID == "" {
		return ""
	}
	if opt := f.Options[optionID]; opt != nil {
		return opt.Name
	}
	return ""
}

// OptionsSorted returns an iterator over the field's single-select options,
// sorted by option name.
func (f *GitHubProjectField) OptionsSorted() iter.Seq[*GitHubProjectFieldOption] {
	return func(yield func(*GitHubProjectFieldOption) bool) {
		opts := make([]*GitHubProjectFieldOption, 0, len(f.Options))
		for _, o := range f.Options {
			opts = append(opts, o)
		}
		slices.SortFunc(opts, func(a, b *GitHubProjectFieldOption) int {
			return cmp.Compare(a.Name, b.Name)
		})
		for _, o := range opts {
			if !yield(o) {
				return
			}
		}
	}
}

// IterationsSorted returns an iterator over the field's iterations,
// sorted by start date.
func (f *GitHubProjectField) IterationsSorted() iter.Seq[*GitHubProjectIteration] {
	return func(yield func(*GitHubProjectIteration) bool) {
		iters := make([]*GitHubProjectIteration, 0, len(f.Iterations))
		for _, it := range f.Iterations {
			iters = append(iters, it)
		}
		slices.SortFunc(iters, func(a, b *GitHubProjectIteration) int {
			return cmp.Compare(a.StartDate, b.StartDate)
		})
		for _, it := range iters {
			if !yield(it) {
				return
			}
		}
	}
}

// GitHubProjectIteration is one iteration in an iteration project field.
type GitHubProjectIteration struct {
	ID        string
	Title     string
	StartDate string // "YYYY-MM-DD"
	Duration  int    // days
}

// projectFieldValue is the raw string value of a project item field.
// Its interpretation depends on the field's type (stored on the project schema):
//   - single_select: the option ID string
//   - iteration: the iteration ID string
//   - text: the text string
//   - number: the float64 formatted with strconv.FormatFloat(..., 'f', -1, 64)
//   - date: "YYYY-MM-DD"
type projectFieldValue string

// GitHubProjectFieldValue is a project field's value on an issue.
// It is a small value type returned by accessors, not stored in maps.
// The zero value means "not set".
type GitHubProjectFieldValue struct {
	field *GitHubProjectField
	val   projectFieldValue
}

// Name returns the field name, e.g. "Status", "Priority".
func (v GitHubProjectFieldValue) Name() string {
	if v.field == nil {
		return ""
	}
	return v.field.Name
}

// IsSet reports whether the field value is set.
func (v GitHubProjectFieldValue) IsSet() bool { return v.field != nil && v.val != "" }

// Type returns the field type.
func (v GitHubProjectFieldValue) Type() GitHubProjectFieldType {
	if v.field == nil {
		return ""
	}
	return v.field.Type
}

// Field returns the field schema.
func (v GitHubProjectFieldValue) Field() *GitHubProjectField { return v.field }

// OptionID returns the selected option ID. It panics if the field is not single-select.
func (v GitHubProjectFieldValue) OptionID() string {
	v.mustType(GitHubProjectFieldSingleSelect)
	return string(v.val)
}

// IterationID returns the iteration ID. It panics if the field is not an iteration.
func (v GitHubProjectFieldValue) IterationID() string {
	v.mustType(GitHubProjectFieldIteration)
	return string(v.val)
}

// Text returns the text value. It panics if the field is not text.
func (v GitHubProjectFieldValue) Text() string {
	v.mustType(GitHubProjectFieldText)
	return string(v.val)
}

// DateValue returns the date as "YYYY-MM-DD". It panics if the field is not a date.
func (v GitHubProjectFieldValue) DateValue() string {
	v.mustType(GitHubProjectFieldDate)
	return string(v.val)
}

// Float64 returns the number value. It panics if the field is not a number.
func (v GitHubProjectFieldValue) Float64() float64 {
	v.mustType(GitHubProjectFieldNumber)
	f, _ := strconv.ParseFloat(string(v.val), 64)
	return f
}

func (v GitHubProjectFieldValue) mustType(want GitHubProjectFieldType) {
	if v.field == nil || v.field.Type != want {
		var got GitHubProjectFieldType
		if v.field != nil {
			got = v.field.Type
		}
		panic(fmt.Sprintf("GitHubProjectFieldValue: called %s accessor on %s field", want, got))
	}
}

// GitHubIssueProjectItem records an issue's membership in one project.
type GitHubIssueProjectItem struct {
	Project     *GitHubProject
	UpdatedAt   time.Time
	itemNodeID  string                       // only used for sync change detection
	fieldValues map[string]projectFieldValue // field name -> raw value
}

// GitHubIssueFieldChange is one of the issue's org-level "Issue field" values
// being set, replaced, or cleared. The IssueFields map holds only the current
// values. A change record is what tells you when a value was set and what it
// replaced.
//
// Type says which of the three happened, and decides which values are
// populated. An "added" change has a Value and no PreviousValue, because the
// field had none. A "removed" change has neither, because GitHub does not
// report what the field held.
type GitHubIssueFieldChange struct {
	ID            string
	FieldName     string
	Type          string // "added", "changed", "removed"
	PreviousValue string
	Value         string
	Actor         *GitHubUser
	Created       time.Time
}

// GitHubProjectEvent is a project-related timeline event on an issue.
type GitHubProjectEvent struct {
	ID             string
	Type           string // "added", "removed", "status_changed"
	Actor          *GitHubUser
	Created        time.Time
	ProjectNodeID  string
	WasAutomated   bool
	PreviousStatus string // for "status_changed"
	Status         string // for "status_changed"
}

// ProjectStatusName returns the display name of this issue's status in the
// given project, or "" if the issue is not in the project or has no status.
func (gi *GitHubIssue) ProjectStatusName(proj *GitHubProject) string {
	fv := gi.ProjectFieldValue(proj, "Status")
	if !fv.IsSet() {
		return ""
	}
	if f := proj.Field("Status"); f != nil {
		return f.OptionName(fv.OptionID())
	}
	return ""
}

// ProjectFieldValue returns the field value for the named field in the given
// project. The zero value (where IsSet returns false) means the issue is not
// in the project or the field has no value.
func (gi *GitHubIssue) ProjectFieldValue(proj *GitHubProject, fieldName string) GitHubProjectFieldValue {
	if gi == nil || proj == nil {
		return GitHubProjectFieldValue{}
	}
	item := gi.projectItems[proj.NodeID]
	if item == nil {
		return GitHubProjectFieldValue{}
	}
	raw, ok := item.fieldValues[fieldName]
	if !ok || raw == "" {
		return GitHubProjectFieldValue{}
	}
	f := proj.Field(fieldName)
	if f == nil {
		return GitHubProjectFieldValue{}
	}
	return GitHubProjectFieldValue{field: f, val: raw}
}

// InProject reports whether the issue is in the given project.
func (gi *GitHubIssue) InProject(projectNodeID string) bool {
	if gi == nil {
		return false
	}
	_, ok := gi.projectItems[projectNodeID]
	return ok
}

// ForeachProjectItem calls fn for each project the issue belongs to,
// sorted by project title.
func (gi *GitHubIssue) ForeachProjectItem(fn func(*GitHubIssueProjectItem) error) error {
	s := make([]*GitHubIssueProjectItem, 0, len(gi.projectItems))
	for _, item := range gi.projectItems {
		s = append(s, item)
	}
	slices.SortFunc(s, func(a, b *GitHubIssueProjectItem) int {
		var at, bt string
		if a.Project != nil {
			at = a.Project.Title
		}
		if b.Project != nil {
			bt = b.Project.Title
		}
		return cmp.Compare(at, bt)
	})
	for _, item := range s {
		if err := fn(item); err != nil {
			return err
		}
	}
	return nil
}

// NumFieldValues returns the number of custom field values set on this project item.
func (pi *GitHubIssueProjectItem) NumFieldValues() int {
	return len(pi.fieldValues)
}

// ForeachFieldValue calls fn for each field value on this project item,
// sorted by field name.
func (pi *GitHubIssueProjectItem) ForeachFieldValue(fn func(GitHubProjectFieldValue) error) error {
	for _, name := range pi.Project.sortedFieldNames {
		raw, ok := pi.fieldValues[name]
		if !ok {
			continue
		}
		f := pi.Project.Fields[name]
		if f == nil {
			continue
		}
		if err := fn(GitHubProjectFieldValue{field: f, val: raw}); err != nil {
			return err
		}
	}
	return nil
}

// ForeachProjectEvent calls fn for each project-related timeline event
// on this issue, sorted by Created time.
func (gi *GitHubIssue) ForeachProjectEvent(fn func(*GitHubProjectEvent) error) error {
	events := make([]*GitHubProjectEvent, 0, len(gi.projectEvents))
	for _, ev := range gi.projectEvents {
		events = append(events, ev)
	}
	slices.SortFunc(events, func(a, b *GitHubProjectEvent) int {
		return a.Created.Compare(b.Created)
	})
	for _, ev := range events {
		if err := fn(ev); err != nil {
			return err
		}
	}
	return nil
}

// ForeachIssueFieldChange calls fn for each recorded change to one of the
// issue's org-level issue field values, oldest first.
func (gi *GitHubIssue) ForeachIssueFieldChange(fn func(*GitHubIssueFieldChange) error) error {
	for _, ch := range gi.issueFieldChanges {
		if err := fn(ch); err != nil {
			return err
		}
	}
	return nil
}

// LastModified reports the most recent time that any known activity occurred on
// the issue. In contrast to the Updated field (GitHub's REST updated_at, which
// misses several kinds of activity), LastModified is the max of:
//
//   - Updated: issue text/labels/assignees/milestone/state changes;
//   - commentsUpdatedTil: comment additions and edits;
//   - reviewCommentsUpdatedTil: PR review (line) comment additions and edits;
//   - eventMaxTime: timeline events, reviews, project-board events, and
//     Projects V2 item field-value/Status changes;
//   - metaChangedAt: org-level Issue-field, IssueType, and issue relation
//     (sub-issue and dependency) edits (observation time; see metaChangedAt).
//
// Reactions are deliberately excluded (a lone emoji shouldn't count as activity).
//
// Known limitation: timeline-only events that GitHub's REST issues/events
// endpoint omits (cross-referenced, connected/disconnected, marked_as_duplicate,
// transferred, pinned, converted_to_draft, ready_for_review) are not synced
// and so do not advance LastModified.
//
// The result is a lower bound: it is exact only once an issue's sub-resources
// have been synced (see commentsSynced/eventsSynced/...). Updated is always the
// floor.
func (gi *GitHubIssue) LastModified() time.Time {
	ret := gi.Updated
	if gi.commentsUpdatedTil.After(ret) {
		ret = gi.commentsUpdatedTil
	}
	if gi.reviewCommentsUpdatedTil.After(ret) {
		ret = gi.reviewCommentsUpdatedTil
	}
	if gi.eventMaxTime.After(ret) {
		ret = gi.eventMaxTime
	}
	if gi.metaChangedAt.After(ret) {
		ret = gi.metaChangedAt
	}
	return ret
}

// HasEvent reports whether there's any GitHubIssueEvent in this
// issue's history of the given type.
func (gi *GitHubIssue) HasEvent(eventType string) bool {
	for _, e := range gi.events {
		if e.Type == eventType {
			return true
		}
	}
	return false
}

// ForeachEvent calls fn for each event on the issue.
//
// If fn returns an error, iteration ends and ForeachEvent returns
// with that error.
//
// The fn function is called serially, in order of the event's time.
func (gi *GitHubIssue) ForeachEvent(fn func(*GitHubIssueEvent) error) error {
	// TODO: keep these sorted in the corpus
	s := make([]*GitHubIssueEvent, 0, len(gi.events))
	for _, e := range gi.events {
		s = append(s, e)
	}
	sort.Slice(s, func(i, j int) bool {
		ci, cj := s[i].Created, s[j].Created
		if ci.Before(cj) {
			return true
		}
		return ci.Equal(cj) && s[i].ID < s[j].ID
	})
	for _, e := range s {
		if err := fn(e); err != nil {
			return err
		}
	}
	return nil
}

// ForeachComment calls fn for each event on the issue.
//
// If fn returns an error, iteration ends and ForeachComment returns
// with that error.
//
// The fn function is called serially, in order of the comment's time.
func (gi *GitHubIssue) ForeachComment(fn func(*GitHubComment) error) error {
	// TODO: keep these sorted in the corpus
	s := make([]*GitHubComment, 0, len(gi.comments))
	for _, e := range gi.comments {
		s = append(s, e)
	}
	sort.Slice(s, func(i, j int) bool {
		ci, cj := s[i].Created, s[j].Created
		if ci.Before(cj) {
			return true
		}
		return ci.Equal(cj) && s[i].ID < s[j].ID
	})
	for _, e := range s {
		if err := fn(e); err != nil {
			return err
		}
	}
	return nil
}

// ForeachReaction calls fn for each reaction on the issue body,
// sorted by creation time.
func (gi *GitHubIssue) ForeachReaction(fn func(*GitHubReaction) error) error {
	s := make([]*GitHubReaction, 0, len(gi.reactions))
	for _, r := range gi.reactions {
		s = append(s, r)
	}
	sort.Slice(s, func(i, j int) bool {
		ci, cj := s[i].Created, s[j].Created
		if ci.Before(cj) {
			return true
		}
		return ci.Equal(cj) && s[i].ID < s[j].ID
	})
	for _, r := range s {
		if err := fn(r); err != nil {
			return err
		}
	}
	return nil
}

// ForeachReaction calls fn for each reaction on the comment,
// sorted by creation time.
func (gc *GitHubComment) ForeachReaction(fn func(*GitHubReaction) error) error {
	s := make([]*GitHubReaction, 0, len(gc.reactions))
	for _, r := range gc.reactions {
		s = append(s, r)
	}
	sort.Slice(s, func(i, j int) bool {
		ci, cj := s[i].Created, s[j].Created
		if ci.Before(cj) {
			return true
		}
		return ci.Equal(cj) && s[i].ID < s[j].ID
	})
	for _, r := range s {
		if err := fn(r); err != nil {
			return err
		}
	}
	return nil
}

func (g *GitHub) newGithubReaction(p *maintpb.GithubReaction) *GitHubReaction {
	r := &GitHubReaction{
		ID:      p.Id,
		User:    g.getOrCreateUserID(p.UserId),
		Content: p.Content,
	}
	if p.Created != nil {
		r.Created = p.Created.AsTime()
	}
	return r
}

// HasLabel reports whether the issue is labeled with the given label.
func (gi *GitHubIssue) HasLabel(label string) bool {
	for _, lb := range gi.Labels {
		if lb.Name == label {
			return true
		}
	}
	return false
}

// HasLabelID returns whether the issue has a label with the given ID.
func (gi *GitHubIssue) HasLabelID(id int64) bool {
	_, ok := gi.Labels[id]
	return ok
}

func (gi *GitHubIssue) getCreatedAt() time.Time {
	if gi == nil {
		return time.Time{}
	}
	return gi.Created
}

func (gi *GitHubIssue) getUpdatedAt() time.Time {
	if gi == nil {
		return time.Time{}
	}
	return gi.Updated
}

func (gi *GitHubIssue) getClosedAt() time.Time {
	if gi == nil {
		return time.Time{}
	}
	return gi.ClosedAt
}

// noMilestone is a sentinel value to explicitly mean no milestone.
var noMilestone = new(GitHubMilestone)

type GitHubLabel struct {
	ID   int64
	Name string
	// TODO: color?
}

// GenMutationDiff generates a diff from in-memory state 'a' (which
// may be nil) to the current (non-nil) state b from GitHub. It
// returns nil if there's no difference.
func (a *GitHubLabel) GenMutationDiff(b *github.Label) *maintpb.GithubLabel {
	id := int64(b.GetID())
	if a != nil && a.ID == id && a.Name == b.GetName() {
		// No change.
		return nil
	}
	return &maintpb.GithubLabel{Id: id, Name: b.GetName()}
}

func (lb *GitHubLabel) processMutation(mut *maintpb.GithubLabel) {
	if lb.ID == 0 {
		panic("bogus label ID 0")
	}
	if lb.ID != mut.Id {
		panic(fmt.Sprintf("label ID = %v != mutation ID = %v", lb.ID, mut.Id))
	}
	if mut.Name != "" {
		lb.Name = mut.Name
	}
}

type GitHubMilestone struct {
	ID     int64
	Title  string
	Number int32
	Closed bool
}

// IsNone reports whether ms represents the sentinel "no milestone" milestone.
func (ms *GitHubMilestone) IsNone() bool { return ms == noMilestone }

// IsUnknown reports whether ms is nil, which represents the unknown
// state. Milestones should never be in this state, though.
func (ms *GitHubMilestone) IsUnknown() bool { return ms == nil }

// emptyMilestone is a non-nil *githubMilestone with zero values for
// all fields.
var emptyMilestone = new(GitHubMilestone)

// GenMutationDiff generates a diff from in-memory state 'a' (which
// may be nil) to the current (non-nil) state b from GitHub. It
// returns nil if there's no difference.
func (a *GitHubMilestone) GenMutationDiff(b *github.Milestone) *maintpb.GithubMilestone {
	var ret *maintpb.GithubMilestone // lazily inited by diff
	diff := func() *maintpb.GithubMilestone {
		if ret == nil {
			ret = &maintpb.GithubMilestone{Id: int64(b.GetID())}
		}
		return ret
	}
	if a == nil {
		a = emptyMilestone
	}
	if a.Title != b.GetTitle() {
		diff().Title = b.GetTitle()
	}
	if a.Number != int32(b.GetNumber()) {
		diff().Number = int64(b.GetNumber())
	}
	if closed := b.GetState() == "closed"; a.Closed != closed {
		diff().Closed = &maintpb.BoolChange{Val: closed}
	}
	return ret
}

func (ms *GitHubMilestone) processMutation(mut *maintpb.GithubMilestone) {
	if ms.ID == 0 {
		panic("bogus milestone ID 0")
	}
	if ms.ID != mut.Id {
		panic(fmt.Sprintf("milestone ID = %v != mutation ID = %v", ms.ID, mut.Id))
	}
	if mut.Title != "" {
		ms.Title = mut.Title
	}
	if mut.Number != 0 {
		ms.Number = int32(mut.Number)
	}
	if mut.Closed != nil {
		ms.Closed = mut.Closed.Val
	}
}

// GitHubReview represents a review on a Pull Request.
// For more details, see https://developer.github.com/v3/pulls/reviews/
type GitHubReview struct {
	ID               int64
	Actor            *GitHubUser
	Body             string
	State            string // COMMENTED, APPROVED, CHANGES_REQUESTED
	CommitID         string
	ActorAssociation string // CONTRIBUTOR
	Created          time.Time
	OtherJSON        string
}

// Proto converts GitHubReview to a protobuf
func (e *GitHubReview) Proto() *maintpb.GithubReview {
	p := &maintpb.GithubReview{
		Id:               e.ID,
		Body:             e.Body,
		State:            e.State,
		CommitId:         e.CommitID,
		ActorAssociation: e.ActorAssociation,
	}
	if e.OtherJSON != "" {
		p.OtherJson = []byte(e.OtherJSON)
	}
	if !e.Created.IsZero() {
		p.Created = timestamppb.New(e.Created)
	}
	if e.Actor != nil {
		p.ActorId = e.Actor.ID
	}

	return p
}

// r.github.c.mu must be held.
func (r *GitHubRepo) newGithubReview(p *maintpb.GithubReview) *GitHubReview {
	g := r.github
	e := &GitHubReview{
		ID:               p.Id,
		Actor:            g.getOrCreateUserID(p.ActorId),
		ActorAssociation: p.ActorAssociation,
		CommitID:         p.CommitId,
		Body:             p.Body,
		State:            p.State,
	}

	if p.Created != nil {
		e.Created = p.Created.AsTime()
	}
	if len(p.OtherJson) > 0 {
		// TODO: parse it and see if we've since learned how
		// to deal with it?
		if r.verbose() {
			r.github.c.logf("newGithubReview: unknown JSON in log: %s", p.OtherJson)
		}
		e.OtherJSON = string(p.OtherJson)
	}

	return e
}

type GitHubComment struct {
	ID        int64
	User      *GitHubUser
	Created   time.Time
	Updated   time.Time
	Body      string
	reactions map[int64]*GitHubReaction // by reaction.ID
}

// GitHubReviewComment represents a review comment left on a line (or file)
// of a pull request's diff, from GitHub's pulls/{number}/comments API.
// These are distinct from both issue comments (GitHubComment, the top-level
// conversation) and review summaries (GitHubReview).
// For more details, see https://docs.github.com/rest/pulls/comments
type GitHubReviewComment struct {
	ID      int64
	User    *GitHubUser
	Created time.Time
	Updated time.Time
	Body    string

	ReviewID  int64 // ID of the parent GitHubReview, if any
	InReplyTo int64 // ID of the review comment this replies to, or 0

	Path             string // file path the comment is on
	CommitID         string // head SHA the comment is currently positioned against
	OriginalCommitID string // head SHA the comment was originally left on

	// Diff position. Line/StartLine are against CommitID and are zero when
	// the comment is outdated; OriginalLine/OriginalStartLine are against
	// OriginalCommitID. StartLine/StartSide are only set for multi-line
	// comments (the range is StartLine..Line).
	Line              int64
	OriginalLine      int64
	StartLine         int64
	OriginalStartLine int64
	Side              string // "LEFT" or "RIGHT"
	StartSide         string

	DiffHunk         string // the diff hunk the comment applies to
	SubjectType      string // "line" or "file"
	ActorAssociation string // e.g. "MEMBER", "CONTRIBUTOR"
}

// Proto converts GitHubReviewComment to a protobuf.
func (rc *GitHubReviewComment) Proto() *maintpb.GithubReviewComment {
	p := &maintpb.GithubReviewComment{
		Id:                rc.ID,
		Body:              rc.Body,
		ReviewId:          rc.ReviewID,
		InReplyTo:         rc.InReplyTo,
		Path:              rc.Path,
		CommitId:          rc.CommitID,
		OriginalCommitId:  rc.OriginalCommitID,
		Line:              rc.Line,
		OriginalLine:      rc.OriginalLine,
		StartLine:         rc.StartLine,
		OriginalStartLine: rc.OriginalStartLine,
		Side:              rc.Side,
		StartSide:         rc.StartSide,
		DiffHunk:          rc.DiffHunk,
		SubjectType:       rc.SubjectType,
		ActorAssociation:  rc.ActorAssociation,
	}
	if rc.User != nil {
		p.User = &maintpb.GithubUser{Id: rc.User.ID, Login: rc.User.Login}
	}
	if !rc.Created.IsZero() {
		p.Created = timestamppb.New(rc.Created)
	}
	if !rc.Updated.IsZero() {
		p.Updated = timestamppb.New(rc.Updated)
	}
	return p
}

// newGithubReviewComment constructs a GitHubReviewComment from the proto
// snapshot p.
// r.github.c.mu must be held.
func (r *GitHubRepo) newGithubReviewComment(p *maintpb.GithubReviewComment) *GitHubReviewComment {
	g := r.github
	rc := &GitHubReviewComment{
		ID:                p.Id,
		User:              g.getUser(p.User),
		Body:              p.Body,
		ReviewID:          p.ReviewId,
		InReplyTo:         p.InReplyTo,
		Path:              p.Path,
		CommitID:          p.CommitId,
		OriginalCommitID:  p.OriginalCommitId,
		Line:              p.Line,
		OriginalLine:      p.OriginalLine,
		StartLine:         p.StartLine,
		OriginalStartLine: p.OriginalStartLine,
		Side:              p.Side,
		StartSide:         p.StartSide,
		DiffHunk:          p.DiffHunk,
		SubjectType:       p.SubjectType,
		ActorAssociation:  p.ActorAssociation,
	}
	if p.Created != nil {
		rc.Created = p.Created.AsTime().UTC()
	}
	if p.Updated != nil {
		rc.Updated = p.Updated.AsTime().UTC()
	}
	return rc
}

// GitHubReaction represents an emoji reaction on an issue or comment.
type GitHubReaction struct {
	ID      int64
	User    *GitHubUser
	Content string // "+1", "-1", "laugh", "confused", "heart", "hooray", "rocket", "eyes"
	Created time.Time
}

// GitHubWorkflowRun represents a GitHub Actions workflow run.
type GitHubWorkflowRun struct {
	ID         int64
	Name       string // workflow name
	HeadBranch string
	HeadSHA    GitHash
	Event      string // "push", "pull_request", etc.
	Status     string // "completed", "in_progress", "queued"
	Conclusion string // "success", "failure", "cancelled", etc.
	WorkflowID int64
	RunNumber  int64
	RunAttempt int64
	Created    time.Time
	Updated    time.Time
	RunStarted time.Time // when execution began (Created to RunStarted = queue time)
	ActorID    int64
	HTMLURL    string
	PRNumbers  []int32 // associated pull request numbers
	Jobs       map[int64]*GitHubWorkflowJob
}

// GitHubWorkflowJob represents an individual job within a workflow run.
type GitHubWorkflowJob struct {
	ID         int64
	RunID      int64
	Name       string
	Status     string // "queued", "in_progress", "completed"
	Conclusion string // "success", "failure", etc.
	Started    time.Time
	Completed  time.Time
	RunnerName string
	Labels     []string
	Steps      []*GitHubWorkflowStep
}

// GitHubWorkflowStep represents a step within a workflow job.
type GitHubWorkflowStep struct {
	Name       string
	Status     string
	Conclusion string
	Number     int64
	Started    time.Time
	Completed  time.Time
}

// GitHubDismissedReviewEvent is the contents of a dismissed review event. For more
// details, see https://developer.github.com/v3/issues/events/.
type GitHubDismissedReviewEvent struct {
	ReviewID         int64
	State            string // commented, approved, changes_requested
	DismissalMessage string
}

type GitHubIssueEvent struct {
	// TODO: this struct is a little wide. change it to an interface
	// instead?  Maybe later, if memory profiling suggests it would help.

	// ID is the ID of the event.
	ID int64

	// Type is one of:
	// * labeled, unlabeled
	// * milestoned, demilestoned
	// * assigned, unassigned
	// * locked, unlocked
	// * closed
	// * referenced
	// * renamed
	// * reopened
	// * comment_deleted
	// * head_ref_restored
	// * base_ref_changed
	// * subscribed
	// * mentioned
	// * review_requested, review_request_removed, review_dismissed
	Type string

	// OtherJSON optionally contains a JSON object of GitHub's API
	// response for any fields maintner was unable to extract at
	// the time. It is empty if maintner supported all the fields
	// when the mutation was created.
	OtherJSON string

	Created time.Time
	Actor   *GitHubUser

	Label               string      // for type: "unlabeled", "labeled"
	Assignee            *GitHubUser // for type: "assigned", "unassigned"
	Assigner            *GitHubUser // for type: "assigned", "unassigned"
	Milestone           string      // for type: "milestoned", "demilestoned"
	From, To            string      // for type: "renamed"
	CommitID, CommitURL string      // for type: "closed", "referenced" ... ?

	Reviewer        *GitHubUser
	TeamReviewer    *GitHubTeam
	ReviewRequester *GitHubUser
	DismissedReview *GitHubDismissedReviewEvent
}

func (e *GitHubIssueEvent) Proto() *maintpb.GithubIssueEvent {
	p := &maintpb.GithubIssueEvent{
		Id:         e.ID,
		EventType:  e.Type,
		RenameFrom: e.From,
		RenameTo:   e.To,
	}
	if e.OtherJSON != "" {
		p.OtherJson = []byte(e.OtherJSON)
	}
	if !e.Created.IsZero() {
		p.Created = timestamppb.New(e.Created)
	}
	if e.Actor != nil {
		p.ActorId = e.Actor.ID
	}
	if e.Assignee != nil {
		p.AssigneeId = e.Assignee.ID
	}
	if e.Assigner != nil {
		p.AssignerId = e.Assigner.ID
	}
	if e.Label != "" {
		p.Label = &maintpb.GithubLabel{Name: e.Label}
	}
	if e.Milestone != "" {
		p.Milestone = &maintpb.GithubMilestone{Title: e.Milestone}
	}
	if e.CommitID != "" {
		c := &maintpb.GithubCommit{CommitId: e.CommitID}
		if m := rxGithubCommitURL.FindStringSubmatch(e.CommitURL); m != nil {
			c.Owner = m[1]
			c.Repo = m[2]
		}
		p.Commit = c
	}
	if e.Reviewer != nil {
		p.ReviewerId = e.Reviewer.ID
	}
	if e.TeamReviewer != nil {
		p.TeamReviewer = &maintpb.GithubTeam{
			Id:   e.TeamReviewer.ID,
			Slug: e.TeamReviewer.Slug,
		}
	}
	if e.ReviewRequester != nil {
		p.ReviewRequesterId = e.ReviewRequester.ID
	}
	if e.DismissedReview != nil {
		p.DismissedReview = &maintpb.GithubDismissedReviewEvent{
			ReviewId:         e.DismissedReview.ReviewID,
			State:            e.DismissedReview.State,
			DismissalMessage: e.DismissedReview.DismissalMessage,
		}
	}
	return p
}

var rxGithubCommitURL = regexp.MustCompile(`^https://api\.github\.com/repos/([^/]+)/([^/]+)/commits/`)

// r.github.c.mu must be held.
func (r *GitHubRepo) newGithubEvent(p *maintpb.GithubIssueEvent) *GitHubIssueEvent {
	g := r.github
	e := &GitHubIssueEvent{
		ID:              p.Id,
		Type:            p.EventType,
		Actor:           g.getOrCreateUserID(p.ActorId),
		Assignee:        g.getOrCreateUserID(p.AssigneeId),
		Assigner:        g.getOrCreateUserID(p.AssignerId),
		Reviewer:        g.getOrCreateUserID(p.ReviewerId),
		TeamReviewer:    g.getTeam(p.TeamReviewer),
		ReviewRequester: g.getOrCreateUserID(p.ReviewRequesterId),
		From:            p.RenameFrom,
		To:              p.RenameTo,
	}
	if p.Created != nil {
		e.Created = p.Created.AsTime()
	}
	if len(p.OtherJson) > 0 {
		// TODO: parse it and see if we've since learned how
		// to deal with it?
		if r.verbose() {
			r.github.c.logf("newGithubEvent: unknown JSON in log: %s", p.OtherJson)
		}
		e.OtherJSON = string(p.OtherJson)
	}
	if p.Label != nil {
		e.Label = g.c.str(p.Label.Name)
	}
	if p.Milestone != nil {
		e.Milestone = g.c.str(p.Milestone.Title)
	}
	if c := p.Commit; c != nil {
		e.CommitID = c.CommitId
		if c.Owner != "" && c.Repo != "" {
			// TODO: this field is dumb. break it down.
			e.CommitURL = "https://api.github.com/repos/" + c.Owner + "/" + c.Repo + "/commits/" + c.CommitId
		}
	}
	if d := p.DismissedReview; d != nil {
		e.DismissedReview = &GitHubDismissedReviewEvent{
			ReviewID:         d.ReviewId,
			State:            d.State,
			DismissalMessage: d.DismissalMessage,
		}
	}
	return e
}

// (requires corpus be locked for reads)
func (gi *GitHubIssue) commentsSynced() bool {
	if gi.NotExist {
		// Issue doesn't exist, so can't sync its non-issues,
		// so consider it done.
		return true
	}
	return gi.commentsSyncedAsOf.After(gi.Updated)
}

// (requires corpus be locked for reads)
func (gi *GitHubIssue) eventsSynced() bool {
	if gi.NotExist {
		// Issue doesn't exist, so can't sync its non-issues,
		// so consider it done.
		return true
	}
	return gi.eventsSyncedAsOf.After(gi.Updated)
}

// (requires corpus be locked for reads)
func (gi *GitHubIssue) reviewsSynced() bool {
	if gi.NotExist {
		// Issue doesn't exist, so can't sync its non-issues,
		// so consider it done.
		return true
	}
	return gi.reviewsSyncedAsOf.After(gi.Updated)
}

// (requires corpus be locked for reads)
func (gi *GitHubIssue) reviewCommentsSynced() bool {
	if gi.NotExist {
		// Issue doesn't exist, so can't sync its non-issues,
		// so consider it done.
		return true
	}
	return gi.reviewCommentsSyncedAsOf.After(gi.Updated)
}

func (c *Corpus) initGithub() {
	if c.github != nil {
		return
	}
	c.github = &GitHub{
		c:     c,
		repos: map[GitHubRepoID]*GitHubRepo{},
	}
}

// SetGitHubLimiter sets a limiter that controls the rate of requests made
// to GitHub APIs. If nil, requests are not limited. Only valid in leader mode.
// The limiter must only be set before Sync or SyncLoop is called.
func (c *Corpus) SetGitHubLimiter(l *rate.Limiter) {
	c.githubLimiter = l
}

// SetGitHubBaseTransport sets the base HTTP transport used for all GitHub
// API requests. If non-nil, this transport is used as the foundation of
// the transport chain (under oauth2, rate limiting, and caching layers).
// This allows callers to inject custom behavior such as adaptive rate
// limiting based on response headers. Only valid before Sync or SyncLoop
// is called.
func (c *Corpus) SetGitHubBaseTransport(rt http.RoundTripper) {
	c.githubBaseTransport = rt
}

// TrackGitHub registers the named GitHub repo as a repo to
// watch and append to the mutation log. Only valid in leader mode.
// The token is the auth token to use to make API calls.
func (c *Corpus) TrackGitHub(owner, repo, token string) {
	c.TrackGitHubWithTokenSource(owner, repo, oauth2.StaticTokenSource(&oauth2.Token{AccessToken: token}))
}

// TrackGitHubWithTokenSource registers the named GitHub repo as a repo to
// watch and append to the mutation log. Only valid in leader mode.
// The tokenSource is used to obtain auth tokens for GitHub API calls.
// All default sync categories are enabled (everything except Actions).
func (c *Corpus) TrackGitHubWithTokenSource(owner, repo string, tokenSource oauth2.TokenSource) {
	c.TrackGitHubWithOptions(owner, repo, tokenSource, nil)
}

// TrackGitHubWithOptions is like TrackGitHubWithTokenSource but accepts
// a GitHubSyncFilter to control which categories of data are synced.
// A nil filter uses DefaultGitHubSyncFilter.
func (c *Corpus) TrackGitHubWithOptions(owner, repo string, tokenSource oauth2.TokenSource, filter *GitHubSyncFilter) {
	if c.mutationLogger == nil {
		panic("can't TrackGitHub in non-leader mode")
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	c.initGithub()
	gr := c.github.getOrCreateRepo(owner, repo)
	if gr == nil {
		log.Fatalf("invalid github owner/repo %q/%q", owner, repo)
	}
	c.watchedGithubRepos = append(c.watchedGithubRepos, watchedGithubRepo{
		gr:          gr,
		tokenSource: tokenSource,
		filter:      filter,
	})
}

type watchedGithubRepo struct {
	gr          *GitHubRepo
	tokenSource oauth2.TokenSource
	filter      *GitHubSyncFilter // nil means default
}

// GitHubSyncFilter controls which categories of GitHub data are synced
// for a repo. A nil filter uses DefaultGitHubSyncFilter (everything
// except Actions). Use DefaultGitHubSyncFilter to get a filter with
// the current defaults, then customize it.
type GitHubSyncFilter struct {
	Issues         bool // issues + PRs (the issue metadata itself)
	Comments       bool // issue/PR comments
	Events         bool // issue timeline events
	Reviews        bool // PR reviews
	ReviewComments bool // PR review (line) comments on the diff
	PRDetails      bool // PR merge/branch metadata
	Reactions      bool // emoji reactions
	Actions        bool // workflow runs and jobs

	// ActionsSince, if non-zero, overrides the Actions sync start time
	// instead of deriving it from the corpus. Useful for backfilling gaps.
	ActionsSince time.Time

	// ActionsBackfillGaps, if true, uses a gap-filling strategy instead
	// of linear time-window walking. It finds the largest time gaps in
	// the corpus data and fills them first, repeatedly, until all gaps
	// are under 1 hour or no new data is found.
	// ActionsSince must be set to define the oldest boundary.
	ActionsBackfillGaps bool
}

// DefaultGitHubSyncFilter returns a filter matching the current default
// behavior: everything enabled except Actions.
func DefaultGitHubSyncFilter() *GitHubSyncFilter {
	return &GitHubSyncFilter{
		Issues:         true,
		Comments:       true,
		Events:         true,
		Reviews:        true,
		ReviewComments: true,
		PRDetails:      true,
		Reactions:      true,
		Actions:        false,
	}
}

// g.c.mu must be held
func (g *GitHub) getUser(pu *maintpb.GithubUser) *GitHubUser {
	if pu == nil {
		return nil
	}
	if u := g.users[pu.Id]; u != nil {
		if pu.Login != "" && pu.Login != u.Login {
			u.Login = pu.Login
		}
		return u
	}
	if g.users == nil {
		g.users = make(map[int64]*GitHubUser)
	}
	u := &GitHubUser{
		ID:    pu.Id,
		Login: pu.Login,
	}
	g.users[pu.Id] = u
	return u
}

func (g *GitHub) getOrCreateUserID(id int64) *GitHubUser {
	if id == 0 {
		return nil
	}
	if u := g.users[id]; u != nil {
		return u
	}
	if g.users == nil {
		g.users = make(map[int64]*GitHubUser)
	}
	u := &GitHubUser{ID: id}
	g.users[id] = u
	return u
}

// g.c.mu must be held
func (g *GitHub) getTeam(pt *maintpb.GithubTeam) *GitHubTeam {
	if pt == nil {
		return nil
	}
	if g.teams == nil {
		g.teams = make(map[int64]*GitHubTeam)
	}

	t := g.teams[pt.Id]
	if t == nil {
		t = &GitHubTeam{
			ID: pt.Id,
		}
		g.teams[pt.Id] = t
	}
	if pt.Slug != "" {
		t.Slug = pt.Slug
	}
	return t
}

// newGithubUserProto creates a GithubUser with the minimum diff between
// existing and g. The return value is nil if there were no changes. existing
// may also be nil.
func newGithubUserProto(existing *GitHubUser, g *github.User) *maintpb.GithubUser {
	if g == nil {
		return nil
	}
	id := int64(g.GetID())
	if existing == nil {
		return &maintpb.GithubUser{
			Id:    id,
			Login: g.GetLogin(),
		}
	}
	hasChanges := false
	u := &maintpb.GithubUser{Id: id}
	if login := g.GetLogin(); existing.Login != login {
		u.Login = login
		hasChanges = true
	}
	// Add more fields here
	if hasChanges {
		return u
	}
	return nil
}

// deletedAssignees returns an array of user ID's that are present in existing
// but not present in new.
func deletedAssignees(existing []*GitHubUser, new []*github.User) []int64 {
	mp := make(map[int64]bool, len(existing))
	for _, u := range new {
		id := int64(u.GetID())
		mp[id] = true
	}
	toDelete := []int64{}
	for _, u := range existing {
		if _, ok := mp[u.ID]; !ok {
			toDelete = append(toDelete, u.ID)
		}
	}
	return toDelete
}

// newAssignees returns an array of diffs between existing and new. New users in
// new will be present in the returned array in their entirety. Modified users
// will appear containing only the ID field and changed fields. Unmodified users
// will not appear in the returned array.
func newAssignees(existing []*GitHubUser, new []*github.User) []*maintpb.GithubUser {
	mp := make(map[int64]*GitHubUser, len(existing))
	for _, u := range existing {
		mp[u.ID] = u
	}
	changes := []*maintpb.GithubUser{}
	for _, u := range new {
		if existingUser, ok := mp[int64(u.GetID())]; ok {
			diffUser := &maintpb.GithubUser{
				Id: int64(u.GetID()),
			}
			hasDiff := false
			if login := u.GetLogin(); existingUser.Login != login {
				diffUser.Login = login
				hasDiff = true
			}
			// check more User fields for diffs here, as we add them to the proto

			if hasDiff {
				changes = append(changes, diffUser)
			}
		} else {
			changes = append(changes, &maintpb.GithubUser{
				Id:    int64(u.GetID()),
				Login: u.GetLogin(),
			})
		}
	}
	return changes
}

// setAssigneesFromProto returns a new array of assignees according to the
// instructions in new (adds or modifies users in existing), and toDelete
// (deletes them). c.mu must be held.
func (g *GitHub) setAssigneesFromProto(existing []*GitHubUser, new []*maintpb.GithubUser, toDelete []int64) []*GitHubUser {
	c := g.c
	mp := make(map[int64]*GitHubUser)
	for _, u := range existing {
		mp[u.ID] = u
	}
	for _, u := range new {
		if existingUser, ok := mp[u.Id]; ok {
			if u.Login != "" {
				existingUser.Login = u.Login
			}
			// TODO: add other fields here when we add them for user.
		} else {
			c.debugf("adding assignee %q", u.Login)
			existing = append(existing, g.getUser(u))
		}
	}
	// this is quadratic but the number of assignees is very unlikely to exceed,
	// say, 5.
	existing = slices.DeleteFunc(existing, func(u *GitHubUser) bool {
		return slices.Contains(toDelete, u.ID)
	})
	return existing
}

// githubIssueDiffer generates a minimal diff (protobuf mutation) to
// get a GitHub Issue from its in-memory state 'a' to the current
// GitHub API state 'b'.
type githubIssueDiffer struct {
	gr *GitHubRepo
	a  *GitHubIssue  // may be nil if no current state
	b  *github.Issue // may NOT be nil
}

// Diff returns a minimal mutation and a summary of what changed.
// Returns (nil, "") if no changes.
func (d githubIssueDiffer) Diff() (*maintpb.GithubIssueMutation, string) {
	m := &maintpb.GithubIssueMutation{
		Owner:       d.gr.id.Owner,
		Repo:        d.gr.id.Repo,
		Number:      int32(d.b.GetNumber()),
		PullRequest: d.b.IsPullRequest(),
	}
	var fields []string
	for _, f := range issueDiffMethods {
		if f(d, m) {
			fname := runtime.FuncForPC(reflect.ValueOf(f).Pointer()).Name()
			fname = strings.TrimPrefix(fname, "github.com/bradfitz/gxbm/maintner.githubIssueDiffer.")
			fname = strings.TrimPrefix(fname, "diff")
			fields = append(fields, fname)
		}
	}
	if len(fields) == 0 {
		return nil, ""
	}
	return m, strings.Join(fields, ",")
}

// issueDiffMethods are the different steps githubIssueDiffer.Diff
// goes through to compute a diff. The methods should return true if
// any change was made. The order is irrelevant unless otherwise
// documented in comments in the list below.
var issueDiffMethods = []func(githubIssueDiffer, *maintpb.GithubIssueMutation) bool{
	githubIssueDiffer.diffCreatedAt,
	githubIssueDiffer.diffUpdatedAt,
	githubIssueDiffer.diffUser,
	githubIssueDiffer.diffBody,
	githubIssueDiffer.diffTitle,
	githubIssueDiffer.diffMilestone,
	githubIssueDiffer.diffAssignees,
	githubIssueDiffer.diffClosedState,
	githubIssueDiffer.diffClosedAt,
	githubIssueDiffer.diffClosedBy,
	githubIssueDiffer.diffLockedState,
	githubIssueDiffer.diffLabels,
	githubIssueDiffer.diffDraft,
	githubIssueDiffer.diffMergedAt,
}

func (d githubIssueDiffer) diffCreatedAt(m *maintpb.GithubIssueMutation) bool {
	return d.diffTimeField(&m.Created, d.a.getCreatedAt(), d.b.GetCreatedAt().Time)
}

func (d githubIssueDiffer) diffUpdatedAt(m *maintpb.GithubIssueMutation) bool {
	return d.diffTimeField(&m.Updated, d.a.getUpdatedAt(), d.b.GetUpdatedAt().Time)
}

func (d githubIssueDiffer) diffClosedAt(m *maintpb.GithubIssueMutation) bool {
	return d.diffTimeField(&m.ClosedAt, d.a.getClosedAt(), d.b.GetClosedAt().Time)
}

func (d githubIssueDiffer) diffTimeField(dst **timestamppb.Timestamp, memTime, githubTime time.Time) bool {
	if githubTime.IsZero() || memTime.Equal(githubTime) {
		return false
	}
	*dst = timestamppb.New(githubTime)
	return true
}

func (d githubIssueDiffer) diffUser(m *maintpb.GithubIssueMutation) bool {
	var existing *GitHubUser
	if d.a != nil {
		existing = d.a.User
	}
	m.User = newGithubUserProto(existing, d.b.User)
	return m.User != nil
}

func (d githubIssueDiffer) diffClosedBy(m *maintpb.GithubIssueMutation) bool {
	var existing *GitHubUser
	if d.a != nil {
		existing = d.a.ClosedBy
	}
	m.ClosedBy = newGithubUserProto(existing, d.b.ClosedBy)
	return m.ClosedBy != nil
}

func (d githubIssueDiffer) diffBody(m *maintpb.GithubIssueMutation) bool {
	if d.a != nil && d.a.Body == d.b.GetBody() {
		return false
	}
	m.BodyChange = &maintpb.StringChange{Val: d.b.GetBody()}
	return true
}

func (d githubIssueDiffer) diffTitle(m *maintpb.GithubIssueMutation) bool {
	if d.a != nil && d.a.Title == d.b.GetTitle() {
		return false
	}
	m.Title = d.b.GetTitle()
	// TODO: emit a StringChange if we ever have a problem that we
	// legitimately need real issues with no titles reflected in
	// maintner's model. For now just ignore such changes, if
	// GitHub even permits the.
	return m.Title != ""
}

func (d githubIssueDiffer) diffMilestone(m *maintpb.GithubIssueMutation) bool {
	if d.a != nil && d.a.Milestone != nil {
		ma, mb := d.a.Milestone, d.b.Milestone
		if ma == noMilestone && d.b.Milestone == nil {
			// Unchanged. Still no milestone.
			return false
		}
		if mb != nil && ma.ID == int64(mb.GetID()) {
			// Unchanged. Same milestone.
			// TODO: detect milestone renames and emit mutation for that?
			return false
		}

	}
	if mb := d.b.Milestone; mb != nil {
		m.MilestoneId = int64(mb.GetID())
		m.MilestoneNum = int64(mb.GetNumber())
		m.MilestoneTitle = mb.GetTitle()
	} else {
		m.NoMilestone = true
	}
	return true
}

func (d githubIssueDiffer) diffAssignees(m *maintpb.GithubIssueMutation) bool {
	if d.a == nil {
		m.Assignees = newAssignees(nil, d.b.Assignees)
		return true
	}
	m.Assignees = newAssignees(d.a.Assignees, d.b.Assignees)
	m.DeletedAssignees = deletedAssignees(d.a.Assignees, d.b.Assignees)
	return len(m.Assignees) > 0 || len(m.DeletedAssignees) > 0
}

func (d githubIssueDiffer) diffLabels(m *maintpb.GithubIssueMutation) bool {
	// Common case: no changes. Return false quickly without allocations.
	if d.a != nil && len(d.a.Labels) == len(d.b.Labels) {
		missing := false
		for _, gl := range d.b.Labels {
			if _, ok := d.a.Labels[int64(gl.GetID())]; !ok {
				missing = true
				break
			}
		}
		if !missing {
			return false
		}
	}

	toAdd := map[int64]*maintpb.GithubLabel{}
	for _, gl := range d.b.Labels {
		id := int64(gl.GetID())
		if id == 0 {
			panic("zero label ID")
		}
		toAdd[id] = &maintpb.GithubLabel{Id: id, Name: gl.GetName()}
	}

	var toDelete []int64
	if d.a != nil {
		for id := range d.a.Labels {
			if _, ok := toAdd[id]; ok {
				// Already had it.
				delete(toAdd, id)
			} else {
				// We had it, but no longer.
				toDelete = append(toDelete, id)
			}
		}
	}

	m.RemoveLabel = toDelete
	for _, labpb := range toAdd {
		m.AddLabel = append(m.AddLabel, labpb)
	}

	return len(m.RemoveLabel) > 0 || len(m.AddLabel) > 0
}

func (d githubIssueDiffer) diffClosedState(m *maintpb.GithubIssueMutation) bool {
	bclosed := d.b.GetState() == "closed"
	if d.a != nil && d.a.Closed == bclosed {
		return false
	}
	m.Closed = &maintpb.BoolChange{Val: bclosed}
	return true
}

func (d githubIssueDiffer) diffLockedState(m *maintpb.GithubIssueMutation) bool {
	if d.a != nil && d.a.Locked == d.b.GetLocked() {
		return false
	}
	if d.a == nil && !d.b.GetLocked() {
		return false
	}
	m.Locked = &maintpb.BoolChange{Val: d.b.GetLocked()}
	return true
}

func (d githubIssueDiffer) diffDraft(m *maintpb.GithubIssueMutation) bool {
	if !d.b.IsPullRequest() {
		return false
	}
	bdraft := d.b.GetDraft()
	if d.a != nil && d.a.PullRequest != nil && d.a.PullRequest.Draft == bdraft {
		return false
	}
	if d.a != nil && d.a.PullRequest == nil && !bdraft {
		return false
	}
	m.Draft = &maintpb.BoolChange{Val: bdraft}
	return true
}

func (d githubIssueDiffer) diffMergedAt(m *maintpb.GithubIssueMutation) bool {
	if d.b.PullRequestLinks == nil {
		return false
	}
	mergedAt := d.b.PullRequestLinks.GetMergedAt().Time
	if mergedAt.IsZero() {
		return false
	}
	if d.a != nil && d.a.PullRequest != nil && d.a.PullRequest.MergedAt.Equal(mergedAt) {
		return false
	}
	m.MergedAt = timestamppb.New(mergedAt)
	return true
}

// newMutationFromIssue generates a GithubIssueMutation using the
// smallest possible diff between a (the state we have in memory in
// the corpus) and b (the current GitHub API state).
//
// If newMutationFromIssue returns nil, the provided github.Issue is no newer
// than the data we have in the corpus. 'a' may be nil.
//
// The returned summary describes which fields changed (e.g. "Title,Body,Labels").
func (r *GitHubRepo) newMutationFromIssue(a *GitHubIssue, b *github.Issue) (mut *maintpb.Mutation, summary string) {
	if b == nil || b.Number == nil {
		panic(fmt.Sprintf("github issue with nil number: %#v", b))
	}
	gim, summary := githubIssueDiffer{gr: r, a: a, b: b}.Diff()
	if gim == nil {
		return nil, ""
	}
	return &maintpb.Mutation{GithubIssue: gim}, summary
}

// processGithubMutation updates the corpus with the information in m.
func (c *Corpus) processGithubMutation(m *maintpb.GithubMutation) {
	if c == nil {
		panic("nil corpus")
	}
	c.initGithub()
	gr := c.github.getOrCreateRepo(m.Owner, m.Repo)
	if gr == nil {
		c.logf("bogus Owner/Repo %q/%q in mutation: %v", m.Owner, m.Repo, m)
		return
	}
	for _, lp := range m.Labels {
		lb := gr.getOrCreateLabel(lp.Id)
		lb.processMutation(lp)
	}
	for _, mp := range m.Milestones {
		ms := gr.getOrCreateMilestone(mp.Id)
		ms.processMutation(mp)
	}
}

// processGithubIssueMutation updates the corpus with the information in m.
func (c *Corpus) processGithubIssueMutation(m *maintpb.GithubIssueMutation) {
	if c == nil {
		panic("nil corpus")
	}
	c.initGithub()
	gr := c.github.getOrCreateRepo(m.Owner, m.Repo)
	if gr == nil {
		c.logf("bogus Owner/Repo %q/%q in mutation: %v", m.Owner, m.Repo, m)
		return
	}
	if m.Number == 0 {
		c.logf("bogus zero Number in mutation: %v", m)
		return
	}
	gi, ok := gr.issues[m.Number]
	if !ok {
		gi = &GitHubIssue{
			// User added below
			Number: m.Number,
			ID:     m.Id,
		}
		if gr.issues == nil {
			gr.issues = make(map[int32]*GitHubIssue)
		}
		gr.issues[m.Number] = gi

		if m.NotExist {
			gi.NotExist = true
			return
		}

		gi.Created = m.Created.AsTime()
	}
	if m.NotExist != gi.NotExist {
		gi.NotExist = m.NotExist
	}
	if gi.NotExist {
		return
	}

	// Snapshot state before mutation for counter bookkeeping.
	wasClosed := gi.Closed
	wasPR := gi.PullRequest != nil

	// Check Updated before all other fields so they don't update if this
	// Mutation is stale
	// (ignoring Created since it *should* never update)
	if m.Updated != nil {
		gi.Updated = m.Updated.AsTime()
	}
	if m.ClosedAt != nil {
		gi.ClosedAt = m.ClosedAt.AsTime()
	}
	if m.User != nil {
		gi.User = c.github.getUser(m.User)
	}
	if m.NoMilestone {
		gi.Milestone = noMilestone
	} else if m.MilestoneId != 0 {
		ms := gr.getOrCreateMilestone(m.MilestoneId)
		ms.processMutation(&maintpb.GithubMilestone{
			Id:     m.MilestoneId,
			Title:  m.MilestoneTitle,
			Number: m.MilestoneNum,
		})
		gi.Milestone = ms
	}
	if m.ClosedBy != nil {
		gi.ClosedBy = c.github.getUser(m.ClosedBy)
	}
	if b := m.Closed; b != nil {
		gi.Closed = b.Val
	}
	if b := m.Locked; b != nil {
		gi.Locked = b.Val
	}
	if m.PullRequest {
		if gi.PullRequest == nil {
			gi.PullRequest = &GitHubPullRequest{Issue: gi}
		}
	}
	if pr := gi.PullRequest; pr != nil {
		if b := m.Draft; b != nil {
			pr.Draft = b.Val
		}
		if b := m.Merged; b != nil {
			pr.Merged = b.Val
		}
		if m.MergedAt != nil {
			pr.MergedAt = m.MergedAt.AsTime()
		}
		if m.MergedBy != nil {
			pr.MergedBy = c.github.getUser(m.MergedBy)
		}
		if m.MergeCommitHash != "" {
			pr.MergeCommitSHA = GitHash(m.MergeCommitHash)
		}
		if m.Head != nil {
			pr.Head = GitHubPullRequestBranch{
				Ref:   m.Head.Ref,
				Hash:  GitHash(m.Head.Hash),
				Owner: m.Head.Owner,
				Repo:  m.Head.Repo,
			}
		}
		if m.Base != nil {
			pr.Base = GitHubPullRequestBranch{
				Ref:   m.Base.Ref,
				Hash:  GitHash(m.Base.Hash),
				Owner: m.Base.Owner,
				Repo:  m.Base.Repo,
			}
		}
		if m.PrDetailStatus != nil && m.PrDetailStatus.ServerDate != nil {
			gi.prDetailsSyncedAsOf = m.PrDetailStatus.ServerDate.AsTime().UTC()
		}
	}

	gi.Assignees = c.github.setAssigneesFromProto(gi.Assignees, m.Assignees, m.DeletedAssignees)

	if m.Body != "" {
		gi.Body = m.Body
	}
	if m.BodyChange != nil {
		gi.Body = m.BodyChange.Val
	}
	if m.Title != "" {
		gi.Title = m.Title
	}
	if len(m.RemoveLabel) > 0 || len(m.AddLabel) > 0 {
		if gi.Labels == nil {
			gi.Labels = make(map[int64]*GitHubLabel)
		}
		for _, lid := range m.RemoveLabel {
			delete(gi.Labels, lid)
		}
		for _, lp := range m.AddLabel {
			lb := gr.getOrCreateLabel(lp.Id)
			lb.processMutation(lp)
			gi.Labels[lp.Id] = lb
		}
	}

	// Update open/closed issue/PR counters based on state changes.
	isPR := gi.PullRequest != nil
	isClosed := gi.Closed
	if !ok {
		// New issue just added to the map.
		if isPR {
			if isClosed {
				gr.closedPRs++
			} else {
				gr.openPRs++
			}
		} else {
			if isClosed {
				gr.closedIssues++
			} else {
				gr.openIssues++
			}
		}
	} else {
		// Existing issue; adjust if state changed.
		if wasClosed != isClosed || wasPR != isPR {
			// Remove old bucket.
			if wasPR {
				if wasClosed {
					gr.closedPRs--
				} else {
					gr.openPRs--
				}
			} else {
				if wasClosed {
					gr.closedIssues--
				} else {
					gr.openIssues--
				}
			}
			// Add new bucket.
			if isPR {
				if isClosed {
					gr.closedPRs++
				} else {
					gr.openPRs++
				}
			} else {
				if isClosed {
					gr.closedIssues++
				} else {
					gr.openIssues++
				}
			}
		}
	}

	for _, cmut := range m.Comment {
		if cmut.Id == 0 {
			c.logf("Ignoring bogus comment mutation lacking Id: %v", cmut)
			continue
		}
		gc, ok := gi.comments[cmut.Id]
		if !ok {
			if gi.comments == nil {
				gi.comments = make(map[int64]*GitHubComment)
			}
			gc = &GitHubComment{ID: cmut.Id}
			gi.comments[gc.ID] = gc
			gr.numComments++
		}
		if cmut.User != nil {
			gc.User = c.github.getUser(cmut.User)
		}
		if cmut.Created != nil {
			gc.Created = cmut.Created.AsTime().UTC()
		}
		if cmut.Updated != nil {
			gc.Updated = cmut.Updated.AsTime().UTC()
		}
		// Track the high-water mark of comment activity, both to feed
		// LastModified and to serve as the incremental "since" cursor for
		// comment syncing (see syncCommentsOnIssue).
		if gc.Created.After(gi.commentsUpdatedTil) {
			gi.commentsUpdatedTil = gc.Created
		}
		if gc.Updated.After(gi.commentsUpdatedTil) {
			gi.commentsUpdatedTil = gc.Updated
		}
		if cmut.Body != "" {
			gc.Body = cmut.Body
		}
		for _, rmut := range cmut.Reaction {
			if rmut.Id == 0 {
				continue
			}
			if gc.reactions == nil {
				gc.reactions = make(map[int64]*GitHubReaction)
			}
			gc.reactions[rmut.Id] = c.github.newGithubReaction(rmut)
		}
		for _, rid := range cmut.RemovedReactionId {
			delete(gc.reactions, rid)
		}
	}
	if m.CommentStatus != nil && m.CommentStatus.ServerDate != nil {
		gi.commentsSyncedAsOf = m.CommentStatus.ServerDate.AsTime().UTC()
	}

	for _, emut := range m.Event {
		if emut.Id == 0 {
			c.logf("Ignoring bogus event mutation lacking Id: %v", emut)
			continue
		}
		if gi.events == nil {
			gi.events = make(map[int64]*GitHubIssueEvent)
		}
		gie := gr.newGithubEvent(emut)
		gi.events[emut.Id] = gie
		if gie.Created.After(gi.eventMaxTime) {
			gi.eventMaxTime = gie.Created
		}
	}
	if m.EventStatus != nil && m.EventStatus.ServerDate != nil {
		gi.eventsSyncedAsOf = m.EventStatus.ServerDate.AsTime().UTC()
	}

	for _, rmut := range m.Review {
		if rmut.Id == 0 {
			c.logf("Ignoring bogus review mutation lacking Id: %v", rmut)
			continue
		}
		if gi.reviews == nil {
			gi.reviews = make(map[int64]*GitHubReview)
		}
		gre := gr.newGithubReview(rmut)
		gi.reviews[rmut.Id] = gre
		if gre.Created.After(gi.eventMaxTime) {
			gi.eventMaxTime = gre.Created
		}
	}
	if m.ReviewStatus != nil && m.ReviewStatus.ServerDate != nil {
		gi.reviewsSyncedAsOf = m.ReviewStatus.ServerDate.AsTime().UTC()
	}

	for _, rcmut := range m.ReviewComment {
		if rcmut.Id == 0 {
			c.logf("Ignoring bogus review comment mutation lacking Id: %v", rcmut)
			continue
		}
		if gi.reviewComments == nil {
			gi.reviewComments = make(map[int64]*GitHubReviewComment)
		}
		// Each mutation is a full snapshot of the comment's state;
		// replace any previously-known copy wholesale.
		rc := gr.newGithubReviewComment(rcmut)
		gi.reviewComments[rc.ID] = rc
		// Track the high-water mark of review comment activity to feed
		// LastModified.
		if rc.Created.After(gi.reviewCommentsUpdatedTil) {
			gi.reviewCommentsUpdatedTil = rc.Created
		}
		if rc.Updated.After(gi.reviewCommentsUpdatedTil) {
			gi.reviewCommentsUpdatedTil = rc.Updated
		}
	}
	if m.ReviewCommentStatus != nil && m.ReviewCommentStatus.ServerDate != nil {
		gi.reviewCommentsSyncedAsOf = m.ReviewCommentStatus.ServerDate.AsTime().UTC()
	}

	for _, rmut := range m.Reaction {
		if rmut.Id == 0 {
			continue
		}
		if gi.reactions == nil {
			gi.reactions = make(map[int64]*GitHubReaction)
		}
		gi.reactions[rmut.Id] = c.github.newGithubReaction(rmut)
	}
	for _, rid := range m.RemovedReactionId {
		delete(gi.reactions, rid)
	}
	if m.ReactionStatus != nil && m.ReactionStatus.ServerDate != nil {
		gi.reactionsSyncedAsOf = m.ReactionStatus.ServerDate.AsTime().UTC()
	}

	for _, pitem := range m.ProjectItem {
		if pitem.ProjectNodeId == "" {
			continue
		}
		if gi.projectItems == nil {
			gi.projectItems = make(map[string]*GitHubIssueProjectItem)
		}
		if _, exists := gi.projectItems[pitem.ProjectNodeId]; !exists {
			c.numProjectItems++
		}
		if gr.projects == nil {
			gr.projects = make(map[string]bool)
		}
		gr.projects[pitem.ProjectNodeId] = true
		item := &GitHubIssueProjectItem{
			Project:    c.github.projects[pitem.ProjectNodeId],
			itemNodeID: pitem.ItemNodeId,
		}
		if pitem.UpdatedAt != nil {
			item.UpdatedAt = pitem.UpdatedAt.AsTime()
			// A project item's UpdatedAt advances on Status-column moves and
			// project-scoped field edits, which don't bump the issue's REST
			// updated_at. Fold it into eventMaxTime so LastModified sees it.
			if item.UpdatedAt.After(gi.eventMaxTime) {
				gi.eventMaxTime = item.UpdatedAt
			}
		}
		if len(pitem.FieldValues) > 0 {
			item.fieldValues = make(map[string]projectFieldValue, len(pitem.FieldValues))
			for _, fv := range pitem.FieldValues {
				item.fieldValues[fv.FieldName] = protoFieldValueString(fv)
			}
		} else if pitem.StatusOptionId != "" {
			// Synthesize from old-style StatusOptionId for old mutation logs.
			item.fieldValues = map[string]projectFieldValue{
				"Status": projectFieldValue(pitem.StatusOptionId),
			}
		}
		gi.projectItems[pitem.ProjectNodeId] = item
	}
	for _, removedProjID := range m.RemovedProjectItemId {
		if _, exists := gi.projectItems[removedProjID]; exists {
			c.numProjectItems--
		}
		delete(gi.projectItems, removedProjID)
	}
	if m.ProjectStatus != nil && m.ProjectStatus.ServerDate != nil {
		gi.projectsSyncedAsOf = m.ProjectStatus.ServerDate.AsTime().UTC()
	}

	if m.IssueType != "" {
		gi.IssueType = m.IssueType
	}

	if m.IssueFieldsSynced {
		// IssueField is a full snapshot; replace wholesale (nil when cleared).
		if len(m.IssueField) == 0 {
			gi.IssueFields = nil
		} else {
			gi.IssueFields = make(map[string]string, len(m.IssueField))
			for _, fv := range m.IssueField {
				gi.IssueFields[fv.FieldName] = fv.Value
			}
		}
	}

	if m.Relations != nil {
		// Relations is a full snapshot; replace wholesale.
		gi.relations = issueRelationsFromProto(m.Relations)
	}

	if m.IssueFieldChangesSynced {
		// IssueFieldChange is a full snapshot too, so replace wholesale. GitHub
		// returns the changes oldest first, and the emitting side keeps them in
		// that order.
		gi.issueFieldChanges = nil
		for _, fc := range m.IssueFieldChange {
			ch := &GitHubIssueFieldChange{
				ID: fc.Id,
				// Field names, values and event types repeat across every
				// issue, so intern them. Node IDs are unique, so interning one
				// would only grow the table.
				FieldName:     c.str(fc.FieldName),
				Type:          c.str(fc.EventType),
				PreviousValue: c.str(fc.PreviousValue),
				Value:         c.str(fc.Value),
			}
			if ch.Type == "" {
				// Written before event_type existed, when only changes were
				// synced. See GithubIssueFieldChange in maintner.proto.
				ch.Type = "changed"
			}
			if fc.ActorId != 0 {
				ch.Actor = c.github.getOrCreateUserID(fc.ActorId)
			}
			if fc.Created != nil {
				ch.Created = fc.Created.AsTime()
			}
			gi.issueFieldChanges = append(gi.issueFieldChanges, ch)
		}
	}

	// Observation time for snapshot-style metadata changes (IssueFields and
	// IssueType). These carry no GitHub change timestamp and don't bump Updated,
	// so this lets LastModified account for them.
	if m.MetaChangedDate != nil {
		if t := m.MetaChangedDate.AsTime(); t.After(gi.metaChangedAt) {
			gi.metaChangedAt = t
		}
	}

	for _, pe := range m.ProjectEvent {
		if pe.Id == "" {
			continue
		}
		if gi.projectEvents == nil {
			gi.projectEvents = make(map[string]*GitHubProjectEvent)
		}
		ev := &GitHubProjectEvent{
			ID:             pe.Id,
			Type:           pe.EventType,
			ProjectNodeID:  pe.ProjectNodeId,
			WasAutomated:   pe.WasAutomated,
			PreviousStatus: pe.PreviousStatus,
			Status:         pe.Status,
		}
		if pe.ActorId != 0 {
			ev.Actor = c.github.getOrCreateUserID(pe.ActorId)
		}
		if pe.Created != nil {
			ev.Created = pe.Created.AsTime()
			// Project-board events (added/removed/status-changed) don't bump
			// the issue's REST updated_at; fold into eventMaxTime so they
			// count as activity. (The reviews fold-in above does not cover
			// these — they're a separate mutation kind.)
			if ev.Created.After(gi.eventMaxTime) {
				gi.eventMaxTime = ev.Created
			}
		}
		gi.projectEvents[pe.Id] = ev
	}
	if m.ProjectEventStatus != nil && m.ProjectEventStatus.ServerDate != nil {
		gi.projectEventsSyncedAsOf = m.ProjectEventStatus.ServerDate.AsTime().UTC()
	}
}

func (c *Corpus) processGithubProjectMutation(m *maintpb.GithubProjectMutation) {
	c.initGithub()
	if c.github.projects == nil {
		c.github.projects = make(map[string]*GitHubProject)
	}
	proj, ok := c.github.projects[m.ProjectNodeId]
	if !ok {
		proj = &GitHubProject{
			NodeID: m.ProjectNodeId,
			Owner:  m.Owner,
		}
		c.github.projects[m.ProjectNodeId] = proj
	}
	if m.ProjectNumber != 0 {
		proj.Number = m.ProjectNumber
	}
	if m.Title != "" {
		proj.Title = m.Title
	}
	if b := m.Closed; b != nil {
		proj.Closed = b.Val
	}
	if len(m.Fields) > 0 {
		proj.Fields = make(map[string]*GitHubProjectField, len(m.Fields))
		for _, f := range m.Fields {
			field := &GitHubProjectField{
				Name: f.Name,
				Type: GitHubProjectFieldType(f.Type),
			}
			if len(f.Options) > 0 {
				field.Options = make(map[string]*GitHubProjectFieldOption, len(f.Options))
				for _, o := range f.Options {
					field.Options[o.Id] = &GitHubProjectFieldOption{ID: o.Id, Name: o.Name}
				}
			}
			if len(f.Iterations) > 0 {
				field.Iterations = make(map[string]*GitHubProjectIteration, len(f.Iterations))
				for _, it := range f.Iterations {
					field.Iterations[it.Id] = &GitHubProjectIteration{
						ID:        it.Id,
						Title:     it.Title,
						StartDate: it.StartDate,
						Duration:  int(it.Duration),
					}
				}
			}
			proj.Fields[f.Name] = field
		}
	} else if len(m.StatusOptions) > 0 {
		// Synthesize Fields from old-style StatusOptions for old mutation logs.
		opts := make(map[string]*GitHubProjectFieldOption, len(m.StatusOptions))
		for _, o := range m.StatusOptions {
			opts[o.Id] = &GitHubProjectFieldOption{ID: o.Id, Name: o.Name}
		}
		proj.Fields = map[string]*GitHubProjectField{
			"Status": {Name: "Status", Type: GitHubProjectFieldSingleSelect, Options: opts},
		}
	}
	if proj.Fields != nil {
		proj.sortedFieldNames = make([]string, 0, len(proj.Fields))
		for name := range proj.Fields {
			proj.sortedFieldNames = append(proj.sortedFieldNames, name)
		}
		slices.Sort(proj.sortedFieldNames)
	}
	if !ok {
		// New project; rebuild sorted list.
		c.github.projectsSorted = make([]*GitHubProject, 0, len(c.github.projects))
		for _, p := range c.github.projects {
			c.github.projectsSorted = append(c.github.projectsSorted, p)
		}
		slices.SortFunc(c.github.projectsSorted, func(a, b *GitHubProject) int {
			if c := cmp.Compare(a.Owner, b.Owner); c != 0 {
				return c
			}
			return cmp.Compare(a.Number, b.Number)
		})
	}
}

// githubCache is an httpcache.Cache wrapper that only
// stores responses for:
//   - https://api.github.com/repos/$OWNER/$REPO/issues?direction=desc&page=1&sort=updated
//   - https://api.github.com/repos/$OWNER/$REPO/milestones?page=1
//   - https://api.github.com/repos/$OWNER/$REPO/labels?page=1
type githubCache struct {
	httpcache.Cache
}

var rxGithubCacheURLs = regexp.MustCompile(`^https://api.github.com/repos/\w+/\w+/(issues|milestones|labels)\?(.+)`)

func cacheableURL(urlStr string) bool {
	m := rxGithubCacheURLs.FindStringSubmatch(urlStr)
	if m == nil {
		return false
	}
	v, _ := url.ParseQuery(m[2])
	if v.Get("page") != "1" {
		return false
	}
	switch m[1] {
	case "issues":
		return v.Get("sort") == "updated" && v.Get("direction") == "desc"
	case "milestones", "labels":
		return true
	default:
		panic("unexpected cache key base " + m[1])
	}
}

func (c *githubCache) Set(urlKey string, res []byte) {
	// TODO: verify that the httpcache package guarantees that the
	// first string parameter to Set here is actually a
	// URL. Empirically they appear to be.
	if cacheableURL(urlKey) {
		c.Cache.Set(urlKey, res)
	}
}

// newPoller returns a poller for gr that authenticates with tokenSource and
// shares the corpus's GitHub rate limiter, if any.
func (gr *GitHubRepo) newPoller(tokenSource oauth2.TokenSource, filter *GitHubSyncFilter) *githubRepoPoller {
	base := gr.github.c.githubBaseTransport
	if base == nil {
		base = http.DefaultTransport
	}
	authTransport := &oauth2.Transport{
		Source: tokenSource,
		Base:   base,
	}
	directTransport := http.RoundTripper(authTransport)
	if gr.github.c.githubLimiter != nil {
		directTransport = limitTransport{gr.github.c.githubLimiter, directTransport}
	}
	cachingTransport := &httpcache.Transport{
		Transport:           directTransport,
		Cache:               &githubCache{Cache: httpcache.NewMemoryCache()},
		MarkCachedResponses: true, // adds "X-From-Cache: 1" response header.
	}
	return &githubRepoPoller{
		c:             gr.github.c,
		tokenSource:   tokenSource,
		gr:            gr,
		syncFilter:    filter,
		githubDirect:  github.NewClient(&http.Client{Transport: directTransport}),
		githubCaching: github.NewClient(&http.Client{Transport: cachingTransport}),
		client:        &http.Client{Transport: directTransport},
	}
}

// sync checks for new changes on a single GitHub repository and
// updates the Corpus with any changes. If loop is true, it runs
// forever.
func (gr *GitHubRepo) sync(ctx context.Context, tokenSource oauth2.TokenSource, filter *GitHubSyncFilter, loop bool) error {
	p := gr.newPoller(tokenSource, filter)
	if p.c.reactionScanInterval > 0 && loop && p.filter().Reactions {
		go p.reactionScanLoop(ctx)
	}

	activityCh := gr.github.c.activityChan("github:" + gr.id.String())
	var expectChanges bool // got webhook update, but haven't seen new data yet
	var sleepDelay time.Duration
	for {
		prevLastUpdate := p.lastUpdate
		err := p.sync(ctx, expectChanges)
		if err == context.Canceled || !loop {
			return err
		}
		sawChanges := !p.lastUpdate.Equal(prevLastUpdate)
		if sawChanges {
			expectChanges = false
		}
		// If we got woken up by a webhook, sometimes
		// immediately polling GitHub for the data results in
		// a cache hit saying nothing's changed. Don't believe
		// it. Polling quickly with exponential backoff until
		// we see what we're expecting.
		if expectChanges {
			if sleepDelay == 0 {
				sleepDelay = 1 * time.Second
			} else {
				sleepDelay *= 2
				if sleepDelay > 15*time.Minute {
					sleepDelay = 15 * time.Minute
				}
			}
			p.logf("expect changes; re-polling in %v", sleepDelay)
		} else {
			sleepDelay = 15 * time.Minute
		}
		p.logf("sync = %v; sleeping", err)
		timer := time.NewTimer(sleepDelay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-activityCh:
			timer.Stop()
			expectChanges = true
			sleepDelay = 0
		case <-timer.C:
		}
	}
}

type httpClient interface {
	Do(req *http.Request) (*http.Response, error)
}

// A githubRepoPoller updates the Corpus (gr.c) to have the latest
// version of the GitHub repo rp, using the GitHub client ghc.
type githubRepoPoller struct {
	c             *Corpus // shortcut for gr.github.c
	gr            *GitHubRepo
	tokenSource   oauth2.TokenSource
	syncFilter    *GitHubSyncFilter // nil means default
	lastUpdate    time.Time         // modified by sync
	githubCaching *github.Client
	githubDirect  *github.Client // not caching
	client        httpClient     // the client used to poll github

	// Reaction scanning state. These are transient per-sync-cycle maps
	// populated during syncIssues/syncComments to detect reaction changes
	// opportunistically from REST responses.
	staleReactionIssues map[int32]bool // issue numbers needing reaction detail fetch
}

// filter returns the effective sync filter, defaulting if nil.
func (p *githubRepoPoller) filter() *GitHubSyncFilter {
	if p.syncFilter != nil {
		return p.syncFilter
	}
	return DefaultGitHubSyncFilter()
}

func (p *githubRepoPoller) Owner() string { return p.gr.id.Owner }
func (p *githubRepoPoller) Repo() string  { return p.gr.id.Repo }

func (p *githubRepoPoller) logf(format string, args ...any) {
	p.c.logf("sync github "+p.gr.id.String()+": "+format, args...)
}

func (p *githubRepoPoller) sync(ctx context.Context, expectChanges bool) error {
	if f := p.c.SyncStatusFunc; f != nil {
		f(p.Owner(), p.Repo(), true)
		defer f(p.Owner(), p.Repo(), false)
	}
	p.logf("Beginning sync.")
	f := p.filter()
	if f.Issues {
		p.staleReactionIssues = make(map[int32]bool) // reset per cycle
		if err := p.syncIssues(ctx, expectChanges); err != nil {
			return err
		}
	}
	if f.Comments {
		if err := p.syncComments(ctx); err != nil {
			return err
		}
	}
	if f.Events {
		if err := p.syncEvents(ctx); err != nil {
			return err
		}
	}
	if f.Reviews {
		if err := p.syncReviews(ctx); err != nil {
			return err
		}
	}
	if f.ReviewComments {
		if err := p.syncReviewComments(ctx); err != nil {
			return err
		}
	}
	if f.PRDetails {
		if err := p.syncPullRequests(ctx); err != nil {
			return err
		}
	}
	if f.Reactions {
		if err := p.syncReactions(ctx); err != nil {
			return err
		}
	}
	if f.Actions {
		if err := p.syncActions(ctx); err != nil {
			return err
		}
	}
	return nil
}

// syncPullRequests fetches PR-specific details (merge info, head/base branches)
// for pull requests that need updating. It uses the Pulls API which provides
// data not available from the Issues API.
func (p *githubRepoPoller) syncPullRequests(ctx context.Context) error {
	nums := p.issueNumbersWithStalePRDetails()
	if len(nums) == 0 {
		return nil
	}
	p.logf("syncing PR details for %d pull requests", len(nums))
	for i, num := range nums {
		p.logf("PR details: %d/%d (PR #%d)", i+1, len(nums), num)
		if err := p.syncPullRequestDetails(ctx, num); err != nil {
			return err
		}
	}
	return nil
}

func (p *githubRepoPoller) issueNumbersWithStalePRDetails() (issueNums []int32) {
	p.c.mu.RLock()
	defer p.c.mu.RUnlock()
	for n, gi := range p.gr.issues {
		if gi.NotExist {
			continue
		}
		if gi.IsPullRequest() && !gi.prDetailsSyncedAsOf.After(gi.Updated) {
			issueNums = append(issueNums, n)
		}
	}
	slices.Sort(issueNums)
	return issueNums
}

func (p *githubRepoPoller) syncPullRequestDetails(ctx context.Context, issueNum int32) error {
	pr, resp, err := p.githubDirect.PullRequests.Get(ctx, p.Owner(), p.Repo(), int(issueNum))
	if isIssueGoneError(err) {
		p.logf("PR %d is gone (404/410/301), marking as NotExist", issueNum)
		p.c.addMutation(&maintpb.Mutation{
			GithubIssue: &maintpb.GithubIssueMutation{
				Owner:    p.Owner(),
				Repo:     p.Repo(),
				Number:   issueNum,
				NotExist: true,
			},
		})
		return nil
	}
	if err != nil {
		return fmt.Errorf("fetching PR %d: %w", issueNum, err)
	}

	serverDate, err := http.ParseTime(resp.Header.Get("Date"))
	if err != nil {
		serverDate = time.Now().UTC()
	}

	p.c.mu.RLock()
	gi := p.gr.issues[issueNum]
	p.c.mu.RUnlock()
	if gi == nil || !gi.IsPullRequest() {
		return nil
	}

	mut := &maintpb.GithubIssueMutation{
		Owner:       p.Owner(),
		Repo:        p.Repo(),
		Number:      issueNum,
		PullRequest: true,
	}

	var changed bool

	// Merged status.
	merged := pr.GetMerged()
	if gi.PullRequest.Merged != merged {
		mut.Merged = &maintpb.BoolChange{Val: merged}
		changed = true
	}

	// Draft status.
	draft := pr.GetDraft()
	if gi.PullRequest.Draft != draft {
		mut.Draft = &maintpb.BoolChange{Val: draft}
		changed = true
	}

	// Merge commit SHA.
	if sha := pr.GetMergeCommitSHA(); sha != "" && GitHash(sha) != gi.PullRequest.MergeCommitSHA {
		mut.MergeCommitHash = sha
		changed = true
	}

	// Merged by.
	if mb := pr.MergedBy; mb != nil {
		if gi.PullRequest.MergedBy == nil || gi.PullRequest.MergedBy.ID != mb.GetID() {
			mut.MergedBy = &maintpb.GithubUser{
				Id:    mb.GetID(),
				Login: mb.GetLogin(),
			}
			changed = true
		}
	}

	// Head branch.
	if h := pr.Head; h != nil {
		newHead := prBranchFromAPI(h)
		if newHead != gi.PullRequest.Head {
			mut.Head = newHead.proto()
			changed = true
		}
	}

	// Base branch.
	if b := pr.Base; b != nil {
		newBase := prBranchFromAPI(b)
		if newBase != gi.PullRequest.Base {
			mut.Base = newBase.proto()
			changed = true
		}
	}

	mut.PrDetailStatus = &maintpb.GithubIssueSyncStatus{
		ServerDate: timestamppb.New(serverDate),
	}

	if changed {
		p.c.addMutation(&maintpb.Mutation{GithubIssue: mut})
	} else {
		// Even with no data changes, record that we checked.
		p.c.addMutation(&maintpb.Mutation{GithubIssue: &maintpb.GithubIssueMutation{
			Owner:       p.Owner(),
			Repo:        p.Repo(),
			Number:      issueNum,
			PullRequest: true,
			PrDetailStatus: &maintpb.GithubIssueSyncStatus{
				ServerDate: timestamppb.New(serverDate),
			},
		}})
	}
	return nil
}

func prBranchFromAPI(b *github.PullRequestBranch) GitHubPullRequestBranch {
	br := GitHubPullRequestBranch{
		Ref:  b.GetRef(),
		Hash: GitHash(b.GetSHA()),
	}
	if r := b.Repo; r != nil {
		if owner := r.Owner; owner != nil {
			br.Owner = owner.GetLogin()
		}
		br.Repo = r.GetName()
	}
	return br
}

func (b GitHubPullRequestBranch) proto() *maintpb.GithubPullRequestBranch {
	return &maintpb.GithubPullRequestBranch{
		Ref:   b.Ref,
		Hash:  string(b.Hash),
		Owner: b.Owner,
		Repo:  b.Repo,
	}
}

// processGithubActionsMutation updates the corpus with Actions data.
func (c *Corpus) processGithubActionsMutation(m *maintpb.GithubActionsMutation) {
	if c == nil {
		panic("nil corpus")
	}
	c.initGithub()
	gr := c.github.getOrCreateRepo(m.Owner, m.Repo)
	if gr == nil {
		c.logf("bogus Owner/Repo %q/%q in actions mutation", m.Owner, m.Repo)
		return
	}

	if rm := m.Run; rm != nil {
		if gr.workflowRuns == nil {
			gr.workflowRuns = make(map[int64]*GitHubWorkflowRun)
		}
		run, ok := gr.workflowRuns[rm.Id]
		if !ok {
			run = &GitHubWorkflowRun{ID: rm.Id}
			gr.workflowRuns[rm.Id] = run
		}
		if rm.Name != "" {
			run.Name = rm.Name
		}
		if rm.HeadBranch != "" {
			run.HeadBranch = rm.HeadBranch
		}
		if rm.HeadHash != "" {
			run.HeadSHA = GitHash(rm.HeadHash)
		}
		if rm.Event != "" {
			run.Event = rm.Event
		}
		if rm.Status != "" {
			run.Status = rm.Status
		}
		if rm.Conclusion != "" {
			run.Conclusion = rm.Conclusion
		}
		if rm.WorkflowId != 0 {
			run.WorkflowID = rm.WorkflowId
		}
		if rm.RunNumber != 0 {
			run.RunNumber = rm.RunNumber
		}
		if rm.RunAttempt != 0 {
			run.RunAttempt = rm.RunAttempt
		}
		if rm.Created != nil {
			run.Created = rm.Created.AsTime()
		}
		if rm.Updated != nil {
			run.Updated = rm.Updated.AsTime()
		}
		if rm.RunStarted != nil {
			run.RunStarted = rm.RunStarted.AsTime()
		}
		if rm.ActorId != 0 {
			run.ActorID = rm.ActorId
		}
		if rm.Url != "" {
			run.HTMLURL = rm.Url
		}
		if len(rm.PullRequestNumbers) > 0 {
			run.PRNumbers = make([]int32, len(rm.PullRequestNumbers))
			for i, n := range rm.PullRequestNumbers {
				run.PRNumbers[i] = int32(n)
			}
		}
	}

	if jm := m.Job; jm != nil {
		run := gr.workflowRuns[jm.RunId]
		if run == nil {
			// Job arrived before its run; create a placeholder.
			if gr.workflowRuns == nil {
				gr.workflowRuns = make(map[int64]*GitHubWorkflowRun)
			}
			run = &GitHubWorkflowRun{ID: jm.RunId}
			gr.workflowRuns[jm.RunId] = run
		}
		if run.Jobs == nil {
			run.Jobs = make(map[int64]*GitHubWorkflowJob)
		}
		job, ok := run.Jobs[jm.Id]
		if !ok {
			job = &GitHubWorkflowJob{ID: jm.Id, RunID: jm.RunId}
			run.Jobs[jm.Id] = job
			gr.numWorkflowJobs++
		}
		if jm.Name != "" {
			job.Name = jm.Name
		}
		if jm.Status != "" {
			job.Status = jm.Status
		}
		if jm.Conclusion != "" {
			job.Conclusion = jm.Conclusion
		}
		if jm.Started != nil {
			job.Started = jm.Started.AsTime()
		}
		if jm.Completed != nil {
			job.Completed = jm.Completed.AsTime()
		}
		if jm.RunnerName != "" {
			job.RunnerName = jm.RunnerName
		}
		if len(jm.Labels) > 0 {
			job.Labels = jm.Labels
		}
		if len(jm.Step) > 0 {
			job.Steps = make([]*GitHubWorkflowStep, len(jm.Step))
			for i, sm := range jm.Step {
				job.Steps[i] = &GitHubWorkflowStep{
					Name:       sm.Name,
					Status:     sm.Status,
					Conclusion: sm.Conclusion,
					Number:     sm.Number,
				}
				if sm.Started != nil {
					job.Steps[i].Started = sm.Started.AsTime()
				}
				if sm.Completed != nil {
					job.Steps[i].Completed = sm.Completed.AsTime()
				}
			}
		}
	}
}

// syncActions fetches GitHub Actions workflow runs and jobs.
func (p *githubRepoPoller) syncActions(ctx context.Context) error {
	return p.syncWorkflowRuns(ctx)
}

// maxActionsAge is how far back to sync workflow runs on initial sync.
const maxActionsAge = 6 * 30 * 24 * time.Hour // ~6 months

// Time format constants for Actions sync logging and API queries.
const (
	actionsTimeFormat    = "2006-01-02T15:04"     // minute-precision, for log messages
	actionsAPITimeFormat = "2006-01-02T15:04:05Z" // second-precision UTC, for GitHub API created range queries
)

func (p *githubRepoPoller) syncWorkflowRuns(ctx context.Context) error {
	p.logf("syncing Actions workflow runs")

	f := p.filter()
	if f.ActionsBackfillGaps {
		return p.syncWorkflowRunsBackfillGaps(ctx)
	}

	now := time.Now().UTC()

	// Determine start time: explicit override > corpus max > 6 months ago.
	var since time.Time
	if !f.ActionsSince.IsZero() {
		since = f.ActionsSince
		p.logf("Actions: backfill from %s (--actions-since override, %d runs in corpus)",
			since.Format(actionsTimeFormat), len(p.gr.workflowRuns))
	} else {
		p.c.mu.RLock()
		for _, run := range p.gr.workflowRuns {
			if run.Created.After(since) {
				since = run.Created
			}
		}
		p.c.mu.RUnlock()

		if since.IsZero() {
			since = now.Add(-maxActionsAge)
			p.logf("Actions: initial sync, fetching runs back to %s", since.Format(actionsTimeFormat))
		} else {
			p.logf("Actions: incremental sync from %s (%d runs in corpus)",
				since.Format(actionsTimeFormat), len(p.gr.workflowRuns))
		}
	}

	var totalNew, totalSkipped int

	// Fetch all runs created >= since, narrowing the end time via binary
	// search if the result set exceeds the GitHub API's 1000-result cap.
	// Runs are buffered and inserted oldest-first so the corpus high-water
	// mark (max Created) advances monotonically, making it safe to abort
	// and restart at any point.
	end := now
	for since.Before(end) {
		runs, err := p.fetchWorkflowRunsWindow(ctx, since, end)
		if err != nil {
			return err
		}

		if len(runs) >= 1000 {
			// We hit the API cap — the oldest runs in [since, end) may be
			// missing. Binary-search: shrink end toward since until the
			// window is small enough that we get < 1000 results, meaning
			// we have all runs in [since, newEnd).
			newEnd, err := p.bsearchWorkflowRunsEnd(ctx, since, end)
			if err != nil {
				return err
			}
			// Re-fetch the narrowed window to get the complete set.
			runs, err = p.fetchWorkflowRunsWindow(ctx, since, newEnd)
			if err != nil {
				return err
			}
			end = newEnd
		}

		// Sort oldest-first so mutations are inserted in Created order.
		slices.SortFunc(runs, func(a, b *github.WorkflowRun) int {
			return a.GetCreatedAt().Time.Compare(b.GetCreatedAt().Time)
		})

		windowNew := 0
		for _, run := range runs {
			p.c.mu.RLock()
			existing := p.gr.workflowRuns[run.GetID()]
			p.c.mu.RUnlock()

			if existing != nil && existing.Updated.Equal(run.GetUpdatedAt().Time) {
				totalSkipped++
				continue
			}

			runMut := workflowRunToProto(run)
			p.c.addMutation(&maintpb.Mutation{
				GithubActions: &maintpb.GithubActionsMutation{
					Owner: p.Owner(),
					Repo:  p.Repo(),
					Run:   runMut,
				},
			})

			if err := p.syncWorkflowJobs(ctx, run.GetID()); err != nil {
				return err
			}
			totalNew++
			windowNew++
		}

		p.logf("Actions: %s..%s — %d runs (%d new, %d skipped)",
			since.Format(actionsTimeFormat), end.Format(actionsTimeFormat),
			len(runs), windowNew, len(runs)-windowNew)

		// Advance past this window for the next iteration.
		since = end
		end = now
	}

	p.logf("Actions: done. %d new runs synced, %d unchanged", totalNew, totalSkipped)
	return nil
}

// fetchWorkflowRunsWindow fetches all workflow runs with Created in [start, end),
// paginating through all available pages. The GitHub API returns results newest-first
// and caps at 1000 results (10 pages of 100). Returns up to 1000 runs.
func (p *githubRepoPoller) fetchWorkflowRunsWindow(ctx context.Context, start, end time.Time) ([]*github.WorkflowRun, error) {
	created := start.Format(actionsAPITimeFormat) + ".." + end.Format(actionsAPITimeFormat)
	opts := &github.ListWorkflowRunsOptions{
		Created:     created,
		ListOptions: github.ListOptions{PerPage: 100},
	}

	var all []*github.WorkflowRun
	for {
		runs, resp, err := retryGitHubAPI(ctx, p.logf, "listing workflow runs", func() (*github.WorkflowRuns, *github.Response, error) {
			return p.githubDirect.Actions.ListRepositoryWorkflowRuns(ctx, p.Owner(), p.Repo(), opts)
		})
		if err != nil {
			return nil, fmt.Errorf("listing workflow runs: %w", err)
		}
		all = append(all, runs.WorkflowRuns...)
		if resp.NextPage == 0 {
			break
		}
		opts.Page = resp.NextPage
	}
	return all, nil
}

// bsearchWorkflowRunsEnd binary-searches for the largest end time in [start, outerEnd)
// such that the number of workflow runs in [start, end) is under 1000 (the API cap).
// This ensures we get a complete result set that overlaps with the corpus.
func (p *githubRepoPoller) bsearchWorkflowRunsEnd(ctx context.Context, start, outerEnd time.Time) (time.Time, error) {
	lo := start
	hi := outerEnd
	best := start.Add(time.Hour) // minimum window: 1 hour
	if best.After(outerEnd) {
		best = outerEnd
	}

	for hi.Sub(lo) > time.Minute {
		mid := lo.Add(hi.Sub(lo) / 2)
		count, err := p.countWorkflowRuns(ctx, start, mid)
		if err != nil {
			return time.Time{}, err
		}
		p.logf("Actions: bsearch %s..%s: %d runs",
			start.Format(actionsTimeFormat), mid.Format(actionsTimeFormat), count)
		if count < 1000 {
			best = mid
			lo = mid
		} else {
			hi = mid
		}
	}
	return best, nil
}

// countWorkflowRuns returns the total number of workflow runs in [start, end)
// using a single API call with PerPage=1 to read TotalCount.
func (p *githubRepoPoller) countWorkflowRuns(ctx context.Context, start, end time.Time) (int, error) {
	created := start.Format(actionsAPITimeFormat) + ".." + end.Format(actionsAPITimeFormat)
	runs, _, err := retryGitHubAPI(ctx, p.logf, "counting workflow runs", func() (*github.WorkflowRuns, *github.Response, error) {
		return p.githubDirect.Actions.ListRepositoryWorkflowRuns(ctx, p.Owner(), p.Repo(), &github.ListWorkflowRunsOptions{
			Created:     created,
			ListOptions: github.ListOptions{PerPage: 1},
		})
	})
	if err != nil {
		return 0, err
	}
	return runs.GetTotalCount(), nil
}

// retryGitHubAPI retries fn on transient errors (5xx, network) with
// exponential backoff: 1s, 2s, 4s, 8s, 16s, 32s.
// Returns the last error if all retries fail.
func retryGitHubAPI[T any](ctx context.Context, logf func(string, ...any), desc string, fn func() (T, *github.Response, error)) (T, *github.Response, error) {
	const maxAttempts = 7 // 1 initial + 6 retries (up to 32s backoff)
	var zero T
	for attempt := range maxAttempts {
		result, resp, err := fn()
		if err == nil {
			return result, resp, nil
		}
		if ctx.Err() != nil {
			return zero, nil, ctx.Err()
		}
		// Retry on 5xx or network errors, not on 4xx.
		if resp != nil && resp.StatusCode >= 400 && resp.StatusCode < 500 {
			return zero, resp, err
		}
		if attempt < maxAttempts-1 {
			delay := time.Duration(1<<attempt) * time.Second // 1s, 2s, 4s, 8s, 16s, 32s
			logf("%s: transient error (attempt %d/%d): %v; retrying in %v", desc, attempt+1, maxAttempts, err, delay)
			select {
			case <-time.After(delay):
			case <-ctx.Done():
				return zero, nil, ctx.Err()
			}
			continue
		}
		return zero, resp, err
	}
	return zero, nil, fmt.Errorf("unreachable")
}

// syncWorkflowRunsBackfillGaps finds the largest time gaps in the corpus
// and fills them first, repeating until all gaps are under 1 hour or
// no new data is found in any gap over 1 hour.
func (p *githubRepoPoller) syncWorkflowRunsBackfillGaps(ctx context.Context) error {
	f := p.filter()
	if f.ActionsSince.IsZero() {
		return fmt.Errorf("ActionsBackfillGaps requires ActionsSince to be set")
	}

	oldest := f.ActionsSince
	now := time.Now().UTC()

	for round := 1; ; round++ {
		// Collect all known run Created times from the corpus.
		p.c.mu.RLock()
		times := make([]time.Time, 0, len(p.gr.workflowRuns)+2)
		times = append(times, oldest) // synthetic: left boundary
		times = append(times, now)    // synthetic: right boundary
		for _, run := range p.gr.workflowRuns {
			if !run.Created.IsZero() {
				times = append(times, run.Created)
			}
		}
		corpusSize := len(p.gr.workflowRuns)
		p.c.mu.RUnlock()

		sort.Slice(times, func(i, j int) bool { return times[i].Before(times[j]) })

		// Compute gaps between consecutive points, keep those > 1 hour.
		type gap struct {
			start, end time.Time
			dur        time.Duration
		}
		var gaps []gap
		for i := 1; i < len(times); i++ {
			d := times[i].Sub(times[i-1])
			if d > time.Hour {
				gaps = append(gaps, gap{times[i-1], times[i], d})
			}
		}

		if len(gaps) == 0 {
			p.logf("Actions backfill: round %d — no gaps > 1h remain (%d runs in corpus)", round, corpusSize)
			return nil
		}

		// Sort gaps by duration, largest first.
		sort.Slice(gaps, func(i, j int) bool { return gaps[i].dur > gaps[j].dur })

		p.logf("Actions backfill: round %d — %d gaps > 1h, largest: %s (%s to %s), %d runs in corpus",
			round, len(gaps), gaps[0].dur.Round(time.Minute), gaps[0].start.Format(actionsTimeFormat), gaps[0].end.Format(actionsTimeFormat), corpusSize)

		// Attack the largest gap using daily windows from the start.
		g := gaps[0]
		gapNew, err := p.backfillGap(ctx, g.start, g.end)
		if err != nil {
			return err
		}

		if gapNew == 0 {
			// No new data in the largest gap. Check other gaps.
			anyNew := false
			for _, g2 := range gaps[1:] {
				n2, err := p.backfillGap(ctx, g2.start, g2.end)
				if err != nil {
					return err
				}
				if n2 > 0 {
					anyNew = true
					p.logf("Actions backfill: gap %s..%s: %d new",
						g2.start.Format(actionsTimeFormat), g2.end.Format(actionsTimeFormat), n2)
					break
				}
			}
			if !anyNew {
				p.logf("Actions backfill: no new data in any gap > 1h; done (%d runs in corpus)", corpusSize)
				return nil
			}
		}
	}
}

// backfillGap probes a time range for runs, then walks it with daily windows.
// Returns the number of new runs found. Skips the gap entirely if the API
// reports 0 total runs in the range.
func (p *githubRepoPoller) backfillGap(ctx context.Context, start, end time.Time) (int, error) {
	// Probe: single API call to check if there's anything in this range.
	created := start.Format(actionsAPITimeFormat) + ".." + end.Format(actionsAPITimeFormat)
	probe, _, err := retryGitHubAPI(ctx, p.logf, "probing gap", func() (*github.WorkflowRuns, *github.Response, error) {
		return p.githubDirect.Actions.ListRepositoryWorkflowRuns(ctx, p.Owner(), p.Repo(), &github.ListWorkflowRunsOptions{
			Created:     created,
			ListOptions: github.ListOptions{PerPage: 1},
		})
	})
	if err != nil {
		return 0, err
	}
	if probe.GetTotalCount() == 0 {
		p.logf("Actions backfill: gap %s..%s (%s): empty, skipping",
			start.Format(actionsTimeFormat), end.Format(actionsTimeFormat),
			end.Sub(start).Round(time.Minute))
		return 0, nil
	}
	p.logf("Actions backfill: gap %s..%s (%s): ~%d runs, walking daily",
		start.Format(actionsTimeFormat), end.Format(actionsTimeFormat),
		end.Sub(start).Round(time.Minute), probe.GetTotalCount())

	var totalNew, totalSkipped int
	ws := start
	for ws.Before(end) {
		we := ws.Add(24 * time.Hour)
		if we.After(end) {
			we = end
		}
		_, _, err := p.syncWorkflowRunsWindow(ctx, ws, we, &totalNew, &totalSkipped)
		if err != nil {
			return totalNew, err
		}
		ws = we
	}

	p.logf("Actions backfill: gap %s..%s: %d new, %d skipped",
		start.Format(actionsTimeFormat), end.Format(actionsTimeFormat),
		totalNew, totalSkipped)
	return totalNew, nil
}

// syncWorkflowRunsWindow fetches all workflow runs in [start, end) and returns
// the count of new runs, total runs seen, and any error.
// Used by backfillGap which walks daily windows.
func (p *githubRepoPoller) syncWorkflowRunsWindow(ctx context.Context, start, end time.Time, totalNew, totalSkipped *int) (windowNew, windowTotal int, _ error) {
	runs, err := p.fetchWorkflowRunsWindow(ctx, start, end)
	if err != nil {
		return 0, 0, err
	}

	// Sort oldest-first for consistent mutation ordering.
	slices.SortFunc(runs, func(a, b *github.WorkflowRun) int {
		return a.GetCreatedAt().Time.Compare(b.GetCreatedAt().Time)
	})

	for _, run := range runs {
		windowTotal++

		p.c.mu.RLock()
		existing := p.gr.workflowRuns[run.GetID()]
		p.c.mu.RUnlock()

		if existing != nil && existing.Updated.Equal(run.GetUpdatedAt().Time) {
			*totalSkipped++
			continue
		}

		runMut := workflowRunToProto(run)
		p.c.addMutation(&maintpb.Mutation{
			GithubActions: &maintpb.GithubActionsMutation{
				Owner: p.Owner(),
				Repo:  p.Repo(),
				Run:   runMut,
			},
		})

		if err := p.syncWorkflowJobs(ctx, run.GetID()); err != nil {
			return windowNew, windowTotal, err
		}
		*totalNew++
		windowNew++
	}

	p.logf("Actions: %s..%s — %d runs (%d new, %d skipped)",
		start.Format(actionsTimeFormat), end.Format(actionsTimeFormat),
		windowTotal, windowNew, windowTotal-windowNew)

	return windowNew, windowTotal, nil
}

func (p *githubRepoPoller) syncWorkflowJobs(ctx context.Context, runID int64) error {
	opts := &github.ListWorkflowJobsOptions{
		Filter:      "latest",
		ListOptions: github.ListOptions{PerPage: 100},
	}
	for {
		jobs, jobsResp, err := retryGitHubAPI(ctx, p.logf, fmt.Sprintf("listing jobs for run %d", runID), func() (*github.Jobs, *github.Response, error) {
			return p.githubDirect.Actions.ListWorkflowJobs(ctx, p.Owner(), p.Repo(), runID, opts)
		})
		if err != nil {
			return fmt.Errorf("listing workflow jobs for run %d: %w", runID, err)
		}
		for _, job := range jobs.Jobs {
			jobMut := workflowJobToProto(job)
			p.c.addMutation(&maintpb.Mutation{
				GithubActions: &maintpb.GithubActionsMutation{
					Owner: p.Owner(),
					Repo:  p.Repo(),
					Job:   jobMut,
				},
			})
		}
		if jobsResp.NextPage == 0 {
			break
		}
		opts.Page = jobsResp.NextPage
	}
	return nil
}

func workflowRunToProto(run *github.WorkflowRun) *maintpb.GithubWorkflowRun {
	m := &maintpb.GithubWorkflowRun{
		Id:         run.GetID(),
		Name:       run.GetName(),
		HeadBranch: run.GetHeadBranch(),
		HeadHash:   run.GetHeadSHA(),
		Event:      run.GetEvent(),
		Status:     run.GetStatus(),
		Conclusion: run.GetConclusion(),
		WorkflowId: run.GetWorkflowID(),
		RunNumber:  int64(run.GetRunNumber()),
		RunAttempt: int64(run.GetRunAttempt()),
		Url:        run.GetHTMLURL(),
	}
	if run.Actor != nil {
		m.ActorId = run.Actor.GetID()
	}
	if t := run.GetCreatedAt(); !t.Time.IsZero() {
		m.Created = timestamppb.New(t.Time)
	}
	if t := run.GetUpdatedAt(); !t.Time.IsZero() {
		m.Updated = timestamppb.New(t.Time)
	}
	if t := run.GetRunStartedAt(); !t.Time.IsZero() {
		m.RunStarted = timestamppb.New(t.Time)
	}
	for _, pr := range run.PullRequests {
		if pr.Number != nil {
			m.PullRequestNumbers = append(m.PullRequestNumbers, int64(*pr.Number))
		}
	}
	return m
}

func workflowJobToProto(job *github.WorkflowJob) *maintpb.GithubWorkflowJob {
	m := &maintpb.GithubWorkflowJob{
		Id:         job.GetID(),
		RunId:      job.GetRunID(),
		Name:       job.GetName(),
		Status:     job.GetStatus(),
		Conclusion: job.GetConclusion(),
		RunnerName: job.GetRunnerName(),
		Labels:     job.Labels,
	}
	if t := job.StartedAt; t != nil {
		m.Started = timestamppb.New(t.Time)
	}
	if t := job.CompletedAt; t != nil {
		m.Completed = timestamppb.New(t.Time)
	}
	for _, step := range job.Steps {
		sm := &maintpb.GithubWorkflowStep{
			Name:       step.GetName(),
			Status:     step.GetStatus(),
			Conclusion: step.GetConclusion(),
			Number:     int64(step.GetNumber()),
		}
		if t := step.StartedAt; t != nil {
			sm.Started = timestamppb.New(t.Time)
		}
		if t := step.CompletedAt; t != nil {
			sm.Completed = timestamppb.New(t.Time)
		}
		m.Step = append(m.Step, sm)
	}
	return m
}

func (p *githubRepoPoller) syncMilestones(ctx context.Context) error {
	var mut *maintpb.GithubMutation // lazy init
	var changes int
	err := p.foreachItem(ctx, 1, p.getMilestonePage, func(e any) error {
		ms := e.(*github.Milestone)
		id := int64(ms.GetID())
		p.c.mu.RLock()
		diff := p.gr.milestones[id].GenMutationDiff(ms)
		p.c.mu.RUnlock()
		if diff == nil {
			return nil
		}
		if mut == nil {
			mut = &maintpb.GithubMutation{
				Owner: p.Owner(),
				Repo:  p.Repo(),
			}
		}
		mut.Milestones = append(mut.Milestones, diff)
		changes++
		return nil
	})
	if err != nil {
		return err
	}
	p.logf("%d milestone changes.", changes)
	if changes == 0 {
		return nil
	}
	p.c.addMutation(&maintpb.Mutation{Github: mut})
	return nil
}

func (p *githubRepoPoller) syncLabels(ctx context.Context) error {
	var mut *maintpb.GithubMutation // lazy init
	var changes int
	err := p.foreachItem(ctx, 1, p.getLabelPage, func(e any) error {
		lb := e.(*github.Label)
		id := int64(lb.GetID())
		p.c.mu.RLock()
		diff := p.gr.labels[id].GenMutationDiff(lb)
		p.c.mu.RUnlock()
		if diff == nil {
			return nil
		}
		if mut == nil {
			mut = &maintpb.GithubMutation{
				Owner: p.Owner(),
				Repo:  p.Repo(),
			}
		}
		mut.Labels = append(mut.Labels, diff)
		changes++
		return nil
	})
	if err != nil {
		return err
	}
	p.logf("%d label changes.", changes)
	if changes == 0 {
		return nil
	}
	p.c.addMutation(&maintpb.Mutation{Github: mut})
	return nil
}

func (p *githubRepoPoller) getMilestonePage(ctx context.Context, page int) ([]any, *github.Response, error) {
	ms, res, err := p.githubCaching.Issues.ListMilestones(ctx, p.Owner(), p.Repo(), &github.MilestoneListOptions{
		State:       "all",
		ListOptions: github.ListOptions{Page: page},
	})
	if err != nil {
		return nil, nil, err
	}
	its := make([]any, len(ms))
	for i, m := range ms {
		its[i] = m
	}
	return its, res, nil
}

func (p *githubRepoPoller) getLabelPage(ctx context.Context, page int) ([]any, *github.Response, error) {
	ls, res, err := p.githubCaching.Issues.ListLabels(ctx, p.Owner(), p.Repo(), &github.ListOptions{
		Page: page,
	})
	if err != nil {
		return nil, nil, err
	}
	its := make([]any, len(ls))
	for i, lb := range ls {
		its[i] = lb
	}
	return its, res, nil
}

// foreachItem walks over all pages of items from getPage and calls fn for each item.
// If the first page's response was cached, fn is never called.
func (p *githubRepoPoller) foreachItem(
	ctx context.Context,
	page int,
	getPage func(ctx context.Context, page int) ([]any, *github.Response, error),
	fn func(any) error) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		items, res, err := getPage(ctx, page)
		if err != nil {
			if canRetry(ctx, err) {
				continue
			}
			return err
		}
		if len(items) == 0 {
			return nil
		}
		fromCache := page == 1 && res.Response.Header.Get(xFromCache) == "1"
		if fromCache {
			p.logf("no new items of type %T", items[0])
			// No need to walk over these again.
			return nil
		}
		// TODO: use res.Rate (sleep until Reset if Limit == 0)
		for _, it := range items {
			if err := fn(it); err != nil {
				return err
			}
		}
		if res.NextPage == 0 {
			return nil
		}
		page = res.NextPage
	}
}

func (p *githubRepoPoller) syncIssues(ctx context.Context, expectChanges bool) error {
	page := 0
	after := ""
	seen := make(map[int64]bool)
	keepGoing := true
	owner, repo := p.gr.id.Owner, p.gr.id.Repo
	for keepGoing {
		ghc := p.githubCaching
		if expectChanges {
			ghc = p.githubDirect
		}
		issues, res, err := ghc.Issues.ListByRepo(ctx, owner, repo, &github.IssueListByRepoOptions{
			State:     "all",
			Sort:      "updated",
			Direction: "desc",
			ListCursorOptions: github.ListCursorOptions{
				After:   after,
				PerPage: 100,
			},
		})
		if err != nil {
			if canRetry(ctx, err) {
				continue
			}
			return err
		}
		// See https://developer.github.com/v3/activity/events/ for X-Poll-Interval:
		if pi := res.Response.Header.Get("X-Poll-Interval"); pi != "" {
			nsec, _ := strconv.Atoi(pi)
			d := time.Duration(nsec) * time.Second
			p.logf("Requested to adjust poll interval to %v", d)
			// TODO: return an error type up that the sync loop can use
			// to adjust its default interval.
			// For now, ignore.
		}
		fromCache := res.Response.Header.Get(xFromCache) == "1"
		if len(issues) == 0 {
			p.logf("issues: reached end.")
			break
		}

		didMilestoneLabelSync := false
		changes := 0
		for _, is := range issues {
			id := int64(is.GetID())
			if seen[id] {
				// If an issue gets updated (and bumped to the top) while we
				// are paging, it's possible the last issue from page N can
				// appear as the first issue on page N+1. Don't process that
				// issue twice.
				// https://github.com/google/go-github/issues/566
				continue
			}
			seen[id] = true

			var mp *maintpb.Mutation
			var diffSummary string
			p.c.mu.RLock()
			{
				gi := p.gr.issues[int32(*is.Number)]
				mp, diffSummary = p.gr.newMutationFromIssue(gi, is)
				// Check if issue-body reaction counts changed.
				if gi != nil && is.Reactions.GetTotalCount() != len(gi.reactions) {
					p.staleReactionIssues[int32(*is.Number)] = true
				}
			}
			p.c.mu.RUnlock()

			if mp == nil {
				continue
			}

			// If there's something new (not a cached response),
			// then check for updated milestones and labels before
			// creating issue mutations below. Doesn't matter
			// much, but helps to have it all loaded.
			if !fromCache && !didMilestoneLabelSync {
				didMilestoneLabelSync = true
				group, ctx := errgroup.WithContext(ctx)
				group.Go(func() error { return p.syncMilestones(ctx) })
				group.Go(func() error { return p.syncLabels(ctx) })
				if err := group.Wait(); err != nil {
					return err
				}
			}

			changes++
			p.logf("changed issue %d [%s]: %s", is.GetNumber(), diffSummary, is.GetTitle())
			p.c.addMutation(mp)
			p.lastUpdate = time.Now()
		}

		if changes == 0 {
			p.logf("no changed issues; cached=%v", fromCache)
			return nil
		}

		p.c.mu.RLock()
		num := len(p.gr.issues)
		p.c.mu.RUnlock()
		p.logf("After page %d: %v issues, %v changes, %v issues in memory", page, len(issues), changes, num)

		page++
		after = res.After
	}

	return nil
}

func (p *githubRepoPoller) issueNumbersWithStaleCommentSync() (issueNums []int32) {
	p.c.mu.RLock()
	defer p.c.mu.RUnlock()

	for n, gi := range p.gr.issues {
		if !gi.commentsSynced() {
			issueNums = append(issueNums, n)
		}
	}
	slices.Sort(issueNums)
	return issueNums
}

func (p *githubRepoPoller) syncComments(ctx context.Context) error {
	for {
		nums := p.issueNumbersWithStaleCommentSync()
		if len(nums) == 0 {
			return nil
		}
		remain := len(nums)
		for _, num := range nums {
			p.logf("comment sync: %d issues remaining; syncing issue %v", remain, num)
			if err := p.syncCommentsOnIssue(ctx, num, false); err != nil {
				p.logf("comment sync on issue %d: %v", num, err)
				return err
			}
			remain--
		}
	}
}

// syncCommentsOnIssue fetches comments on the issue that were updated since
// the last sync. If full, it refetches all of them instead.
func (p *githubRepoPoller) syncCommentsOnIssue(ctx context.Context, issueNum int32, full bool) error {
	p.c.mu.RLock()
	issue := p.gr.issues[issueNum]
	if issue == nil {
		p.c.mu.RUnlock()
		return fmt.Errorf("unknown issue number %v", issueNum)
	}
	since := issue.commentsUpdatedTil
	p.c.mu.RUnlock()
	if full {
		since = time.Time{}
	}

	owner, repo := p.gr.id.Owner, p.gr.id.Repo
	morePages := true // at least try the first. might be empty.
	for morePages {
		opt := &github.IssueListCommentsOptions{
			Direction:   github.String("asc"),
			Sort:        github.String("updated"),
			ListOptions: github.ListOptions{PerPage: 100},
		}
		if !since.IsZero() {
			opt.Since = &since
		}
		ics, res, err := p.githubDirect.Issues.ListComments(ctx, owner, repo, int(issueNum), opt)
		if canRetry(ctx, err) {
			continue
		} else if isIssueGoneError(err) {
			mut := &maintpb.Mutation{
				GithubIssue: &maintpb.GithubIssueMutation{
					Owner:    owner,
					Repo:     repo,
					Number:   issueNum,
					NotExist: true,
				},
			}
			p.logf("issue %d comments are gone, marking as NotExist", issueNum)
			p.c.addMutation(mut)
			return nil
		} else if err != nil {
			return err
		}
		serverDate, err := http.ParseTime(res.Header.Get("Date"))
		if err != nil {
			return fmt.Errorf("invalid server Date response: %v", err)
		}
		serverDate = serverDate.UTC()
		p.logf("Number of comments on issue %d since %v: %v", issueNum, since, len(ics))

		mut := &maintpb.Mutation{
			GithubIssue: &maintpb.GithubIssueMutation{
				Owner:  owner,
				Repo:   repo,
				Number: issueNum,
			},
		}

		p.c.mu.RLock()
		for _, ic := range ics {
			if ic.ID == nil || ic.Body == nil || ic.User == nil || ic.CreatedAt == nil || ic.UpdatedAt == nil {
				// Bogus.
				p.logf("bogus comment: %v", ic)
				continue
			}
			created := timestamppb.New(ic.CreatedAt.Time)
			updated := timestamppb.New(ic.UpdatedAt.Time)
			since = ic.UpdatedAt.Time // for next round

			id := int64(*ic.ID)
			cur := issue.comments[id]

			// Check if reaction counts changed on this comment.
			// Reaction changes don't update the comment's UpdatedAt, so we
			// detect them here by comparing API counts against corpus.
			if cur != nil && ic.Reactions.GetTotalCount() != len(cur.reactions) {
				p.staleReactionIssues[issueNum] = true
			}

			var cmut *maintpb.GithubIssueCommentMutation
			if cur == nil {
				cmut = &maintpb.GithubIssueCommentMutation{
					Id: id,
					User: &maintpb.GithubUser{
						Id:    int64(*ic.User.ID),
						Login: *ic.User.Login,
					},
					Body:    *ic.Body,
					Created: created,
					Updated: updated,
				}
			} else if !cur.Updated.Equal(ic.UpdatedAt.Time) || cur.Body != *ic.Body {
				cmut = &maintpb.GithubIssueCommentMutation{
					Id: id,
				}
				if !cur.Updated.Equal(ic.UpdatedAt.Time) {
					cmut.Updated = updated
				}
				if cur.Body != *ic.Body {
					cmut.Body = *ic.Body
				}
			}
			if cmut != nil {
				mut.GithubIssue.Comment = append(mut.GithubIssue.Comment, cmut)
			}
		}
		p.c.mu.RUnlock()

		if res.NextPage == 0 {
			mut.GithubIssue.CommentStatus = &maintpb.GithubIssueSyncStatus{
				ServerDate: timestamppb.New(serverDate),
			}
			morePages = false
		}

		p.c.addMutation(mut)
	}
	return nil
}

// graphqlRequest performs a GitHub GraphQL API request using the poller's
// authenticated HTTP client.
// graphqlRequest issues a GraphQL query and unmarshals the "data" payload into
// result. It also returns the server's Date header (UTC), which callers use as
// an observation timestamp for data that carries no GitHub change time. The
// returned time is zero if the header is missing or unparseable.
func (p *githubRepoPoller) graphqlRequest(ctx context.Context, query string, variables map[string]any, result any) (serverDate time.Time, err error) {
	body := struct {
		Query     string         `json:"query"`
		Variables map[string]any `json:"variables,omitempty"`
	}{query, variables}
	bodyJSON, err := json.Marshal(body)
	if err != nil {
		return time.Time{}, err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", "https://api.github.com/graphql", bytes.NewReader(bodyJSON))
	if err != nil {
		return time.Time{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := p.client.Do(req)
	if err != nil {
		return time.Time{}, err
	}
	defer resp.Body.Close()
	if d, err := http.ParseTime(resp.Header.Get("Date")); err == nil {
		serverDate = d.UTC()
	}
	if resp.StatusCode != 200 {
		respBody, _ := io.ReadAll(resp.Body)
		return serverDate, fmt.Errorf("graphql: HTTP %d: %s", resp.StatusCode, respBody)
	}
	var gqlResp struct {
		Data   json.RawMessage `json:"data"`
		Errors []struct {
			Message string `json:"message"`
		} `json:"errors"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&gqlResp); err != nil {
		return serverDate, fmt.Errorf("graphql: decoding response: %w", err)
	}
	if len(gqlResp.Errors) > 0 && len(gqlResp.Data) == 0 {
		return serverDate, fmt.Errorf("graphql: %s", gqlResp.Errors[0].Message)
	}
	if len(gqlResp.Data) == 0 {
		return serverDate, fmt.Errorf("graphql: no data in response")
	}
	return serverDate, json.Unmarshal(gqlResp.Data, result)
}

// reactionScanBatchSize is how many issues to check per GraphQL request
// when scanning for reaction count changes. Each issue includes up to 100
// comments with reaction counts, so we keep this moderate to stay within
// GitHub's GraphQL complexity limits.
const reactionScanBatchSize = 10

// minReactionScanInterval is the minimum time to complete a full reaction
// scan across all issues. The scan paces itself to take at least this long.
const minReactionScanInterval = 24 * time.Hour

// reactionScanLoop runs in its own goroutine, continuously scanning issues
// for reaction count changes. It paces itself to complete a full pass over
// all issues in >= minReactionScanInterval.
//
// On startup, the scan position is set deterministically based on time of
// day so that restarts don't always re-scan from the beginning.
func (p *githubRepoPoller) reactionScanLoop(ctx context.Context) {
	// Build sorted issue list and pick starting position.
	issues, pos := p.buildReactionScanList()
	if len(issues) == 0 {
		p.logf("reaction scan: no issues, not scanning")
		return
	}

	sleepPerBatch := minReactionScanInterval / time.Duration((len(issues)+reactionScanBatchSize-1)/reactionScanBatchSize)

	p.logf("reaction scan: %d issues, starting at position %d (%.0f%% through day), %v between batches",
		len(issues), pos,
		float64(pos)/float64(len(issues))*100,
		sleepPerBatch.Round(time.Second))

	for {
		// Collect a batch of issue numbers.
		batch := make([]int32, 0, reactionScanBatchSize)
		for len(batch) < reactionScanBatchSize && len(batch) < len(issues) {
			batch = append(batch, issues[pos])
			pos = (pos + 1) % len(issues)
		}

		staleNums, err := p.checkReactionCountsBatch(ctx, batch)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			p.logf("reaction scan: error checking batch: %v", err)
			// Back off on error.
			select {
			case <-time.After(time.Minute):
			case <-ctx.Done():
				return
			}
			continue
		}

		for _, num := range staleNums {
			if err := p.syncReactionsOnIssue(ctx, num); err != nil {
				if ctx.Err() != nil {
					return
				}
				p.logf("reaction scan: error syncing issue %d: %v", num, err)
			}
		}

		if len(staleNums) > 0 {
			p.logf("reaction scan: batch at pos %d/%d, %d stale",
				pos, len(issues), len(staleNums))
		}

		// Wrap-around: rebuild the issue list to pick up new issues.
		if pos == 0 {
			p.logf("reaction scan: completed full pass, rebuilding issue list")
			issues, _ = p.buildReactionScanList()
			if len(issues) == 0 {
				p.logf("reaction scan: no issues, stopping")
				return
			}
			sleepPerBatch = minReactionScanInterval / time.Duration((len(issues)+reactionScanBatchSize-1)/reactionScanBatchSize)
		}

		select {
		case <-time.After(sleepPerBatch):
		case <-ctx.Done():
			return
		}
	}
}

// buildReactionScanList returns all non-deleted issue numbers sorted by
// Created time, and a starting position based on time of day.
func (p *githubRepoPoller) buildReactionScanList() (issues []int32, startPos int) {
	type issueTime struct {
		num     int32
		created time.Time
	}
	p.c.mu.RLock()
	its := make([]issueTime, 0, len(p.gr.issues))
	for num, gi := range p.gr.issues {
		if gi.NotExist {
			continue
		}
		its = append(its, issueTime{num, gi.Created})
	}
	p.c.mu.RUnlock()

	slices.SortFunc(its, func(a, b issueTime) int {
		return a.created.Compare(b.created)
	})

	issues = make([]int32, len(its))
	for i, it := range its {
		issues[i] = it.num
	}

	if len(issues) > 0 {
		now := time.Now().UTC()
		dayFraction := float64(now.Hour()*3600+now.Minute()*60+now.Second()) / 86400.0
		startPos = int(dayFraction * float64(len(issues)))
		if startPos >= len(issues) {
			startPos = 0
		}
	}
	return issues, startPos
}

// checkReactionCountsBatch queries GitHub's GraphQL API for reaction counts
// on a batch of specific issue numbers. Returns issue numbers where counts
// diverge from the corpus.
func (p *githubRepoPoller) checkReactionCountsBatch(ctx context.Context, issueNums []int32) (staleNums []int32, _ error) {
	if len(issueNums) == 0 {
		return nil, nil
	}

	// Build a dynamic GraphQL query with aliases for each issue number.
	var qb strings.Builder
	qb.WriteString("query($owner: String!, $name: String!) {\n")
	qb.WriteString("  repository(owner: $owner, name: $name) {\n")
	for _, num := range issueNums {
		fmt.Fprintf(&qb, "    i%d: issue(number: %d) {\n", num, num)
		qb.WriteString("      number\n")
		qb.WriteString("      reactions { totalCount }\n")
		qb.WriteString("      comments(first: 100) {\n")
		qb.WriteString("        nodes { databaseId reactions { totalCount } }\n")
		qb.WriteString("      }\n")
		qb.WriteString("    }\n")
	}
	qb.WriteString("  }\n")
	qb.WriteString("}\n")

	vars := map[string]any{
		"owner": p.gr.id.Owner,
		"name":  p.gr.id.Repo,
	}

	// Parse into a map since the aliases are dynamic.
	var result struct {
		Repository map[string]json.RawMessage `json:"repository"`
	}
	if _, err := p.graphqlRequest(ctx, qb.String(), vars, &result); err != nil {
		return nil, fmt.Errorf("reaction count batch check: %w", err)
	}

	type gqlIssue struct {
		Number    int `json:"number"`
		Reactions struct {
			TotalCount int `json:"totalCount"`
		} `json:"reactions"`
		Comments struct {
			Nodes []struct {
				DatabaseId int `json:"databaseId"`
				Reactions  struct {
					TotalCount int `json:"totalCount"`
				} `json:"reactions"`
			} `json:"nodes"`
		} `json:"comments"`
	}

	p.c.mu.RLock()
	defer p.c.mu.RUnlock()

	for _, raw := range result.Repository {
		if string(raw) == "null" {
			continue // deleted/transferred issue
		}
		var issue gqlIssue
		if err := json.Unmarshal(raw, &issue); err != nil {
			continue
		}
		if issue.Number == 0 {
			continue
		}

		num := int32(issue.Number)
		gi := p.gr.issues[num]
		if gi == nil {
			continue
		}

		stale := false

		if issue.Reactions.TotalCount != len(gi.reactions) {
			stale = true
		}
		if gi.reactionsSyncedAsOf.IsZero() {
			if issue.Reactions.TotalCount > 0 || len(gi.reactions) > 0 {
				stale = true
			}
		} else if time.Since(gi.reactionsSyncedAsOf) > 24*time.Hour && len(gi.reactions) > 0 {
			stale = true
		}

		if !stale {
			for _, c := range issue.Comments.Nodes {
				gc := gi.comments[int64(c.DatabaseId)]
				if gc == nil {
					continue
				}
				if c.Reactions.TotalCount != len(gc.reactions) {
					stale = true
					break
				}
			}
		}

		if stale {
			staleNums = append(staleNums, num)
		}
	}

	return staleNums, nil
}

// syncReactions fetches detailed reactions for issues detected as having
// changed reaction counts opportunistically during syncIssues/syncComments.
// The background reaction scan (reactionScanLoop) handles the full scan
// independently.
func (p *githubRepoPoller) syncReactions(ctx context.Context) error {
	if len(p.staleReactionIssues) == 0 {
		return nil
	}

	issueNums := make([]int32, 0, len(p.staleReactionIssues))
	for n, needsSync := range p.staleReactionIssues {
		if needsSync {
			issueNums = append(issueNums, n)
		}
	}
	slices.Sort(issueNums)

	for _, num := range issueNums {
		if err := p.syncReactionsOnIssue(ctx, num); err != nil {
			return err
		}
	}
	return nil
}

// syncReactionsOnIssue fetches all reactions on the given issue (body + comments)
// and emits mutations for any changes.
func (p *githubRepoPoller) syncReactionsOnIssue(ctx context.Context, issueNum int32) error {
	owner, repo := p.gr.id.Owner, p.gr.id.Repo
	p.logf("syncing reactions on issue %d", issueNum)

	// Fetch issue-body reactions.
	var allIssueReactions []*github.Reaction
	opt := &github.ListOptions{PerPage: 100}
	for {
		reactions, res, err := p.githubDirect.Reactions.ListIssueReactions(ctx, owner, repo, int(issueNum), &github.ListReactionOptions{ListOptions: *opt})
		if err != nil {
			return fmt.Errorf("listing reactions on issue %d: %w", issueNum, err)
		}
		allIssueReactions = append(allIssueReactions, reactions...)
		if res.NextPage == 0 {
			break
		}
		opt.Page = res.NextPage
	}

	p.c.mu.RLock()
	gi := p.gr.issues[issueNum]
	if gi == nil {
		p.c.mu.RUnlock()
		return nil
	}

	mut := &maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:  owner,
			Repo:   repo,
			Number: issueNum,
		},
	}

	// Diff issue-body reactions.
	seen := make(map[int64]bool)
	for _, r := range allIssueReactions {
		seen[r.GetID()] = true
		if _, ok := gi.reactions[r.GetID()]; !ok {
			mut.GithubIssue.Reaction = append(mut.GithubIssue.Reaction, githubReactionToProto(r))
		}
	}
	for id := range gi.reactions {
		if !seen[id] {
			mut.GithubIssue.RemovedReactionId = append(mut.GithubIssue.RemovedReactionId, id)
		}
	}

	// Fetch and diff comment reactions.
	for cid, gc := range gi.comments {
		var allCommentReactions []*github.Reaction
		copt := &github.ListOptions{PerPage: 100}
		for {
			reactions, res, err := p.githubDirect.Reactions.ListIssueCommentReactions(ctx, owner, repo, cid, &github.ListReactionOptions{ListOptions: *copt})
			if err != nil {
				p.c.mu.RUnlock()
				return fmt.Errorf("listing reactions on comment %d: %w", cid, err)
			}
			allCommentReactions = append(allCommentReactions, reactions...)
			if res.NextPage == 0 {
				break
			}
			copt.Page = res.NextPage
		}

		cseen := make(map[int64]bool)
		var cmut *maintpb.GithubIssueCommentMutation
		for _, r := range allCommentReactions {
			cseen[r.GetID()] = true
			if _, ok := gc.reactions[r.GetID()]; !ok {
				if cmut == nil {
					cmut = &maintpb.GithubIssueCommentMutation{Id: cid}
				}
				cmut.Reaction = append(cmut.Reaction, githubReactionToProto(r))
			}
		}
		for id := range gc.reactions {
			if !cseen[id] {
				if cmut == nil {
					cmut = &maintpb.GithubIssueCommentMutation{Id: cid}
				}
				cmut.RemovedReactionId = append(cmut.RemovedReactionId, id)
			}
		}
		if cmut != nil {
			mut.GithubIssue.Comment = append(mut.GithubIssue.Comment, cmut)
		}
	}
	p.c.mu.RUnlock()

	// Only emit if there are actual changes.
	hasChanges := len(mut.GithubIssue.Reaction) > 0 ||
		len(mut.GithubIssue.RemovedReactionId) > 0 ||
		len(mut.GithubIssue.Comment) > 0
	// Always set reaction_status to record that we synced.
	mut.GithubIssue.ReactionStatus = &maintpb.GithubIssueSyncStatus{
		ServerDate: timestamppb.Now(),
	}
	if hasChanges || gi.reactionsSyncedAsOf.IsZero() {
		p.c.addMutation(mut)
	}
	return nil
}

func githubReactionToProto(r *github.Reaction) *maintpb.GithubReaction {
	gr := &maintpb.GithubReaction{
		Id:      r.GetID(),
		Content: r.GetContent(),
	}
	if r.User != nil {
		gr.UserId = r.User.GetID()
	}
	if r.CreatedAt != nil {
		gr.Created = timestamppb.New(r.CreatedAt.Time)
	}
	return gr
}

func (p *githubRepoPoller) issueNumbersWithStaleEventSync() (issueNums []int32) {
	p.c.mu.RLock()
	defer p.c.mu.RUnlock()

	for n, gi := range p.gr.issues {
		if !gi.eventsSynced() {
			issueNums = append(issueNums, n)
		}
	}
	slices.Sort(issueNums)
	return issueNums
}

func (p *githubRepoPoller) syncEvents(ctx context.Context) error {
	for {
		nums := p.issueNumbersWithStaleEventSync()
		if len(nums) == 0 {
			return nil
		}
		remain := len(nums)
		for _, num := range nums {
			p.logf("event sync: %d issues remaining; syncing issue %v", remain, num)
			if err := p.syncEventsOnIssue(ctx, num, false); err != nil {
				if isIssueGoneError(err) {
					p.logf("issue %d events are gone, marking as NotExist", num)
					p.c.addMutation(&maintpb.Mutation{
						GithubIssue: &maintpb.GithubIssueMutation{
							Owner: p.Owner(), Repo: p.Repo(), Number: num, NotExist: true,
						},
					})
					remain--
					continue
				}
				p.logf("event sync on issue %d: %v", num, err)
				return err
			}
			remain--
		}
	}
}

// syncEventsOnIssue fetches the issue's events. Normally it skips as many
// leading pages as the corpus already has events for, assuming they're the
// same ones. If full, it fetches every page instead, which picks up events
// that assumption missed.
func (p *githubRepoPoller) syncEventsOnIssue(ctx context.Context, issueNum int32, full bool) error {
	const perPage = 100
	p.c.mu.RLock()
	gi := p.gr.issues[issueNum]
	if gi == nil {
		panic(fmt.Sprintf("bogus issue %v", issueNum))
	}
	have := len(gi.events)
	p.c.mu.RUnlock()

	skipPages := have / perPage
	if full {
		skipPages = 0
	}

	mut := &maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:  p.Owner(),
			Repo:   p.Repo(),
			Number: issueNum,
		},
	}

	err := p.foreachItem(ctx,
		1+skipPages,
		func(ctx context.Context, page int) ([]any, *github.Response, error) {
			u := fmt.Sprintf("https://api.github.com/repos/%s/%s/issues/%v/events?per_page=%v&page=%v",
				p.Owner(), p.Repo(), issueNum, perPage, page)
			req, _ := http.NewRequest("GET", u, nil)

			tok, err := p.tokenSource.Token()
			if err != nil {
				return nil, nil, fmt.Errorf("getting token: %v", err)
			}
			req.Header.Set("Authorization", "Bearer "+tok.AccessToken)
			req.Header.Set("User-Agent", "golang-x-build-maintner/1.0")
			ctx, cancel := context.WithTimeout(ctx, time.Minute)
			defer cancel()
			req = req.WithContext(ctx)
			res, err := p.client.Do(req)
			if err != nil {
				log.Printf("Fetching %s: %v", u, err)
				return nil, nil, err
			}
			log.Printf("Fetching %s: %v", u, res.Status)
			ghResp := makeGithubResponse(res)
			if err := github.CheckResponse(res); err != nil {
				log.Printf("Fetching %s: %v: %+v", u, res.Status, res.Header)
				log.Printf("GitHub error %s: %v", u, ghResp)
				return nil, nil, err
			}

			evts, err := parseGithubEvents(res.Body)
			if err != nil {
				return nil, nil, fmt.Errorf("%s: parse github events: %v", u, err)
			}
			is := make([]any, len(evts))
			for i, v := range evts {
				is[i] = v
			}
			serverDate, err := http.ParseTime(res.Header.Get("Date"))
			if err != nil {
				return nil, nil, fmt.Errorf("invalid server Date response: %v", err)
			}
			mut.GithubIssue.EventStatus = &maintpb.GithubIssueSyncStatus{
				ServerDate: timestamppb.New(serverDate.UTC()),
			}

			return is, ghResp, err
		},
		func(v any) error {
			ge := v.(*GitHubIssueEvent)
			p.c.mu.RLock()
			_, ok := gi.events[ge.ID]
			p.c.mu.RUnlock()
			if ok {
				// Already have it. And they're
				// assumed to be immutable, so the
				// copy we already have should be
				// good. Don't add to mutation log.
				return nil
			}
			mut.GithubIssue.Event = append(mut.GithubIssue.Event, ge.Proto())
			return nil
		})
	if err != nil {
		return err
	}
	p.c.addMutation(mut)
	return nil
}

// parseGithubEvents parses the JSON array of GitHub issue events in r.
// It does this the very manual way (using map[string]interface{})
// instead of using nice types because https://golang.org/issue/15314
// isn't implemented yet and also because even if it were implemented,
// this code still wants to preserve any unknown fields to store in
// the "OtherJSON" field for future updates of the code to parse. (If
// GitHub adds new Event types in the future, we want to archive them,
// even if we don't understand them)
func parseGithubEvents(r io.Reader) ([]*GitHubIssueEvent, error) {
	var jevents []map[string]any
	jd := json.NewDecoder(r)
	jd.UseNumber()
	if err := jd.Decode(&jevents); err != nil {
		return nil, err
	}
	var evts []*GitHubIssueEvent
	for _, em := range jevents {
		for k, v := range em {
			if v == nil {
				delete(em, k)
			}
		}
		delete(em, "url")

		e := &GitHubIssueEvent{}

		e.Type, _ = em["event"].(string)
		delete(em, "event")

		e.ID = jint64(em["id"])
		delete(em, "id")

		// TODO: store these two more compactly:
		e.CommitID, _ = em["commit_id"].(string) // "5383ecf5a0824649ffcc0349f00f0317575753d0"
		delete(em, "commit_id")
		e.CommitURL, _ = em["commit_url"].(string) // "https://api.github.com/repos/bradfitz/go-issue-mirror/commits/5383ecf5a0824649ffcc0349f00f0317575753d0"
		delete(em, "commit_url")

		getUser := func(field string, gup **GitHubUser) {
			am, ok := em[field].(map[string]any)
			if !ok {
				return
			}
			delete(em, field)
			gu := &GitHubUser{ID: jint64(am["id"])}
			gu.Login, _ = am["login"].(string)
			*gup = gu
		}

		getUser("actor", &e.Actor)
		getUser("assignee", &e.Assignee)
		getUser("assigner", &e.Assigner)
		getUser("requested_reviewer", &e.Reviewer)
		getUser("review_requester", &e.ReviewRequester)

		if lm, ok := em["label"].(map[string]any); ok {
			delete(em, "label")
			e.Label, _ = lm["name"].(string)
		}

		if mm, ok := em["milestone"].(map[string]any); ok {
			delete(em, "milestone")
			e.Milestone, _ = mm["title"].(string)
		}

		if rm, ok := em["rename"].(map[string]any); ok {
			delete(em, "rename")
			e.From, _ = rm["from"].(string)
			e.To, _ = rm["to"].(string)
		}

		if createdStr, ok := em["created_at"].(string); ok {
			delete(em, "created_at")
			var err error
			e.Created, err = time.Parse(time.RFC3339, createdStr)
			if err != nil {
				return nil, err
			}
			e.Created = e.Created.UTC()
		}
		if dr, ok := em["dismissed_review"]; ok {
			delete(em, "dismissed_review")
			drm := dr.(map[string]any)
			dro := &GitHubDismissedReviewEvent{}
			dro.ReviewID = jint64(drm["review_id"])
			if state, ok := drm["state"].(string); ok {
				dro.State = state
			} else {
				log.Printf("got type %T for 'state' field, expected string in %+v", drm["state"], drm)
			}
			dro.DismissalMessage, _ = drm["dismissal_message"].(string)
			e.DismissedReview = dro
		}
		if rt, ok := em["requested_team"]; ok {
			delete(em, "requested_team")
			rtm, ok := rt.(map[string]any)
			if !ok {
				log.Printf("got value %+v for 'requested_team' field, wanted a map with 'id' and 'slug' fields", rt)
			} else {
				t := &GitHubTeam{}
				t.ID = jint64(rtm["id"])
				t.Slug, _ = rtm["slug"].(string)
				e.TeamReviewer = t
			}
		}
		delete(em, "node_id")                  // GitHub API v4 Global Node ID; don't store it.
		delete(em, "lock_reason")              // Not stored.
		delete(em, "performed_via_github_app") // Not stored; e.g. Copilot PR reviewer.

		otherJSON, _ := json.Marshal(em)
		e.OtherJSON = string(otherJSON)
		if e.OtherJSON == "{}" {
			e.OtherJSON = ""
		}
		if e.OtherJSON != "" {
			log.Printf("warning: storing unknown field(s) in GitHub issue event: %s", e.OtherJSON)
		}
		evts = append(evts, e)
	}
	return evts, nil
}

func (p *githubRepoPoller) issueNumbersWithStaleReviewsSync() (issueNums []int32) {
	p.c.mu.RLock()
	defer p.c.mu.RUnlock()

	for n, gi := range p.gr.issues {
		if gi.IsPullRequest() && !gi.reviewsSynced() {
			issueNums = append(issueNums, n)
		}
	}
	slices.Sort(issueNums)
	return issueNums
}

func (p *githubRepoPoller) syncReviews(ctx context.Context) error {
	for {
		nums := p.issueNumbersWithStaleReviewsSync()
		if len(nums) == 0 {
			return nil
		}
		remain := len(nums)
		for _, num := range nums {
			p.logf("reviews sync: %d issues remaining; syncing issue %v", remain, num)
			if err := p.syncReviewsOnPullRequest(ctx, num, false); err != nil {
				if isIssueGoneError(err) {
					p.logf("issue %d reviews are gone, marking as NotExist", num)
					p.c.addMutation(&maintpb.Mutation{
						GithubIssue: &maintpb.GithubIssueMutation{
							Owner: p.Owner(), Repo: p.Repo(), Number: num, NotExist: true,
						},
					})
					remain--
					continue
				}
				p.logf("review sync on issue %d: %v", num, err)
				return err
			}
			remain--
		}
	}
}

// syncReviewsOnPullRequest fetches the PR's reviews, skipping leading pages
// the same way syncEventsOnIssue does unless full is set.
func (p *githubRepoPoller) syncReviewsOnPullRequest(ctx context.Context, issueNum int32, full bool) error {
	const perPage = 100
	p.c.mu.RLock()
	gi := p.gr.issues[issueNum]
	if gi == nil {
		p.c.mu.RUnlock()
		panic(fmt.Sprintf("bogus issue %v", issueNum))
	}

	if !gi.IsPullRequest() {
		p.c.mu.RUnlock()
		return nil
	}

	have := len(gi.reviews)
	p.c.mu.RUnlock()

	skipPages := have / perPage
	if full {
		skipPages = 0
	}

	mut := &maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:  p.Owner(),
			Repo:   p.Repo(),
			Number: issueNum,
		},
	}

	err := p.foreachItem(ctx,
		1+skipPages,
		func(ctx context.Context, page int) ([]any, *github.Response, error) {
			u := fmt.Sprintf("https://api.github.com/repos/%s/%s/pulls/%v/reviews?per_page=%v&page=%v",
				p.Owner(), p.Repo(), issueNum, perPage, page)
			req, _ := http.NewRequest("GET", u, nil)

			tok, err := p.tokenSource.Token()
			if err != nil {
				return nil, nil, fmt.Errorf("getting token: %v", err)
			}
			req.Header.Set("Authorization", "Bearer "+tok.AccessToken)
			req.Header.Set("User-Agent", "golang-x-build-maintner/1.0")
			ctx, cancel := context.WithTimeout(ctx, time.Minute)
			defer cancel()
			req = req.WithContext(ctx)
			res, err := http.DefaultClient.Do(req)
			if err != nil {
				log.Printf("Fetching %s: %v", u, err)
				return nil, nil, err
			}
			log.Printf("Fetching %s: %v", u, res.Status)
			ghResp := makeGithubResponse(res)
			if err := github.CheckResponse(res); err != nil {
				log.Printf("Fetching %s: %v: %+v", u, res.Status, res.Header)
				log.Printf("GitHub error %s: %v", u, ghResp)
				return nil, nil, err
			}
			evts, err := parseGithubReviews(res.Body)
			if err != nil {
				return nil, nil, fmt.Errorf("%s: parse github pr reviews: %v", u, err)
			}
			is := make([]any, len(evts))
			for i, v := range evts {
				is[i] = v
			}
			serverDate, err := http.ParseTime(res.Header.Get("Date"))
			if err != nil {
				return nil, nil, fmt.Errorf("invalid server Date response: %v", err)
			}
			mut.GithubIssue.ReviewStatus = &maintpb.GithubIssueSyncStatus{
				ServerDate: timestamppb.New(serverDate.UTC()),
			}

			return is, ghResp, err
		},
		func(v any) error {
			ge := v.(*GitHubReview)
			p.c.mu.RLock()
			_, ok := gi.reviews[ge.ID]
			p.c.mu.RUnlock()
			if ok {
				// Already have it. And they're
				// assumed to be immutable, so the
				// copy we already have should be
				// good. Don't add to mutation log.
				return nil
			}
			mut.GithubIssue.Review = append(mut.GithubIssue.Review, ge.Proto())
			return nil
		})
	if err != nil {
		return err
	}
	p.c.addMutation(mut)
	return nil
}

func (p *githubRepoPoller) issueNumbersWithStaleReviewCommentsSync() (issueNums []int32) {
	p.c.mu.RLock()
	defer p.c.mu.RUnlock()

	for n, gi := range p.gr.issues {
		if gi.IsPullRequest() && !gi.reviewCommentsSynced() {
			issueNums = append(issueNums, n)
		}
	}
	slices.Sort(issueNums)
	return issueNums
}

// syncReviewComments syncs the review (line) comments on pull request
// diffs, i.e. GitHub's pulls/{number}/comments API. These are distinct
// from both issue comments (syncComments) and review summaries
// (syncReviews).
func (p *githubRepoPoller) syncReviewComments(ctx context.Context) error {
	for {
		nums := p.issueNumbersWithStaleReviewCommentsSync()
		if len(nums) == 0 {
			return nil
		}
		remain := len(nums)
		for _, num := range nums {
			p.logf("review comments sync: %d PRs remaining; syncing PR %v", remain, num)
			if err := p.syncReviewCommentsOnPullRequest(ctx, num); err != nil {
				p.logf("review comments sync on PR %d: %v", num, err)
				return err
			}
			remain--
		}
	}
}

// syncReviewCommentsOnPullRequest syncs the review (line) comments of a
// single pull request.
//
// Unlike syncCommentsOnIssue, it fetches all of the PR's review comments
// rather than using an updated-time "since" cursor, and emits a snapshot
// for each comment that differs from the corpus's copy. That's because
// GitHub doesn't bump a review comment's updated_at when pushes to the PR
// move its position (Line, CommitID, etc.) or make it outdated, so a
// "since" query would never return those changes. Pushes do bump the PR's
// own updated_at, which is what marks the PR stale and gets us here.
//
// Deleted review comments are not detected (same limitation as issue
// comments).
func (p *githubRepoPoller) syncReviewCommentsOnPullRequest(ctx context.Context, issueNum int32) error {
	p.c.mu.RLock()
	issue := p.gr.issues[issueNum]
	if issue == nil {
		p.c.mu.RUnlock()
		return fmt.Errorf("unknown issue number %v", issueNum)
	}
	if !issue.IsPullRequest() {
		p.c.mu.RUnlock()
		return nil
	}
	p.c.mu.RUnlock()

	owner, repo := p.gr.id.Owner, p.gr.id.Repo
	page := 1
	morePages := true // at least try the first. might be empty.
	for morePages {
		opt := &github.PullRequestListCommentsOptions{
			Direction:   "asc",
			Sort:        "created",
			ListOptions: github.ListOptions{PerPage: 100, Page: page},
		}
		pcs, res, err := p.githubDirect.PullRequests.ListComments(ctx, owner, repo, int(issueNum), opt)
		if canRetry(ctx, err) {
			continue
		} else if isIssueGoneError(err) {
			mut := &maintpb.Mutation{
				GithubIssue: &maintpb.GithubIssueMutation{
					Owner:    owner,
					Repo:     repo,
					Number:   issueNum,
					NotExist: true,
				},
			}
			p.logf("PR %d review comments are gone, marking as NotExist", issueNum)
			p.c.addMutation(mut)
			return nil
		} else if err != nil {
			return err
		}
		serverDate, err := http.ParseTime(res.Header.Get("Date"))
		if err != nil {
			return fmt.Errorf("invalid server Date response: %v", err)
		}
		serverDate = serverDate.UTC()
		p.logf("Number of review comments on PR %d page %d: %v", issueNum, page, len(pcs))

		mut := &maintpb.Mutation{
			GithubIssue: &maintpb.GithubIssueMutation{
				Owner:  owner,
				Repo:   repo,
				Number: issueNum,
			},
		}

		p.c.mu.RLock()
		for _, pc := range pcs {
			if pc.ID == nil || pc.Body == nil || pc.User == nil || pc.CreatedAt == nil || pc.UpdatedAt == nil {
				// Bogus.
				p.logf("bogus review comment: %v", pc)
				continue
			}
			// Each mutation is a full snapshot of the comment's state.
			rcmut := &maintpb.GithubReviewComment{
				Id: *pc.ID,
				User: &maintpb.GithubUser{
					Id:    pc.User.GetID(),
					Login: pc.User.GetLogin(),
				},
				Body:              *pc.Body,
				Created:           timestamppb.New(pc.CreatedAt.Time),
				Updated:           timestamppb.New(pc.UpdatedAt.Time),
				ReviewId:          pc.GetPullRequestReviewID(),
				InReplyTo:         pc.GetInReplyTo(),
				Path:              pc.GetPath(),
				CommitId:          pc.GetCommitID(),
				OriginalCommitId:  pc.GetOriginalCommitID(),
				Line:              int64(pc.GetLine()),
				OriginalLine:      int64(pc.GetOriginalLine()),
				StartLine:         int64(pc.GetStartLine()),
				OriginalStartLine: int64(pc.GetOriginalStartLine()),
				Side:              pc.GetSide(),
				StartSide:         pc.GetStartSide(),
				DiffHunk:          pc.GetDiffHunk(),
				SubjectType:       pc.GetSubjectType(),
				ActorAssociation:  pc.GetAuthorAssociation(),
			}
			if cur := issue.reviewComments[rcmut.Id]; cur != nil && proto.Equal(cur.Proto(), rcmut) {
				// Already have this version of the comment; skip.
				continue
			}
			mut.GithubIssue.ReviewComment = append(mut.GithubIssue.ReviewComment, rcmut)
		}
		p.c.mu.RUnlock()

		if res.NextPage == 0 {
			mut.GithubIssue.ReviewCommentStatus = &maintpb.GithubIssueSyncStatus{
				ServerDate: timestamppb.New(serverDate),
			}
			morePages = false
		}
		page = res.NextPage

		if len(mut.GithubIssue.ReviewComment) > 0 || mut.GithubIssue.ReviewCommentStatus != nil {
			p.c.addMutation(mut)
		}
	}
	return nil
}

// parseGithubReviews parses the JSON array of GitHub reviews in r.
// It does this the very manual way (using map[string]interface{})
// instead of using nice types because https://golang.org/issue/15314
// isn't implemented yet and also because even if it were implemented,
// this code still wants to preserve any unknown fields to store in
// the "OtherJSON" field for future updates of the code to parse. (If
// GitHub adds new Event types in the future, we want to archive them,
// even if we don't understand them)
func parseGithubReviews(r io.Reader) ([]*GitHubReview, error) {
	var jevents []map[string]any
	jd := json.NewDecoder(r)
	jd.UseNumber()
	if err := jd.Decode(&jevents); err != nil {
		return nil, err
	}
	var evts []*GitHubReview
	for _, em := range jevents {
		for k, v := range em {
			if v == nil {
				delete(em, k)
			}
		}

		e := &GitHubReview{}

		e.ID = jint64(em["id"])
		delete(em, "id")

		e.Body, _ = em["body"].(string)
		delete(em, "body")

		e.State, _ = em["state"].(string)
		delete(em, "state")

		// TODO: store these two more compactly:
		e.CommitID, _ = em["commit_id"].(string) // "5383ecf5a0824649ffcc0349f00f0317575753d0"
		delete(em, "commit_id")

		getUser := func(field string, gup **GitHubUser) {
			am, ok := em[field].(map[string]any)
			if !ok {
				return
			}
			delete(em, field)
			gu := &GitHubUser{ID: jint64(am["id"])}
			gu.Login, _ = am["login"].(string)
			*gup = gu
		}

		getUser("user", &e.Actor)

		e.ActorAssociation, _ = em["author_association"].(string)
		delete(em, "author_association")

		if createdStr, ok := em["submitted_at"].(string); ok {
			delete(em, "submitted_at")
			var err error
			e.Created, err = time.Parse(time.RFC3339, createdStr)
			if err != nil {
				return nil, err
			}
			e.Created = e.Created.UTC()
		}

		delete(em, "node_id")          // GitHub API v4 Global Node ID; don't store it.
		delete(em, "html_url")         // not needed.
		delete(em, "pull_request_url") // not needed.
		delete(em, "_links")           // not needed. (duplicate data of above two nodes)

		otherJSON, _ := json.Marshal(em)
		e.OtherJSON = string(otherJSON)
		if e.OtherJSON == "{}" {
			e.OtherJSON = ""
		}
		if e.OtherJSON != "" {
			log.Printf("warning: storing unknown field(s) in GitHub review: %s", e.OtherJSON)
		}
		evts = append(evts, e)
	}
	return evts, nil
}

// jint64 return an int64 from the provided JSON object value v.
func jint64(v any) int64 {
	switch v := v.(type) {
	case nil:
		return 0
	case json.Number:
		n, _ := strconv.ParseInt(string(v), 10, 64)
		return n
	default:
		panic(fmt.Sprintf("unexpected type %T", v))
	}
}

// copy of go-github's parseRate, basically.
func parseRate(r *http.Response) github.Rate {
	var rate github.Rate
	// Note: even though the header names below are not canonical (the
	// canonical form would be X-Ratelimit-Limit), this particular
	// casing is what GitHub returns. See headerRateRemaining in
	// package go-github.
	if limit := r.Header.Get("X-RateLimit-Limit"); limit != "" {
		rate.Limit, _ = strconv.Atoi(limit)
	}
	if remaining := r.Header.Get("X-RateLimit-Remaining"); remaining != "" {
		rate.Remaining, _ = strconv.Atoi(remaining)
	}
	if reset := r.Header.Get("X-RateLimit-Reset"); reset != "" {
		if v, _ := strconv.ParseInt(reset, 10, 64); v != 0 {
			rate.Reset = github.Timestamp{Time: time.Unix(v, 0)}
		}
	}
	return rate
}

// Copy of go-github's func newResponse, basically.
func makeGithubResponse(res *http.Response) *github.Response {
	gr := &github.Response{Response: res}
	gr.Rate = parseRate(res)
	for _, lv := range res.Header["Link"] {
		for link := range strings.SplitSeq(lv, ",") {
			segs := strings.Split(strings.TrimSpace(link), ";")
			if len(segs) < 2 {
				continue
			}
			// ensure href is properly formatted
			if !strings.HasPrefix(segs[0], "<") || !strings.HasSuffix(segs[0], ">") {
				continue
			}

			// try to pull out page parameter
			u, err := url.Parse(segs[0][1 : len(segs[0])-1])
			if err != nil {
				continue
			}
			page := u.Query().Get("page")
			if page == "" {
				continue
			}

			for _, seg := range segs[1:] {
				switch strings.TrimSpace(seg) {
				case `rel="next"`:
					gr.NextPage, _ = strconv.Atoi(page)
				case `rel="prev"`:
					gr.PrevPage, _ = strconv.Atoi(page)
				case `rel="first"`:
					gr.FirstPage, _ = strconv.Atoi(page)
				case `rel="last"`:
					gr.LastPage, _ = strconv.Atoi(page)
				}
			}
		}
	}
	return gr
}

var rxReferences = regexp.MustCompile(`(?:\b([\w\-]+)/([\w\-]+))?\#(\d+)\b`)

// parseGithubRefs parses references to GitHub issues from commit message commitMsg.
// Multiple references to the same issue are deduplicated.
func (c *Corpus) parseGithubRefs(gerritProj string, commitMsg string) []GitHubIssueRef {
	// Use of rxReferences by itself caused this function to take 20% of the CPU time.
	// TODO(bradfitz): stop using regexps here.
	// But in the meantime, help the regexp engine with this one weird trick:
	// Reduce the length of the string given to FindAllStringSubmatch.
	// Discard all lines before the first line containing a '#'.
	// The "Fixes #nnnn" is usually at the end, so this discards most of the input.
	// Now CPU is only 2% instead of 20%.
	hash := strings.IndexByte(commitMsg, '#')
	if hash == -1 {
		return nil
	}
	nl := strings.LastIndexByte(commitMsg[:hash], '\n')
	commitMsg = commitMsg[nl+1:]

	// TODO: use FindAllStringSubmatchIndex instead, so we can
	// back up and see what's behind it and ignore "#1", "#2",
	// "#3" 'references' which are actually bullets or ARM
	// disassembly, and only respect them as real if they have the
	// word "Fixes " or "Issue " or similar before them.
	ms := rxReferences.FindAllStringSubmatch(commitMsg, -1)
	if len(ms) == 0 {
		return nil
	}
	/* e.g.
	2017/03/30 21:42:07 matches: [["golang/go#9327" "golang" "go" "9327"]]
	2017/03/30 21:42:07 matches: [["golang/go#16512" "golang" "go" "16512"] ["golang/go#18404" "golang" "go" "18404"]]
	2017/03/30 21:42:07 matches: [["#1" "" "" "1"]]
	2017/03/30 21:42:07 matches: [["#10234" "" "" "10234"]]
	2017/03/30 21:42:31 matches: [["GoogleCloudPlatform/gcloud-golang#262" "GoogleCloudPlatform" "gcloud-golang" "262"]]
	2017/03/30 21:42:31 matches: [["GoogleCloudPlatform/google-cloud-go#481" "GoogleCloudPlatform" "google-cloud-go" "481"]]
	*/
	c.initGithub()
	github := c.GitHub()
	refs := make([]GitHubIssueRef, 0, len(ms))
	for _, m := range ms {
		owner, repo, numStr := strings.ToLower(m[1]), strings.ToLower(m[2]), m[3]
		num, err := strconv.ParseInt(numStr, 10, 32)
		if err != nil {
			continue
		}
		if owner == "" {
			if gerritProj == "go.googlesource.com/go" {
				owner, repo = "golang", "go"
			} else {
				continue
			}
		}
		ref := GitHubIssueRef{github.getOrCreateRepo(owner, repo), int32(num)}
		if slices.Contains(refs, ref) {
			continue
		}
		refs = append(refs, ref)
	}
	return refs
}

type limitTransport struct {
	limiter *rate.Limiter
	base    http.RoundTripper
}

func (t limitTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	limiter := t.limiter
	// NOTE(cbro): limiter should not be nil, but check defensively.
	if limiter != nil {
		if err := limiter.Wait(r.Context()); err != nil {
			return nil, err
		}
	}
	return t.base.RoundTrip(r)
}

// isIssueGoneError reports whether err from a GitHub API call indicates the
// issue no longer exists in this repo. This covers HTTP 404 (Not Found),
// 410 (Gone), and 301 (Moved Permanently, used for transferred issues).
// The error may be a *github.ErrorResponse or a *github.RedirectionError.
func isIssueGoneError(err error) bool {
	if ge, ok := err.(*github.ErrorResponse); ok {
		return ge.Response.StatusCode == http.StatusNotFound ||
			ge.Response.StatusCode == http.StatusGone ||
			ge.Response.StatusCode == http.StatusMovedPermanently
	}
	var re *github.RedirectionError
	if errors.As(err, &re) {
		return re.StatusCode == http.StatusMovedPermanently
	}
	return false
}

// canRetry reports whether ctx hasn't been canceled and err is a non-nil retryable error.
// If so, it blocks until enough time passes so that it's acceptable to retry immediately.
func canRetry(ctx context.Context, err error) bool {
	switch e := err.(type) {
	case *github.RateLimitError:
		log.Printf("GitHub rate limit error: %s, waiting until %s", e.Message, e.Rate.Reset.Time)
		ctx, cancel := context.WithDeadline(ctx, e.Rate.Reset.Time)
		defer cancel()
		<-ctx.Done()
		return ctx.Err() != context.Canceled
	case *github.AbuseRateLimitError:
		if e.RetryAfter != nil {
			log.Printf("GitHub rate abuse error: %s, waiting for %s", e.Message, *e.RetryAfter)
			ctx, cancel := context.WithTimeout(ctx, *e.RetryAfter)
			defer cancel()
			<-ctx.Done()
			return ctx.Err() != context.Canceled
		}
		log.Printf("GitHub rate abuse error: %s", e.Message)
	}
	return false
}

// AddProject ensures that a project with the given metadata exists in the
// corpus, emitting a GithubProjectMutation if needed. This is used by the
// backfill to register all org projects, including those with no items in
// tracked repos.
func (c *Corpus) AddProject(owner, nodeID string, number int64, title string, closed bool) {
	c.mu.RLock()
	existing := c.github.projects[nodeID]
	c.mu.RUnlock()

	if existing != nil && existing.Title == title && existing.Closed == closed {
		return // unchanged
	}

	c.addMutation(&maintpb.Mutation{
		GithubProject: &maintpb.GithubProjectMutation{
			Owner:         owner,
			ProjectNodeId: nodeID,
			ProjectNumber: number,
			Title:         title,
			Closed:        &maintpb.BoolChange{Val: closed},
		},
	})
}

// SyncProjectsForIssue fetches the project membership, status, and timeline
// events for a single issue via GraphQL, and emits mutations for any changes.
// The httpClient must be authenticated with GitHub (e.g. via a token source).
func (c *Corpus) SyncProjectsForIssue(ctx context.Context, httpClient *http.Client, owner, repo string, issueNum int32) error {
	c.initGithub()
	gr := c.github.getOrCreateRepo(owner, repo)
	p := &githubRepoPoller{
		c:      c,
		gr:     gr,
		client: httpClient,
	}
	return p.syncProjectsForIssue(ctx, issueNum)
}

// syncProjectsForIssue fetches the project membership, status, and timeline
// events for a single issue via GraphQL, and emits mutations for any changes.
func (p *githubRepoPoller) syncProjectsForIssue(ctx context.Context, issueNum int32) error {
	owner, repo := p.gr.id.Owner, p.gr.id.Repo

	var result struct {
		Repository struct {
			IssueOrPullRequest json.RawMessage `json:"issueOrPullRequest"`
		} `json:"repository"`
	}
	serverDate, err := p.graphqlRequest(ctx, projectsForIssueQuery, map[string]any{
		"owner":  owner,
		"name":   repo,
		"number": issueNum,
	}, &result)
	if err != nil {
		return fmt.Errorf("syncProjectsForIssue %d: %w", issueNum, err)
	}

	var issueData projectIssueData
	if err := json.Unmarshal(result.Repository.IssueOrPullRequest, &issueData); err != nil {
		return fmt.Errorf("syncProjectsForIssue %d: unmarshal: %w", issueNum, err)
	}

	p.c.mu.RLock()
	gi := p.gr.issues[issueNum]
	p.c.mu.RUnlock()
	if gi == nil {
		return nil // issue not in corpus yet
	}

	var mut maintpb.GithubIssueMutation
	mut.Owner = owner
	mut.Repo = repo
	mut.Number = issueNum

	// Process project items.
	// Track the max updatedAt across all items we observed (not just changed ones)
	// to use as the sync high-water mark.
	var maxItemTime time.Time
	seenProjects := make(map[string]bool)
	for _, item := range issueData.ProjectItems.Nodes {
		proj := item.Project
		if proj.ID == "" {
			continue
		}
		seenProjects[proj.ID] = true
		if item.UpdatedAt.After(maxItemTime) {
			maxItemTime = item.UpdatedAt
		}

		// Emit project metadata mutation if needed.
		p.maybeEmitProjectMutation(owner, proj)

		// Build set of known custom field names to filter out mirror field values.
		customFields := make(map[string]bool)
		for _, f := range proj.Fields.Nodes {
			if f.fieldType() != "" {
				customFields[f.Name] = true
			}
		}

		// Build field values from all field value nodes.
		fieldVals := make(map[string]*maintpb.GithubProjectItemFieldValue)
		for _, fv := range item.FieldValues.Nodes {
			if fv.Field.Name == "" || !customFields[fv.Field.Name] {
				continue
			}
			pbfv := &maintpb.GithubProjectItemFieldValue{FieldName: fv.Field.Name}
			switch {
			case fv.OptionID != "":
				pbfv.Value = &maintpb.GithubProjectItemFieldValue_SingleSelectOptionId{
					SingleSelectOptionId: fv.OptionID,
				}
			case fv.IterationID != "":
				pbfv.Value = &maintpb.GithubProjectItemFieldValue_IterationId{
					IterationId: fv.IterationID,
				}
			case fv.Number != nil:
				pbfv.Value = &maintpb.GithubProjectItemFieldValue_NumberValue{
					NumberValue: *fv.Number,
				}
			case fv.Date != "":
				pbfv.Value = &maintpb.GithubProjectItemFieldValue_DateValue{
					DateValue: fv.Date,
				}
			case fv.Text != "":
				pbfv.Value = &maintpb.GithubProjectItemFieldValue_TextValue{
					TextValue: fv.Text,
				}
			default:
				continue
			}
			fieldVals[fv.Field.Name] = pbfv
		}

		p.c.mu.RLock()
		existing := gi.projectItems[proj.ID]
		p.c.mu.RUnlock()

		if existing != nil && existing.itemNodeID == item.ID && !fieldValuesChanged(existing, fieldVals) {
			continue // unchanged
		}

		pbFieldValues := make([]*maintpb.GithubProjectItemFieldValue, 0, len(fieldVals))
		for _, fv := range fieldVals {
			pbFieldValues = append(pbFieldValues, fv)
		}
		mut.ProjectItem = append(mut.ProjectItem, &maintpb.GithubIssueProjectItem{
			ProjectNodeId: proj.ID,
			ItemNodeId:    item.ID,
			FieldValues:   pbFieldValues,
			UpdatedAt:     timestamppb.New(item.UpdatedAt),
		})
	}

	// Detect removals.
	p.c.mu.RLock()
	for projID := range gi.projectItems {
		if !seenProjects[projID] {
			mut.RemovedProjectItemId = append(mut.RemovedProjectItemId, projID)
		}
	}
	p.c.mu.RUnlock()

	// Process timeline events.
	// Track the max createdAt across all events we observed.
	var maxEventTime time.Time
	for _, ev := range issueData.TimelineItems.Nodes {
		if ev.ID == "" {
			continue
		}
		if ev.CreatedAt.After(maxEventTime) {
			maxEventTime = ev.CreatedAt
		}

		p.c.mu.RLock()
		_, exists := gi.projectEvents[ev.ID]
		p.c.mu.RUnlock()
		if exists {
			continue
		}

		pe := &maintpb.GithubProjectEvent{
			Id:           ev.ID,
			EventType:    ev.TypeName.eventType(),
			WasAutomated: ev.WasAutomated,
		}
		if ev.Actor.DatabaseID != 0 {
			pe.ActorId = ev.Actor.DatabaseID
		}
		if !ev.CreatedAt.IsZero() {
			pe.Created = timestamppb.New(ev.CreatedAt)
		}
		if ev.Project.ID != "" {
			pe.ProjectNodeId = ev.Project.ID
		}
		pe.PreviousStatus = ev.PreviousStatus
		pe.Status = ev.Status
		mut.ProjectEvent = append(mut.ProjectEvent, pe)
	}

	if issueData.IssueType.Name != "" {
		p.c.mu.RLock()
		currentType := gi.IssueType
		p.c.mu.RUnlock()
		if currentType != issueData.IssueType.Name {
			mut.IssueType = issueData.IssueType.Name
		}
	}

	// Org-level issue fields. Build the full current set and, if it differs
	// from the corpus, emit it as a snapshot (IssueFieldsSynced marks it
	// authoritative, including the all-cleared case where the snapshot is empty).
	//
	// If GitHub paginated (>100 fields on one issue), skip rather than persist a
	// truncated snapshot: because the snapshot is authoritative, a partial set
	// would wholesale-delete the overflow fields from the corpus.
	if issueData.IssueFieldValues.PageInfo.HasNextPage {
		p.c.logf("maintner: %s/%s#%d has >100 issue fields; skipping issue-field sync to avoid a truncated snapshot", owner, repo, issueNum)
	} else {
		newIssueFields := make(map[string]string)
		for _, fv := range issueData.IssueFieldValues.Nodes {
			name := fv.Field.Name
			if name == "" {
				continue
			}
			val := fv.Value
			if val == "" && fv.NumberValue != nil {
				val = strconv.FormatFloat(*fv.NumberValue, 'f', -1, 64)
			}
			newIssueFields[name] = val
		}
		p.c.mu.RLock()
		issueFieldsChanged := !maps.Equal(gi.IssueFields, newIssueFields)
		p.c.mu.RUnlock()
		if issueFieldsChanged {
			mut.IssueFieldsSynced = true
			names := make([]string, 0, len(newIssueFields))
			for name := range newIssueFields {
				names = append(names, name)
			}
			sort.Strings(names) // deterministic mutation ordering
			for _, name := range names {
				mut.IssueField = append(mut.IssueField, &maintpb.GithubIssueFieldValue{
					FieldName: name,
					Value:     newIssueFields[name],
				})
			}
		}
	}

	// Issue field changes are a snapshot, like the values above. The selection
	// returns every change on the issue rather than a delta, so the fetched list
	// replaces whatever the corpus holds. A truncated list would delete the
	// overflow, so skip the sync instead of persisting one.
	if issueData.IssueFieldChanges.PageInfo.HasNextPage {
		p.c.logf("maintner: %s/%s#%d has >100 issue field changes; skipping issue-field-change sync to avoid a truncated snapshot", owner, repo, issueNum)
	} else {
		var changes []*maintpb.GithubIssueFieldChange
		for _, ch := range issueData.IssueFieldChanges.Nodes {
			if ch.ID == "" || ch.IssueField.Name == "" {
				continue
			}
			prev, val := ch.values()
			fc := &maintpb.GithubIssueFieldChange{
				Id:            ch.ID,
				FieldName:     ch.IssueField.Name,
				EventType:     ch.TypeName.eventType(),
				PreviousValue: prev,
				Value:         val,
				ActorId:       ch.Actor.DatabaseID,
			}
			if !ch.CreatedAt.IsZero() {
				fc.Created = timestamppb.New(ch.CreatedAt)
			}
			changes = append(changes, fc)
		}
		p.c.mu.RLock()
		changed := issueFieldChangesChanged(gi.issueFieldChanges, changes)
		p.c.mu.RUnlock()
		if changed {
			mut.IssueFieldChange = changes
			mut.IssueFieldChangesSynced = true
		}
	}

	// Issue relations are a snapshot too. Pull requests have none, and a
	// truncated or malformed response is skipped rather than persisted, since
	// the snapshot replaces whatever the corpus holds.
	if rels, ok := issueData.relations(); ok {
		p.c.mu.RLock()
		changed := !gi.relations.equal(rels)
		p.c.mu.RUnlock()
		if changed {
			mut.Relations = rels.proto()
		}
	} else if issueData.SubIssues != nil {
		p.c.logf("maintner: %s/%s#%d has truncated or malformed issue relations; skipping relations sync", owner, repo, issueNum)
	}

	if len(mut.ProjectItem) == 0 && len(mut.RemovedProjectItemId) == 0 && len(mut.ProjectEvent) == 0 &&
		mut.IssueType == "" && !mut.IssueFieldsSynced && !mut.IssueFieldChangesSynced && mut.Relations == nil {
		return nil // nothing changed
	}

	// Use the max observed timestamps as high-water marks, not time.Now(),
	// to avoid advancing past events that occurred between the API fetch
	// and this processing.
	if !maxItemTime.IsZero() {
		mut.ProjectStatus = &maintpb.GithubIssueSyncStatus{ServerDate: timestamppb.New(maxItemTime)}
	}
	if !maxEventTime.IsZero() {
		mut.ProjectEventStatus = &maintpb.GithubIssueSyncStatus{ServerDate: timestamppb.New(maxEventTime)}
	}

	// Org-level issue fields, issue type, and issue relations carry no GitHub
	// change timestamp and don't bump the issue's updated_at. Stamp snapshot
	// changes to these with the GraphQL response's server Date as an observation
	// time, so LastModified can account for them. (Project item/event changes
	// already carry real times.)
	if (mut.IssueFieldsSynced || mut.IssueType != "" || mut.Relations != nil) && !serverDate.IsZero() {
		mut.MetaChangedDate = timestamppb.New(serverDate)
	}

	p.c.addMutation(&maintpb.Mutation{GithubIssue: &mut})
	return nil
}

// maybeEmitProjectMutation emits a GithubProjectMutation if the project
// metadata (title, fields) differs from what's in the corpus.
func (p *githubRepoPoller) maybeEmitProjectMutation(owner string, proj gqlProject) {
	p.c.mu.RLock()
	existing := p.c.github.projects[proj.ID]
	p.c.mu.RUnlock()

	needsUpdate := existing == nil || existing.Title != proj.Title || existing.Closed != proj.Closed
	if !needsUpdate && existing != nil {
		needsUpdate = projectFieldsChanged(existing, proj.Fields.Nodes)
	}
	if !needsUpdate {
		return
	}

	pm := &maintpb.GithubProjectMutation{
		Owner:         owner,
		ProjectNodeId: proj.ID,
		ProjectNumber: int64(proj.Number),
		Title:         proj.Title,
		Closed:        &maintpb.BoolChange{Val: proj.Closed},
	}
	for _, f := range proj.Fields.Nodes {
		ft := f.fieldType()
		if ft == "" {
			continue // mirror or unknown field type
		}
		pbField := &maintpb.GithubProjectField{
			Name: f.Name,
			Type: string(ft),
		}
		for _, o := range f.Options {
			pbField.Options = append(pbField.Options, &maintpb.GithubProjectStatusOption{
				Id: o.ID, Name: o.Name,
			})
		}
		if f.Config != nil {
			for _, it := range f.Config.Iterations {
				pbField.Iterations = append(pbField.Iterations, &maintpb.GithubProjectIteration{
					Id: it.ID, Title: it.Title, StartDate: it.StartDate, Duration: int32(it.Duration),
				})
			}
		}
		pm.Fields = append(pm.Fields, pbField)
	}
	p.c.addMutation(&maintpb.Mutation{GithubProject: pm})
}

// projectFieldsChanged reports whether the project's field schemas have changed
// compared to what's in the corpus.
func projectFieldsChanged(existing *GitHubProject, gqlFields []gqlProjectField) bool {
	// Count non-mirror fields from API.
	var apiCount int
	for _, f := range gqlFields {
		if f.fieldType() != "" {
			apiCount++
		}
	}
	if len(existing.Fields) != apiCount {
		return true
	}
	for _, f := range gqlFields {
		ft := f.fieldType()
		if ft == "" {
			continue
		}
		ef := existing.Fields[f.Name]
		if ef == nil || ef.Type != ft {
			return true
		}
		// Check options for single-select.
		if ft == GitHubProjectFieldSingleSelect {
			if len(ef.Options) != len(f.Options) {
				return true
			}
			for _, o := range f.Options {
				if eo := ef.Options[o.ID]; eo == nil || eo.Name != o.Name {
					return true
				}
			}
		}
		// Check iterations.
		if ft == GitHubProjectFieldIteration && f.Config != nil {
			if len(ef.Iterations) != len(f.Config.Iterations) {
				return true
			}
			for _, it := range f.Config.Iterations {
				ei := ef.Iterations[it.ID]
				if ei == nil || ei.Title != it.Title || ei.StartDate != it.StartDate || ei.Duration != it.Duration {
					return true
				}
			}
		}
	}
	return false
}

// issueFieldChangesChanged reports whether the changes just fetched differ from
// the ones the corpus already holds, so an unchanged issue doesn't append a
// mutation on every sync. A change is immutable once GitHub reports it, so
// comparing node IDs in order is enough. Two changes sharing a timestamp could
// in principle come back in a different order, which would cost one redundant
// mutation each time it happened.
func issueFieldChangesChanged(existing []*GitHubIssueFieldChange, fetched []*maintpb.GithubIssueFieldChange) bool {
	if len(existing) != len(fetched) {
		return true
	}
	for i, fc := range fetched {
		if existing[i].ID != fc.Id {
			return true
		}
	}
	return false
}

// fieldValuesChanged reports whether the field values from a GraphQL response
// differ from what's stored on an existing project item in the corpus.
func fieldValuesChanged(existing *GitHubIssueProjectItem, newVals map[string]*maintpb.GithubProjectItemFieldValue) bool {
	if len(existing.fieldValues) != len(newVals) {
		return true
	}
	for name, newFV := range newVals {
		oldRaw, ok := existing.fieldValues[name]
		if !ok {
			return true
		}
		if oldRaw != protoFieldValueString(newFV) {
			return true
		}
	}
	return false
}

// protoFieldValueString extracts the string representation of a proto field value.
func protoFieldValueString(fv *maintpb.GithubProjectItemFieldValue) projectFieldValue {
	switch v := fv.Value.(type) {
	case *maintpb.GithubProjectItemFieldValue_SingleSelectOptionId:
		return projectFieldValue(v.SingleSelectOptionId)
	case *maintpb.GithubProjectItemFieldValue_IterationId:
		return projectFieldValue(v.IterationId)
	case *maintpb.GithubProjectItemFieldValue_TextValue:
		return projectFieldValue(v.TextValue)
	case *maintpb.GithubProjectItemFieldValue_NumberValue:
		return projectFieldValue(strconv.FormatFloat(v.NumberValue, 'f', -1, 64))
	case *maintpb.GithubProjectItemFieldValue_DateValue:
		return projectFieldValue(v.DateValue)
	default:
		return ""
	}
}

// GraphQL types for project sync responses.

type projectIssueData struct {
	ProjectItems struct {
		Nodes []gqlProjectItem `json:"nodes"`
	} `json:"projectItems"`
	TimelineItems struct {
		Nodes []gqlProjectTimelineEvent `json:"nodes"`
	} `json:"timelineItems"`
	IssueType struct {
		Name string `json:"name"`
	} `json:"issueType"`
	IssueFieldValues struct {
		PageInfo struct {
			HasNextPage bool `json:"hasNextPage"`
		} `json:"pageInfo"`
		Nodes []gqlIssueFieldValue `json:"nodes"`
	} `json:"issueFieldValues"`
	IssueFieldChanges struct {
		PageInfo struct {
			HasNextPage bool `json:"hasNextPage"`
		} `json:"pageInfo"`
		Nodes []gqlIssueFieldChange `json:"nodes"`
	} `json:"issueFieldChanges"`

	// Issue relations (issues only, not pull requests). The connections are
	// pointers so a response that didn't select them (a pull request) can be
	// told apart from an issue with no relations.
	Parent    *gqlRelatedIssue     `json:"parent"`
	SubIssues *gqlRelatedIssueConn `json:"subIssues"`
	BlockedBy *gqlRelatedIssueConn `json:"blockedBy"`
	Blocking  *gqlRelatedIssueConn `json:"blocking"`
}

// gqlRelatedIssue is the issue at the other end of an issue relation.
type gqlRelatedIssue struct {
	Number     int32 `json:"number"`
	Repository struct {
		NameWithOwner string `json:"nameWithOwner"`
	} `json:"repository"`
}

// relatedIssue converts r to a GitHubRelatedIssue. It reports false if
// GitHub's nameWithOwner isn't in the expected "owner/repo" form.
func (r gqlRelatedIssue) relatedIssue() (GitHubRelatedIssue, bool) {
	owner, repo, ok := strings.Cut(r.Repository.NameWithOwner, "/")
	if !ok || owner == "" || repo == "" || r.Number == 0 {
		return GitHubRelatedIssue{}, false
	}
	return GitHubRelatedIssue{Repo: GitHubRepoID{Owner: owner, Repo: repo}, Number: r.Number}, true
}

// gqlRelatedIssueConn is a connection of related issues (sub-issues,
// blocked-by, or blocking).
type gqlRelatedIssueConn struct {
	PageInfo struct {
		HasNextPage bool `json:"hasNextPage"`
	} `json:"pageInfo"`
	Nodes []gqlRelatedIssue `json:"nodes"`
}

// relations builds the issue's relations snapshot from d. It reports false if
// d didn't include relations (d is a pull request), any connection was
// truncated, or GitHub returned a malformed node. Persisting a snapshot in
// those cases would wrongly delete relations from the corpus.
func (d *projectIssueData) relations() (_ *issueRelations, ok bool) {
	if d.SubIssues == nil || d.BlockedBy == nil || d.Blocking == nil {
		return nil, false
	}
	r := &issueRelations{}
	if d.Parent != nil {
		p, ok := d.Parent.relatedIssue()
		if !ok {
			return nil, false
		}
		r.parent = &p
	}
	for _, c := range []struct {
		conn *gqlRelatedIssueConn
		dst  *[]GitHubRelatedIssue
	}{
		{d.SubIssues, &r.subIssues},
		{d.BlockedBy, &r.blockedBy},
		{d.Blocking, &r.blocking},
	} {
		if c.conn.PageInfo.HasNextPage {
			return nil, false
		}
		for _, n := range c.conn.Nodes {
			ri, ok := n.relatedIssue()
			if !ok {
				return nil, false
			}
			*c.dst = append(*c.dst, ri)
		}
	}
	return r, true
}

// gqlIssueFieldValue is one org-level issue field value node. The field name is
// flattened from the IssueFieldValueCommon.field selection, and the display
// value from the concrete value type (numberValue is aliased for number fields,
// which expose a Float rather than a String).
type gqlIssueFieldValue struct {
	TypeName string `json:"__typename"`
	Field    struct {
		Name string `json:"name"`
	} `json:"field"`
	Value       string   `json:"value"`       // single-select/text/date/multi-select display value
	NumberValue *float64 `json:"numberValue"` // number fields
}

// gqlIssueFieldChange is one issue-field timeline node: a value added, changed,
// or removed. As with gqlIssueFieldValue, the field name is flattened out of an
// interface fragment. See issueFieldChangesFragment.
//
// The three event types have different value fields, and only the one matching
// TypeName is populated. An added event sets Value, a changed event sets
// PreviousValue and NewValue, and a removed event sets none of them.
type gqlIssueFieldChange struct {
	ID         string             `json:"id"`
	TypeName   gqlIssueFieldEvent `json:"__typename"`
	CreatedAt  time.Time          `json:"createdAt"`
	Actor      gqlActor           `json:"actor"`
	IssueField struct {
		Name string `json:"name"`
	} `json:"issueField"`
	Value         string `json:"value"`         // IssueFieldAddedEvent
	PreviousValue string `json:"previousValue"` // IssueFieldChangedEvent
	NewValue      string `json:"newValue"`      // IssueFieldChangedEvent
}

type gqlIssueFieldEvent string

func (t gqlIssueFieldEvent) eventType() string {
	switch t {
	case "IssueFieldAddedEvent":
		return "added"
	case "IssueFieldChangedEvent":
		return "changed"
	case "IssueFieldRemovedEvent":
		return "removed"
	default:
		return string(t)
	}
}

// values returns the previous and new display values for the event, picking
// whichever pair of fields the event type populates.
func (ch gqlIssueFieldChange) values() (prev, val string) {
	switch ch.TypeName {
	case "IssueFieldAddedEvent":
		return "", ch.Value
	case "IssueFieldRemovedEvent":
		return "", ""
	default:
		return ch.PreviousValue, ch.NewValue
	}
}

type gqlProjectItem struct {
	ID          string     `json:"id"`
	UpdatedAt   time.Time  `json:"updatedAt"`
	Project     gqlProject `json:"project"`
	FieldValues struct {
		Nodes []gqlFieldValue `json:"nodes"`
	} `json:"fieldValues"`
}

type gqlProject struct {
	ID     string `json:"id"`
	Number int    `json:"number"`
	Title  string `json:"title"`
	Closed bool   `json:"closed"`
	Fields struct {
		Nodes []gqlProjectField `json:"nodes"`
	} `json:"fields"`
}

type gqlProjectField struct {
	Name     string            `json:"name"`
	DataType string            `json:"dataType"` // for ProjectV2Field: "TEXT", "NUMBER", "DATE"
	Options  []gqlStatusOption `json:"options"`  // for ProjectV2SingleSelectField
	Config   *struct {
		Iterations []gqlIteration `json:"iterations"`
	} `json:"configuration"` // for ProjectV2IterationField
}

// gqlProjectFieldType returns the GitHubProjectFieldType for a gqlProjectField.
func (f *gqlProjectField) fieldType() GitHubProjectFieldType {
	switch {
	case len(f.Options) > 0:
		return GitHubProjectFieldSingleSelect
	case f.Config != nil:
		return GitHubProjectFieldIteration
	case f.DataType == "NUMBER":
		return GitHubProjectFieldNumber
	case f.DataType == "DATE":
		return GitHubProjectFieldDate
	case f.DataType == "TEXT":
		return GitHubProjectFieldText
	default:
		return "" // mirror or unknown field type; caller should skip
	}
}

type gqlIteration struct {
	ID        string `json:"id"`
	Title     string `json:"title"`
	StartDate string `json:"startDate"`
	Duration  int    `json:"duration"`
}

type gqlFieldValue struct {
	// Single-select
	OptionID string `json:"optionId"`
	// Iteration
	IterationID string `json:"iterationId"`
	Title       string `json:"title"`
	StartDate   string `json:"startDate"`
	Duration    int    `json:"duration"`
	// Text
	Text string `json:"text"`
	// Number
	Number *float64 `json:"number"`
	// Date
	Date string `json:"date"`
	// Common: which field this value belongs to
	Field struct {
		Name string `json:"name"`
	} `json:"field"`
}

type gqlStatusOption struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

type gqlProjectTimelineEvent struct {
	ID             string        `json:"id"`
	TypeName       gqlEventType  `json:"__typename"`
	CreatedAt      time.Time     `json:"createdAt"`
	WasAutomated   bool          `json:"wasAutomated"`
	Actor          gqlActor      `json:"actor"`
	Project        gqlProjectRef `json:"project"`
	PreviousStatus string        `json:"previousStatus"`
	Status         string        `json:"status"`
}

type gqlEventType string

func (t gqlEventType) eventType() string {
	switch t {
	case "AddedToProjectV2Event":
		return "added"
	case "RemovedFromProjectV2Event":
		return "removed"
	case "ProjectV2ItemStatusChangedEvent":
		return "status_changed"
	default:
		return string(t)
	}
}

type gqlActor struct {
	DatabaseID int64  `json:"databaseId"`
	Login      string `json:"login"`
}

type gqlProjectRef struct {
	ID string `json:"id"`
}

// projectsForIssueQuery fetches an issue's project memberships and
// project-related timeline events in a single GraphQL request.
//
// projectItems(first: 50) — an issue is rarely in more than a few projects;
// 50 is well above practical usage. GitHub's max is 100.
//
// timelineItems(first: 100) — the max page size GitHub allows. For issues
// with very long project histories (>100 add/remove/status-change events),
// we'd need pagination. In practice this is unlikely for Tailscale repos.
// TODO: add pagination for timelineItems if needed.
// projectItemsFragment is the shared GraphQL fragment for fetching project
// items and timeline events, used by both Issue and PullRequest.
const projectItemsFragment = `
        projectItems(first: 50) {
          nodes {
            id
            updatedAt
            project {
              id
              number
              title
              closed
              fields(first: 20) {
                nodes {
                  ... on ProjectV2SingleSelectField { name options { id name } }
                  ... on ProjectV2IterationField { name configuration { iterations { id title startDate duration } } }
                  ... on ProjectV2Field { name dataType }
                }
              }
            }
            fieldValues(first: 20) {
              nodes {
                ... on ProjectV2ItemFieldSingleSelectValue {
                  optionId
                  field { ... on ProjectV2SingleSelectField { name } }
                }
                ... on ProjectV2ItemFieldIterationValue {
                  iterationId title startDate duration
                  field { ... on ProjectV2IterationField { name } }
                }
                ... on ProjectV2ItemFieldTextValue {
                  text
                  field { ... on ProjectV2Field { name } }
                }
                ... on ProjectV2ItemFieldNumberValue {
                  number
                  field { ... on ProjectV2Field { name } }
                }
                ... on ProjectV2ItemFieldDateValue {
                  date
                  field { ... on ProjectV2Field { name } }
                }
              }
            }
          }
        }
        timelineItems(
          first: 100
          itemTypes: [
            ADDED_TO_PROJECT_V2_EVENT
            REMOVED_FROM_PROJECT_V2_EVENT
            PROJECT_V2_ITEM_STATUS_CHANGED_EVENT
          ]
        ) {
          nodes {
            __typename
            ... on AddedToProjectV2Event {
              id createdAt wasAutomated
              actor { ... on User { databaseId login } }
              project { id }
            }
            ... on RemovedFromProjectV2Event {
              id createdAt wasAutomated
              actor { ... on User { databaseId login } }
              project { id }
            }
            ... on ProjectV2ItemStatusChangedEvent {
              id createdAt wasAutomated
              actor { ... on User { databaseId login } }
              project { id }
              previousStatus status
            }
          }
        }
`

// issueFieldValuesFragment fetches an issue's org-level "Issue fields" values
// (GitHub's structured issue metadata, distinct from Projects V2 fields). Each
// value carries its field via the IssueFieldValueCommon interface and its
// display value via the concrete value type. Issue fields apply to issues only,
// not pull requests.
// first: 100 is GitHub's max connection page size; issues realistically have
// only a handful of fields. hasNextPage lets the caller detect the (effectively
// impossible) overflow and skip persisting a truncated snapshot.
const issueFieldValuesFragment = `
        issueFieldValues(first: 100) {
          pageInfo { hasNextPage }
          nodes {
            __typename
            ... on IssueFieldValueCommon { field { ... on IssueFieldCommon { name } } }
            ... on IssueFieldSingleSelectValue { value }
            ... on IssueFieldTextValue { value }
            ... on IssueFieldDateValue { value }
            ... on IssueFieldMultiSelectValue { value }  # value is the comma-joined names of the selected options
            ... on IssueFieldNumberValue { numberValue: value }
          }
        }
`

// issueFieldChangesFragment fetches the history behind issueFieldValuesFragment.
// Each node is one timeline event where an issue field value was replaced by
// another. The field name comes through the IssueFieldCommon interface, the same
// way the values do.
//
// projectItemsFragment already selects timelineItems for project events, so this
// selection needs an alias. The two itemTypes lists are disjoint, and the whole
// query stays at a rate-limit cost of 1.
//
// All three event types are selected. Setting a field for the first time and
// clearing it are separate event types from changing it, and the first
// assignment is by far the most common of the three. Selecting only the changes
// left every field's initial value undated, which is usually the timestamp
// worth having. Adding the other two costs no extra requests, because they
// arrive through this same connection.
//
// The removal event carries no value. GitHub reports which field was cleared
// and when, not what it held.
//
// first: 100 is GitHub's max page size, and there is no pagination loop here.
// The three types share the one page budget, so an issue with more than 100
// field events gets no history rather than a truncated one. The most seen on a
// real issue is 6.
const issueFieldChangesFragment = `
        issueFieldChanges: timelineItems(first: 100, itemTypes: [
          ISSUE_FIELD_ADDED_EVENT
          ISSUE_FIELD_CHANGED_EVENT
          ISSUE_FIELD_REMOVED_EVENT
        ]) {
          pageInfo { hasNextPage }
          nodes {
            __typename
            ... on IssueFieldAddedEvent {
              id
              createdAt
              value
              actor { ... on User { databaseId login } }
              issueField { ... on IssueFieldCommon { name } }
            }
            ... on IssueFieldChangedEvent {
              id
              createdAt
              previousValue
              newValue
              actor { ... on User { databaseId login } }
              issueField { ... on IssueFieldCommon { name } }
            }
            ... on IssueFieldRemovedEvent {
              id
              createdAt
              actor { ... on User { databaseId login } }
              issueField { ... on IssueFieldCommon { name } }
            }
          }
        }
`

// issueRelationsFragment fetches an issue's GitHub issue relations: its parent
// (if it's a sub-issue), its sub-issues in ranked order, and the issues it's
// blocked by and blocking. Relations apply to issues only, not pull requests.
// first: 100 is GitHub's max page size and at or above GitHub's own limits
// on sub-issues and dependencies per issue. hasNextPage lets the caller detect
// overflow and skip persisting a truncated snapshot.
const issueRelationsFragment = `
        parent { number repository { nameWithOwner } }
        subIssues(first: 100) {
          pageInfo { hasNextPage }
          nodes { number repository { nameWithOwner } }
        }
        blockedBy(first: 100) {
          pageInfo { hasNextPage }
          nodes { number repository { nameWithOwner } }
        }
        blocking(first: 100) {
          pageInfo { hasNextPage }
          nodes { number repository { nameWithOwner } }
        }
`

var projectsForIssueQuery = `
query($owner: String!, $name: String!, $number: Int!) {
  repository(owner: $owner, name: $name) {
    issueOrPullRequest(number: $number) {
      ... on Issue {
        issueType { name }
` + issueFieldValuesFragment + issueFieldChangesFragment + issueRelationsFragment + projectItemsFragment + `
      }
      ... on PullRequest {
` + projectItemsFragment + `
      }
    }
  }
}
`

// ResolveContentNodeID resolves a GitHub GraphQL node ID (e.g. "I_kwDO...")
// to an (owner, repo, number) triple. Returns ("", "", 0) if unresolvable.
// The httpClient must be authenticated with GitHub.
func (c *Corpus) ResolveContentNodeID(ctx context.Context, httpClient *http.Client, nodeID string) (owner, repo string, number int32, err error) {
	c.initGithub()
	// Use any watched repo to create a minimal poller for the GraphQL request.
	var gr *GitHubRepo
	for _, r := range c.github.repos {
		gr = r
		break
	}
	if gr == nil {
		return "", "", 0, fmt.Errorf("no repos tracked")
	}
	p := &githubRepoPoller{c: c, gr: gr, client: httpClient}
	return p.resolveContentNodeID(ctx, nodeID)
}

// resolveContentNodeID resolves a GitHub GraphQL node ID (e.g. "I_kwDO...")
// to an (owner, repo, number) triple. Returns ("", "", 0) if unresolvable.
func (p *githubRepoPoller) resolveContentNodeID(ctx context.Context, nodeID string) (owner, repo string, number int32, err error) {
	var result struct {
		Node struct {
			Number     int `json:"number"`
			Repository struct {
				Owner struct {
					Login string `json:"login"`
				} `json:"owner"`
				Name string `json:"name"`
			} `json:"repository"`
		} `json:"node"`
	}
	if _, err := p.graphqlRequest(ctx, resolveNodeQuery, map[string]any{
		"id": nodeID,
	}, &result); err != nil {
		return "", "", 0, err
	}
	n := result.Node
	if n.Number == 0 {
		return "", "", 0, nil
	}
	return n.Repository.Owner.Login, n.Repository.Name, int32(n.Number), nil
}

const resolveNodeQuery = `
query($id: ID!) {
  node(id: $id) {
    ... on Issue {
      number
      repository { owner { login } name }
    }
    ... on PullRequest {
      number
      repository { owner { login } name }
    }
  }
}
`
