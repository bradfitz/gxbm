// Copyright 2017 The Go Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package maintner

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/bradfitz/gxbm/maintner/maintpb"
	"github.com/google/go-github/v74/github"
	"golang.org/x/oauth2"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestParseGithubEvents(t *testing.T) {
	tests := []struct {
		name string                    // test
		j    string                    // JSON from Github API
		e    *GitHubIssueEvent         // in-memory
		p    *maintpb.GithubIssueEvent // on disk
	}{
		{
			name: "labeled",
			j: `{
    "id": 998144526,
    "url": "https://api.github.com/repos/bradfitz/go-issue-mirror/issues/events/998144526",
    "actor": {
      "login": "bradfitz",
      "id": 2621
    },
    "event": "labeled",
    "commit_id": null,
    "commit_url": null,
    "created_at": "2017-03-13T22:39:28Z",
    "label": {
      "name": "enhancement",
      "color": "84b6eb"
    }
  }
`,
			e: &GitHubIssueEvent{
				ID:      998144526,
				Type:    "labeled",
				Created: t3339("2017-03-13T22:39:28Z"),
				Actor: &GitHubUser{
					ID:    2621,
					Login: "bradfitz",
				},
				Label: "enhancement",
			},
			p: &maintpb.GithubIssueEvent{
				Id:        998144526,
				EventType: "labeled",
				ActorId:   2621,
				Created:   p3339("2017-03-13T22:39:28Z"),
				Label:     &maintpb.GithubLabel{Name: "enhancement"},
			},
		},

		{
			name: "unlabeled",
			j: `{
    "id": 998144526,
    "url": "https://api.github.com/repos/bradfitz/go-issue-mirror/issues/events/998144526",
    "actor": {
      "login": "bradfitz",
      "id": 2621
    },
    "event": "unlabeled",
    "commit_id": null,
    "commit_url": null,
    "created_at": "2017-03-13T22:39:28Z",
    "label": {
      "name": "enhancement",
      "color": "84b6eb"
    }
  }
`,
			e: &GitHubIssueEvent{
				ID:      998144526,
				Type:    "unlabeled",
				Created: t3339("2017-03-13T22:39:28Z"),
				Actor: &GitHubUser{
					ID:    2621,
					Login: "bradfitz",
				},
				Label: "enhancement",
			},
			p: &maintpb.GithubIssueEvent{
				Id:        998144526,
				EventType: "unlabeled",
				ActorId:   2621,
				Created:   p3339("2017-03-13T22:39:28Z"),
				Label:     &maintpb.GithubLabel{Name: "enhancement"},
			},
		},

		{
			name: "milestoned",
			j: `{
    "id": 998144529,
    "url": "https://api.github.com/repos/bradfitz/go-issue-mirror/issues/events/998144529",
    "actor": {
      "login": "bradfitz",
      "id": 2621
    },
    "event": "milestoned",
    "commit_id": null,
    "commit_url": null,
    "created_at": "2017-03-13T22:39:28Z",
    "milestone": {
      "title": "World Domination"
    }}`,
			e: &GitHubIssueEvent{
				ID:      998144529,
				Type:    "milestoned",
				Created: t3339("2017-03-13T22:39:28Z"),
				Actor: &GitHubUser{
					ID:    2621,
					Login: "bradfitz",
				},
				Milestone: "World Domination",
			},
			p: &maintpb.GithubIssueEvent{
				Id:        998144529,
				EventType: "milestoned",
				ActorId:   2621,
				Created:   p3339("2017-03-13T22:39:28Z"),
				Milestone: &maintpb.GithubMilestone{Title: "World Domination"},
			},
		},

		{
			name: "demilestoned",
			j: `{
    "id": 998144529,
    "url": "https://api.github.com/repos/bradfitz/go-issue-mirror/issues/events/998144529",
    "actor": {
      "login": "bradfitz",
      "id": 2621
    },
    "event": "demilestoned",
    "commit_id": null,
    "commit_url": null,
    "created_at": "2017-03-13T22:39:28Z",
    "milestone": {
      "title": "World Domination"
    }}`,
			e: &GitHubIssueEvent{
				ID:      998144529,
				Type:    "demilestoned",
				Created: t3339("2017-03-13T22:39:28Z"),
				Actor: &GitHubUser{
					ID:    2621,
					Login: "bradfitz",
				},
				Milestone: "World Domination",
			},
			p: &maintpb.GithubIssueEvent{
				Id:        998144529,
				EventType: "demilestoned",
				ActorId:   2621,
				Created:   p3339("2017-03-13T22:39:28Z"),
				Milestone: &maintpb.GithubMilestone{Title: "World Domination"},
			},
		},

		{
			name: "assigned",
			j: `{
    "id": 998144530,
    "url": "https://api.github.com/repos/bradfitz/go-issue-mirror/issues/events/998144530",
    "actor": {
      "login": "bradfitz",
      "id": 2621
    },
    "event": "assigned",
    "commit_id": null,
    "commit_url": null,
    "created_at": "2017-03-13T22:39:28Z",
    "assignee": {
      "login": "bradfitz",
      "id": 2621
    },
    "assigner": {
      "login": "bradfitz",
      "id": 2621
    }}`,
			e: &GitHubIssueEvent{
				ID:      998144530,
				Type:    "assigned",
				Created: t3339("2017-03-13T22:39:28Z"),
				Actor: &GitHubUser{
					ID:    2621,
					Login: "bradfitz",
				},
				Assignee: &GitHubUser{
					ID:    2621,
					Login: "bradfitz",
				},
				Assigner: &GitHubUser{
					ID:    2621,
					Login: "bradfitz",
				},
			},
			p: &maintpb.GithubIssueEvent{
				Id:         998144530,
				EventType:  "assigned",
				ActorId:    2621,
				Created:    p3339("2017-03-13T22:39:28Z"),
				AssigneeId: 2621,
				AssignerId: 2621,
			},
		},

		{
			name: "unassigned",
			j: `{
    "id": 1000077586,
    "url": "https://api.github.com/repos/bradfitz/go-issue-mirror/issues/events/1000077586",
    "actor": {
      "login": "dmitshur",
      "id": 1924134
    },
    "event": "unassigned",
    "commit_id": null,
    "commit_url": null,
    "created_at": "2017-03-15T00:31:42Z",
    "assignee": {
      "login": "dmitshur",
      "id": 1924134
    },
    "assigner": {
      "login": "bradfitz",
      "id": 2621
    }
  }`,
			e: &GitHubIssueEvent{
				ID:      1000077586,
				Type:    "unassigned",
				Created: t3339("2017-03-15T00:31:42Z"),
				Actor: &GitHubUser{
					ID:    1924134,
					Login: "dmitshur",
				},
				Assignee: &GitHubUser{
					ID:    1924134,
					Login: "dmitshur",
				},
				Assigner: &GitHubUser{
					ID:    2621,
					Login: "bradfitz",
				},
			},
			p: &maintpb.GithubIssueEvent{
				Id:         1000077586,
				EventType:  "unassigned",
				ActorId:    1924134,
				Created:    p3339("2017-03-15T00:31:42Z"),
				AssigneeId: 1924134,
				AssignerId: 2621,
			},
		},

		{
			name: "locked",
			j: `{
    "id": 998144646,
    "url": "https://api.github.com/repos/bradfitz/go-issue-mirror/issues/events/998144646",
    "actor": {
      "login": "bradfitz",
      "id": 2621
    },
    "event": "locked",
    "commit_id": null,
    "commit_url": null,
    "created_at": "2017-03-13T22:39:36Z",
    "lock_reason": "off-topic"
  }`,
			e: &GitHubIssueEvent{
				ID:      998144646,
				Type:    "locked",
				Created: t3339("2017-03-13T22:39:36Z"),
				Actor: &GitHubUser{
					ID:    2621,
					Login: "bradfitz",
				},
			},
			p: &maintpb.GithubIssueEvent{
				Id:        998144646,
				EventType: "locked",
				ActorId:   2621,
				Created:   p3339("2017-03-13T22:39:36Z"),
			},
		},

		{
			name: "unlocked",
			j: `{
    "id": 1000014895,
    "url": "https://api.github.com/repos/bradfitz/go-issue-mirror/issues/events/1000014895",
    "actor": {
      "login": "bradfitz",
      "id": 2621
    },
    "event": "unlocked",
    "commit_id": null,
    "commit_url": null,
    "created_at": "2017-03-14T23:26:21Z"
 }`,
			e: &GitHubIssueEvent{
				ID:      1000014895,
				Type:    "unlocked",
				Created: t3339("2017-03-14T23:26:21Z"),
				Actor: &GitHubUser{
					ID:    2621,
					Login: "bradfitz",
				},
			},
			p: &maintpb.GithubIssueEvent{
				Id:        1000014895,
				EventType: "unlocked",
				ActorId:   2621,
				Created:   p3339("2017-03-14T23:26:21Z"),
			},
		},

		{
			name: "closed",
			j: `  {
    "id": 1006040931,
    "url": "https://api.github.com/repos/bradfitz/go-issue-mirror/issues/events/1006040931",
    "actor": {
      "login": "bradfitz",
      "id": 2621
    },
    "event": "closed",
    "commit_id": "e4d70f7e8892f024e4ed3e8b99ee6c5a9f16e126",
    "commit_url": "https://api.github.com/repos/bradfitz/go-issue-mirror/commits/e4d70f7e8892f024e4ed3e8b99ee6c5a9f16e126",
    "created_at": "2017-03-19T23:40:33Z"
  }`,
			e: &GitHubIssueEvent{
				ID:      1006040931,
				Type:    "closed",
				Created: t3339("2017-03-19T23:40:33Z"),
				Actor: &GitHubUser{
					ID:    2621,
					Login: "bradfitz",
				},
				CommitID:  "e4d70f7e8892f024e4ed3e8b99ee6c5a9f16e126",
				CommitURL: "https://api.github.com/repos/bradfitz/go-issue-mirror/commits/e4d70f7e8892f024e4ed3e8b99ee6c5a9f16e126",
			},
			p: &maintpb.GithubIssueEvent{
				Id:        1006040931,
				EventType: "closed",
				ActorId:   2621,
				Created:   p3339("2017-03-19T23:40:33Z"),
				Commit: &maintpb.GithubCommit{
					Owner:    "bradfitz",
					Repo:     "go-issue-mirror",
					CommitId: "e4d70f7e8892f024e4ed3e8b99ee6c5a9f16e126",
				},
			},
		},

		{
			name: "reopened",
			j: `{
    "id": 1000014895,
    "url": "https://api.github.com/repos/bradfitz/go-issue-mirror/issues/events/1000014895",
    "actor": {
      "login": "bradfitz",
      "id": 2621
    },
    "event": "reopened",
    "commit_id": null,
    "commit_url": null,
    "created_at": "2017-03-14T23:26:21Z"
 }`,
			e: &GitHubIssueEvent{
				ID:      1000014895,
				Type:    "reopened",
				Created: t3339("2017-03-14T23:26:21Z"),
				Actor: &GitHubUser{
					ID:    2621,
					Login: "bradfitz",
				},
			},
			p: &maintpb.GithubIssueEvent{
				Id:        1000014895,
				EventType: "reopened",
				ActorId:   2621,
				Created:   p3339("2017-03-14T23:26:21Z"),
			},
		},

		{
			name: "referenced",
			j: `{
    "id": 1006040930,
    "url": "https://api.github.com/repos/bradfitz/go-issue-mirror/issues/events/1006040930",
    "actor": {
      "login": "bradfitz",
      "id": 2621
    },
    "event": "referenced",
    "commit_id": "e4d70f7e8892f024e4ed3e8b99ee6c5a9f16e126",
    "commit_url": "https://api.github.com/repos/bradfitz/go-issue-mirror/commits/e4d70f7e8892f024e4ed3e8b99ee6c5a9f16e126",
    "created_at": "2017-03-19T23:40:32Z"
  }`,
			e: &GitHubIssueEvent{
				ID:      1006040930,
				Type:    "referenced",
				Created: t3339("2017-03-19T23:40:32Z"),
				Actor: &GitHubUser{
					ID:    2621,
					Login: "bradfitz",
				},
				CommitID:  "e4d70f7e8892f024e4ed3e8b99ee6c5a9f16e126",
				CommitURL: "https://api.github.com/repos/bradfitz/go-issue-mirror/commits/e4d70f7e8892f024e4ed3e8b99ee6c5a9f16e126",
			},
			p: &maintpb.GithubIssueEvent{
				Id:        1006040930,
				EventType: "referenced",
				ActorId:   2621,
				Created:   p3339("2017-03-19T23:40:32Z"),
				Commit: &maintpb.GithubCommit{
					Owner:    "bradfitz",
					Repo:     "go-issue-mirror",
					CommitId: "e4d70f7e8892f024e4ed3e8b99ee6c5a9f16e126",
				},
			},
		},

		{
			name: "renamed",
			j: `{
    "id": 1006107803,
    "url": "https://api.github.com/repos/bradfitz/go-issue-mirror/issues/events/1006107803",
    "actor": {
      "login": "bradfitz",
      "id": 2621
    },
    "event": "renamed",
    "commit_id": null,
    "commit_url": null,
    "created_at": "2017-03-20T02:53:43Z",
    "rename": {
      "from": "test-2",
      "to": "test-2 new name"
    }
  }`,
			e: &GitHubIssueEvent{
				ID:      1006107803,
				Type:    "renamed",
				Created: t3339("2017-03-20T02:53:43Z"),
				Actor: &GitHubUser{
					ID:    2621,
					Login: "bradfitz",
				},
				From: "test-2",
				To:   "test-2 new name",
			},
			p: &maintpb.GithubIssueEvent{
				Id:         1006107803,
				EventType:  "renamed",
				ActorId:    2621,
				Created:    p3339("2017-03-20T02:53:43Z"),
				RenameFrom: "test-2",
				RenameTo:   "test-2 new name",
			},
		},

		{
			name: "Extra Unknown JSON",
			j: `{
    "id": 998144526,
    "url": "https://api.github.com/repos/bradfitz/go-issue-mirror/issues/events/998144526",
    "actor": {
      "login": "bradfitz",
      "id": 2621
    },
    "event": "labeled",
    "commit_id": null,
    "commit_url": null,
    "created_at": "2017-03-13T22:39:28Z",
    "label": {
      "name": "enhancement",
      "color": "84b6eb"
    },
    "random_new_field": "some new thing that GitHub API may add"
  }
`,
			e: &GitHubIssueEvent{
				ID:      998144526,
				Type:    "labeled",
				Created: t3339("2017-03-13T22:39:28Z"),
				Actor: &GitHubUser{
					ID:    2621,
					Login: "bradfitz",
				},
				Label:     "enhancement",
				OtherJSON: `{"random_new_field":"some new thing that GitHub API may add"}`,
			},
			p: &maintpb.GithubIssueEvent{
				Id:        998144526,
				EventType: "labeled",
				ActorId:   2621,
				Created:   p3339("2017-03-13T22:39:28Z"),
				Label:     &maintpb.GithubLabel{Name: "enhancement"},
				OtherJson: []byte(`{"random_new_field":"some new thing that GitHub API may add"}`),
			},
		},
	}

	var eventTypes []string

	for _, tt := range tests {
		evts, err := parseGithubEvents(strings.NewReader("[" + tt.j + "]"))
		if err != nil {
			t.Errorf("%s: parse JSON: %v", tt.name, err)
			continue
		}
		if len(evts) != 1 {
			t.Errorf("%s: parse JSON = %v entries; want 1", tt.name, len(evts))
			continue
		}
		gote := evts[0]
		if !reflect.DeepEqual(gote, tt.e) {
			t.Errorf("%s: JSON -> githubEvent differs: %v", tt.name, DeepDiff(gote, tt.e))
			continue
		}
		eventTypes = append(eventTypes, gote.Type)

		gotp := gote.Proto()
		if !reflect.DeepEqual(gotp, tt.p) {
			t.Errorf("%s: githubEvent -> proto differs: %v", tt.name, DeepDiff(gotp, tt.p))
			continue
		}

		var c Corpus
		c.initGithub()
		c.github.getOrCreateUserID(2621).Login = "bradfitz"
		c.github.getOrCreateUserID(1924134).Login = "dmitshur"
		gr := c.github.getOrCreateRepo("foowner", "bar")
		e2 := gr.newGithubEvent(gotp)

		if !reflect.DeepEqual(e2, tt.e) {
			t.Errorf("%s: proto -> githubEvent differs: %v", tt.name, DeepDiff(e2, tt.e))
			continue
		}
	}

	t.Logf("Tested event types: %q", eventTypes)
}

func TestParseMultipleGithubEvents(t *testing.T) {
	content, err := os.ReadFile(filepath.Join("testdata", "TestParseMultipleGithubEvents.json"))
	if err != nil {
		t.Errorf("error while loading testdata: %s\n", err.Error())
	}
	evts, err := parseGithubEvents(strings.NewReader(string(content)))
	if err != nil {
		t.Errorf("error was not expected: %s\n", err.Error())
	}
	if len(evts) != 7 {
		t.Errorf("there should have been three events. was: %d\n", len(evts))
	}
	lastEvent := evts[len(evts)-1]
	if lastEvent.Type != "closed" {
		t.Errorf("the last event's type should have been closed. was: %s\n", lastEvent.Type)
	}
}

func TestParseMultipleGithubEventsWithForeach(t *testing.T) {
	issue := &GitHubIssue{
		PullRequest: &GitHubPullRequest{},
		events: map[int64]*GitHubIssueEvent{
			0: &GitHubIssueEvent{
				Type: "labelled",
			},
			1: &GitHubIssueEvent{
				Type: "milestone",
			},
			2: &GitHubIssueEvent{
				Type: "closed",
			},
		},
	}
	eventTypes := []string{"closed", "labelled", "milestone"}
	gatheredTypes := make([]string, 0)
	issue.ForeachEvent(func(e *GitHubIssueEvent) error {
		gatheredTypes = append(gatheredTypes, e.Type)
		return nil
	})
	sort.Strings(gatheredTypes)
	if !reflect.DeepEqual(eventTypes, gatheredTypes) {
		t.Fatalf("want event types: %v; got: %v\n", eventTypes, gatheredTypes)
	}
}

type ClientMock struct {
	err        error
	status     string
	statusCode int
	testdata   string
}

var timesDoWasCalled = 0

func (c *ClientMock) Do(req *http.Request) (*http.Response, error) {
	if len(c.testdata) < 1 {
		c.testdata = "TestParseMultipleGithubEvents.json"
	}
	timesDoWasCalled++
	content, _ := os.ReadFile(filepath.Join("testdata", c.testdata))
	headers := make(http.Header, 0)
	t := time.Now()
	var b []byte
	headers["Date"] = []string{string(t.AppendFormat(b, "Mon Jan _2 15:04:05 2006"))}
	return &http.Response{
		Body:       io.NopCloser(bytes.NewReader(content)),
		Status:     c.status,
		StatusCode: c.statusCode,
		Header:     headers,
	}, c.err
}

type MockLogger struct {
}

var eventLog = make([]string, 0)

func (m *MockLogger) Log(mut *maintpb.Mutation) error {
	for _, e := range mut.GithubIssue.Event {
		eventLog = append(eventLog, e.EventType)
	}
	return nil
}

func TestSyncEvents(t *testing.T) {
	var c Corpus
	c.initGithub()
	c.mutationLogger = &MockLogger{}
	gr := c.github.getOrCreateRepo("foowner", "bar")
	issue := &GitHubIssue{
		ID:          1001,
		PullRequest: &GitHubPullRequest{},
		events:      map[int64]*GitHubIssueEvent{},
	}
	gr.issues = map[int32]*GitHubIssue{
		1001: issue,
	}
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		rw.Write([]byte("OK"))
	}))
	defer server.Close()
	p := &githubRepoPoller{
		c:             &c,
		tokenSource:   oauth2.StaticTokenSource(&oauth2.Token{AccessToken: "foobar"}),
		gr:            gr,
		githubDirect:  github.NewClient(server.Client()),
		githubCaching: github.NewClient(server.Client()),
	}
	t.Run("successful sync", func(t2 *testing.T) {
		defer func() { eventLog = make([]string, 0) }()
		timesDoWasCalled = 0
		ctx := context.Background()
		p.client = &ClientMock{
			status:     "OK",
			statusCode: http.StatusOK,
			err:        nil,
			testdata:   "TestParseMultipleGithubEvents.json",
		}
		err := p.syncEventsOnIssue(ctx, int32(issue.ID), false)
		if err != nil {
			t2.Error(err)
		}
		want := []string{"labeled", "labeled", "labeled", "labeled", "labeled", "milestoned", "closed"}
		if !reflect.DeepEqual(want, eventLog) {
			t2.Errorf("want: %v; got: %v\n", want, eventLog)
		}

		wantTimesCalled := 1
		if timesDoWasCalled != wantTimesCalled {
			t.Errorf("client.Do should have been called %d times. got: %d\n", wantTimesCalled, timesDoWasCalled)
		}
	})
	t.Run("successful sync missing milestones", func(t2 *testing.T) {
		defer func() { eventLog = make([]string, 0) }()
		timesDoWasCalled = 0
		ctx := context.Background()
		p.client = &ClientMock{
			status:     "OK",
			statusCode: http.StatusOK,
			err:        nil,
			testdata:   "TestMissingMilestoneEvents.json",
		}
		err := p.syncEventsOnIssue(ctx, int32(issue.ID), false)
		if err != nil {
			t2.Error(err)
		}
		want := []string{"mentioned", "subscribed", "mentioned", "subscribed", "assigned", "labeled", "labeled", "milestoned", "renamed", "demilestoned", "milestoned"}
		sort.Strings(want)
		sort.Strings(eventLog)
		if !reflect.DeepEqual(want, eventLog) {
			t2.Errorf("want: %v; got: %v\n", want, eventLog)
		}

		wantTimesCalled := 1
		if timesDoWasCalled != wantTimesCalled {
			t.Errorf("client.Do should have been called %d times. got: %d\n", wantTimesCalled, timesDoWasCalled)
		}
	})
}

func TestSyncMultipleConsecutiveEvents(t *testing.T) {
	var c Corpus
	c.initGithub()
	c.mutationLogger = &MockLogger{}
	gr := c.github.getOrCreateRepo("foowner", "bar")
	issue := &GitHubIssue{
		ID:          1001,
		PullRequest: &GitHubPullRequest{},
		events:      map[int64]*GitHubIssueEvent{},
	}
	gr.issues = map[int32]*GitHubIssue{
		1001: issue,
	}
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		rw.Write([]byte("OK"))
	}))
	defer server.Close()
	p := &githubRepoPoller{
		c:             &c,
		tokenSource:   oauth2.StaticTokenSource(&oauth2.Token{AccessToken: "foobar"}),
		gr:            gr,
		githubDirect:  github.NewClient(server.Client()),
		githubCaching: github.NewClient(server.Client()),
	}
	t.Run("successful sync", func(t2 *testing.T) {
		defer func() { eventLog = make([]string, 0) }()
		timesDoWasCalled = 0
		ctx := context.Background()
		for i := 1; i < 5; i++ {
			testdata := fmt.Sprintf("TestParseMultipleGithubEvents_p%d.json", i)
			p.client = &ClientMock{
				status:     "OK",
				statusCode: http.StatusOK,
				err:        nil,
				testdata:   testdata,
			}
			err := p.syncEventsOnIssue(ctx, int32(issue.ID), false)
			if err != nil {
				t2.Fatal(err)
			}
		}

		want := []string{"labeled", "labeled", "labeled", "labeled", "labeled", "milestoned", "closed"}
		if !reflect.DeepEqual(want, eventLog) {
			t2.Errorf("want: %v; got: %v\n", want, eventLog)
		}

		wantTimesCalled := 4
		if timesDoWasCalled != wantTimesCalled {
			t.Errorf("client.Do should have been called %d times. got: %d\n", wantTimesCalled, timesDoWasCalled)
		}
	})
}

func TestParseGitHubReviews(t *testing.T) {
	tests := []struct {
		name string                // test
		j    string                // JSON from Github API
		e    *GitHubReview         // in-memory
		p    *maintpb.GithubReview // on disk
	}{
		{
			name: "Approved",
			j: `{
				"id": 123456,
				"node_id": "548913adsafas84asdf48a",
				"user": {
					"login": "bradfitz",
					"id": 2621
				},
				"body": "I approve this commit",
				"state": "APPROVED",
				"html_url": "https://github.com/bradfitz/go-issue-mirror/pull/21",
				"pull_request_url": "https://github.com/bradfitz/go-issue-mirror/pull/21",
				"author_association": "CONTRIBUTOR",
				"_links":{
					"html":{
						"href": "https://github.com/bradfitz/go-issue-mirror/pull/21"
					},
					"pull_request":{
						"href": "https://github.com/bradfitz/go-issue-mirror/pull/21"
					}
				},
				"submitted_at": "2018-03-22T00:26:48Z",
				"commit_id" : "e4d70f7e8892f024e4ed3e8b99ee6c5a9f16e126"
				}`,
			e: &GitHubReview{
				ID: 123456,
				Actor: &GitHubUser{
					ID:    2621,
					Login: "bradfitz",
				},
				Body:             "I approve this commit",
				State:            "APPROVED",
				CommitID:         "e4d70f7e8892f024e4ed3e8b99ee6c5a9f16e126",
				ActorAssociation: "CONTRIBUTOR",
				Created:          t3339("2018-03-22T00:26:48Z"),
			},
			p: &maintpb.GithubReview{
				Id:               123456,
				ActorId:          2621,
				Body:             "I approve this commit",
				State:            "APPROVED",
				CommitId:         "e4d70f7e8892f024e4ed3e8b99ee6c5a9f16e126",
				ActorAssociation: "CONTRIBUTOR",
				Created:          p3339("2018-03-22T00:26:48Z"),
			},
		},
		{
			name: "Extra Unknown JSON",
			j: `{
				"id": 123456,
				"node_id": "548913adsafas84asdf48a",
				"user": {
					"login": "bradfitz",
					"id": 2621
				},
				"body": "I approve this commit",
				"state": "APPROVED",
				"html_url": "https://github.com/bradfitz/go-issue-mirror/pull/21",
				"pull_request_url": "https://github.com/bradfitz/go-issue-mirror/pull/21",
				"author_association": "CONTRIBUTOR",
				"_links":{
					"html":{
						"href": "https://github.com/bradfitz/go-issue-mirror/pull/21"
					},
					"pull_request":{
						"href": "https://github.com/bradfitz/go-issue-mirror/pull/21"
					}
				},
				"submitted_at": "2018-03-22T00:26:48Z",
				"commit_id" : "e4d70f7e8892f024e4ed3e8b99ee6c5a9f16e126",
				"random_new_field": "some new thing that GitHub API may add"
				}`,
			e: &GitHubReview{
				ID: 123456,
				Actor: &GitHubUser{
					ID:    2621,
					Login: "bradfitz",
				},
				Body:             "I approve this commit",
				State:            "APPROVED",
				CommitID:         "e4d70f7e8892f024e4ed3e8b99ee6c5a9f16e126",
				ActorAssociation: "CONTRIBUTOR",
				Created:          t3339("2018-03-22T00:26:48Z"),
				OtherJSON:        `{"random_new_field":"some new thing that GitHub API may add"}`,
			},
			p: &maintpb.GithubReview{
				Id:               123456,
				ActorId:          2621,
				Body:             "I approve this commit",
				State:            "APPROVED",
				CommitId:         "e4d70f7e8892f024e4ed3e8b99ee6c5a9f16e126",
				ActorAssociation: "CONTRIBUTOR",
				Created:          p3339("2018-03-22T00:26:48Z"),
				OtherJson:        []byte(`{"random_new_field":"some new thing that GitHub API may add"}`),
			},
		},
	}

	for _, tt := range tests {
		evts, err := parseGithubReviews(strings.NewReader("[" + tt.j + "]"))
		if err != nil {
			t.Errorf("%s: parse JSON: %v", tt.name, err)
			continue
		}
		if len(evts) != 1 {
			t.Errorf("%s: parse JSON = %v entries; want 1", tt.name, len(evts))
			continue
		}
		gote := evts[0]
		if !reflect.DeepEqual(gote, tt.e) {
			t.Errorf("%s: JSON -> githubReviewEvent differs: %v", tt.name, DeepDiff(gote, tt.e))
			continue
		}

		gotp := gote.Proto()
		if !reflect.DeepEqual(gotp, tt.p) {
			t.Errorf("%s: githubReviewEvent -> proto differs: %v", tt.name, DeepDiff(gotp, tt.p))
			continue
		}

		var c Corpus
		c.initGithub()
		c.github.getOrCreateUserID(2621).Login = "bradfitz"
		c.github.getOrCreateUserID(1924134).Login = "dmitshur"
		gr := c.github.getOrCreateRepo("foowner", "bar")
		e2 := gr.newGithubReview(gotp)

		if !reflect.DeepEqual(e2, tt.e) {
			t.Errorf("%s: proto -> githubReviewEvent differs: %v", tt.name, DeepDiff(e2, tt.e))
			continue
		}
	}
}

func TestForeachRepo(t *testing.T) {
	tests := []struct {
		name    string
		issue   *GitHubIssue
		want    []string
		wantErr error
	}{
		{
			name: "Skips non-PullRequests",
			issue: &GitHubIssue{
				PullRequest: nil,
			},
			want:    []string{},
			wantErr: nil,
		},
		{
			name: "Processes Multiple in Order",
			issue: &GitHubIssue{
				PullRequest: &GitHubPullRequest{},
				reviews: map[int64]*GitHubReview{
					0: &GitHubReview{
						Body:    "Second",
						Created: t3339("2018-04-22T00:26:48Z"),
					},
					1: &GitHubReview{
						Body:    "First",
						Created: t3339("2018-03-22T00:26:48Z"),
					},
				},
			},
			want:    []string{"First", "Second"},
			wantErr: nil,
		},
		{
			name: "Will Error",
			issue: &GitHubIssue{
				PullRequest: &GitHubPullRequest{},
				reviews: map[int64]*GitHubReview{
					0: &GitHubReview{
						Body: "Fail",
					},
				},
			},
			want:    []string{},
			wantErr: fmt.Errorf("Planned Failure"),
		},
		{
			name: "Will Error Late",
			issue: &GitHubIssue{
				PullRequest: &GitHubPullRequest{},
				reviews: map[int64]*GitHubReview{
					0: &GitHubReview{
						Body:    "First Event",
						Created: t3339("2018-03-22T00:26:48Z"),
					},
					1: &GitHubReview{
						Body:    "Fail",
						Created: t3339("2018-04-22T00:26:48Z"),
					},
					2: &GitHubReview{
						Body:    "Third Event",
						Created: t3339("2018-05-22T00:26:48Z"),
					},
				},
			},
			want:    []string{"First Event"},
			wantErr: fmt.Errorf("Planned Failure"),
		}}

	for _, tt := range tests {
		got := make([]string, 0)

		err := tt.issue.ForeachReview(func(r *GitHubReview) error {
			if r.Body == "Fail" {
				return fmt.Errorf("Planned Failure")
			}
			got = append(got, r.Body)
			return nil
		})

		if !equalError(tt.wantErr, err) {
			t.Errorf("%s: ForeachReview errs differ. got: %s, want: %s", tt.name, err, tt.wantErr)
		}

		if !reflect.DeepEqual(got, tt.want) {
			t.Errorf("%s: ForeachReview calls differ. got: %s want: %s", tt.name, got, tt.want)
		}
	}

	t.Log("Tested Reviews")
}

// equalError reports whether errors a and b are considered equal.
// They're equal if both are nil, or both are not nil and a.Error() == b.Error().
func equalError(a, b error) bool {
	return a == nil && b == nil || a != nil && b != nil && a.Error() == b.Error()
}

func TestCacheableURL(t *testing.T) {
	tests := []struct {
		v    string
		want bool
	}{
		{"https://api.github.com/repos/OWNER/RePO/milestones?page=1", true},
		{"https://api.github.com/repos/OWNER/RePO/milestones?page=2", false},
		{"https://api.github.com/repos/OWNER/RePO/milestones?", false},
		{"https://api.github.com/repos/OWNER/RePO/milestones", false},

		{"https://api.github.com/repos/OWNER/RePO/labels?page=1", true},
		{"https://api.github.com/repos/OWNER/RePO/labels?page=2", false},
		{"https://api.github.com/repos/OWNER/RePO/labels?", false},
		{"https://api.github.com/repos/OWNER/RePO/labels", false},

		{"https://api.github.com/repos/OWNER/RePO/foos?page=1", false},

		{"https://api.github.com/repos/OWNER/RePO/issues?page=1", false},
		{"https://api.github.com/repos/OWNER/RePO/issues?page=1&sort=updated&direction=desc", true},
	}

	for _, tt := range tests {
		got := cacheableURL(tt.v)
		if got != tt.want {
			t.Errorf("cacheableURL(%q) = %v; want %v", tt.v, got, tt.want)
		}
	}
}

func t3339(s string) time.Time {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		panic(err)
	}
	return t.UTC()
}

func p3339(s string) *timestamppb.Timestamp {
	return timestamppb.New(t3339(s))
}

func TestParseGithubRefs(t *testing.T) {
	tests := []struct {
		gerritProj string // "go.googlesource.com/go", etc
		msg        string
		want       []string
	}{
		{"go.googlesource.com/go", "\nFixes #1234\n", []string{"golang/go#1234"}},
		{"go.googlesource.com/go", "Fixes #1234\n", []string{"golang/go#1234"}},
		{"go.googlesource.com/go", "Fixes #1234", []string{"golang/go#1234"}},
		{"go.googlesource.com/go", "Fixes golang/go#1234", []string{"golang/go#1234"}},
		{"go.googlesource.com/go", "Fixes golang/go#1234\n", []string{"golang/go#1234"}},
		{"go.googlesource.com/go", "Fixes golang/go#1234.", []string{"golang/go#1234"}},
		{"go.googlesource.com/go", "Mention issue #1234 a second time.\n\nFixes #1234.", []string{"golang/go#1234"}},
		{"go.googlesource.com/go", "Mention issue #1234 a second time.\n\nFixes #1234.\nUpdates #1235.", []string{"golang/go#1234", "golang/go#1235"}},
		{"go.googlesource.com/net", "Fixes golang/go#1234.", []string{"golang/go#1234"}},
		{"go.googlesource.com/net", "Fixes #1234", nil},
	}
	for _, tt := range tests {
		c := new(Corpus)
		var got []string
		for _, ref := range c.parseGithubRefs(tt.gerritProj, tt.msg) {
			got = append(got, ref.String())
		}
		if !reflect.DeepEqual(got, tt.want) {
			t.Errorf("parseGithubRefs(%q, %q) = %q; want %q", tt.gerritProj, tt.msg, got, tt.want)
		}
	}
}

func TestProcessMutation_Reactions_IssueBody(t *testing.T) {
	c := new(Corpus)

	// Create an issue.
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:  "golang",
			Repo:   "go",
			Number: 1,
			User:   &maintpb.GithubUser{Id: 1, Login: "user1"},
		},
	})

	// Add reactions.
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:  "golang",
			Repo:   "go",
			Number: 1,
			Reaction: []*maintpb.GithubReaction{
				{Id: 100, UserId: 1, Content: "+1"},
				{Id: 101, UserId: 2, Content: "heart"},
			},
		},
	})

	gi := c.github.repos[GitHubRepoID{"golang", "go"}].issues[1]
	if len(gi.reactions) != 2 {
		t.Fatalf("got %d reactions, want 2", len(gi.reactions))
	}
	if gi.reactions[100].Content != "+1" {
		t.Errorf("reaction 100 content = %q, want +1", gi.reactions[100].Content)
	}
	if gi.reactions[101].Content != "heart" {
		t.Errorf("reaction 101 content = %q, want heart", gi.reactions[101].Content)
	}

	// Remove one reaction.
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:             "golang",
			Repo:              "go",
			Number:            1,
			RemovedReactionId: []int64{100},
		},
	})

	if len(gi.reactions) != 1 {
		t.Fatalf("got %d reactions after removal, want 1", len(gi.reactions))
	}
	if _, ok := gi.reactions[100]; ok {
		t.Error("reaction 100 should have been removed")
	}
	if gi.reactions[101] == nil {
		t.Error("reaction 101 should still exist")
	}
}

func TestProcessMutation_Reactions_Comment(t *testing.T) {
	c := new(Corpus)

	// Create issue with a comment.
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:  "golang",
			Repo:   "go",
			Number: 2,
			User:   &maintpb.GithubUser{Id: 1, Login: "user1"},
			Comment: []*maintpb.GithubIssueCommentMutation{
				{Id: 50, User: &maintpb.GithubUser{Id: 2, Login: "user2"}, Body: "hello"},
			},
		},
	})

	// Add reaction to comment.
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:  "golang",
			Repo:   "go",
			Number: 2,
			Comment: []*maintpb.GithubIssueCommentMutation{
				{
					Id: 50,
					Reaction: []*maintpb.GithubReaction{
						{Id: 200, UserId: 3, Content: "rocket"},
					},
				},
			},
		},
	})

	gc := c.github.repos[GitHubRepoID{"golang", "go"}].issues[2].comments[50]
	if len(gc.reactions) != 1 {
		t.Fatalf("got %d comment reactions, want 1", len(gc.reactions))
	}
	if gc.reactions[200].Content != "rocket" {
		t.Errorf("reaction content = %q, want rocket", gc.reactions[200].Content)
	}

	// Remove it.
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:  "golang",
			Repo:   "go",
			Number: 2,
			Comment: []*maintpb.GithubIssueCommentMutation{
				{
					Id:                50,
					RemovedReactionId: []int64{200},
				},
			},
		},
	})

	if len(gc.reactions) != 0 {
		t.Fatalf("got %d comment reactions after removal, want 0", len(gc.reactions))
	}
}

func TestForeachReaction(t *testing.T) {
	c := new(Corpus)

	// Create issue with reactions.
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:  "golang",
			Repo:   "go",
			Number: 3,
			User:   &maintpb.GithubUser{Id: 1, Login: "user1"},
			Reaction: []*maintpb.GithubReaction{
				{Id: 300, UserId: 1, Content: "+1"},
				{Id: 301, UserId: 2, Content: "heart"},
				{Id: 302, UserId: 3, Content: "-1"},
			},
		},
	})

	gi := c.github.repos[GitHubRepoID{"golang", "go"}].issues[3]
	var got []string
	gi.ForeachReaction(func(r *GitHubReaction) error {
		got = append(got, fmt.Sprintf("%d:%s", r.ID, r.Content))
		return nil
	})
	// All reactions have zero Created time, so sorted by ID.
	want := []string{"300:+1", "301:heart", "302:-1"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("ForeachReaction = %v, want %v", got, want)
	}
}

func TestReactionStatus(t *testing.T) {
	c := new(Corpus)

	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:  "golang",
			Repo:   "go",
			Number: 4,
			User:   &maintpb.GithubUser{Id: 1, Login: "user1"},
		},
	})

	gi := c.github.repos[GitHubRepoID{"golang", "go"}].issues[4]
	if !gi.reactionsSyncedAsOf.IsZero() {
		t.Error("reactionsSyncedAsOf should be zero before any sync")
	}

	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:  "golang",
			Repo:   "go",
			Number: 4,
			ReactionStatus: &maintpb.GithubIssueSyncStatus{
				ServerDate: timestamppb.Now(),
			},
		},
	})

	if gi.reactionsSyncedAsOf.IsZero() {
		t.Error("reactionsSyncedAsOf should be set after reaction_status mutation")
	}
}

func TestProcessMutation_PullRequest(t *testing.T) {
	c := new(Corpus)

	// Create a PR issue.
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:       "golang",
			Repo:        "go",
			Number:      10,
			PullRequest: true,
			User:        &maintpb.GithubUser{Id: 1, Login: "author"},
			Created:     timestamppb.New(t1),
		},
	})

	gi := c.github.repos[GitHubRepoID{"golang", "go"}].issues[10]
	if !gi.IsPullRequest() {
		t.Fatal("expected issue to be a pull request")
	}
	if gi.PullRequest.Issue != gi {
		t.Error("PullRequest.Issue back-pointer not set")
	}

	// Apply PR detail mutation with merge info and branches.
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:           "golang",
			Repo:            "go",
			Number:          10,
			PullRequest:     true,
			Draft:           &maintpb.BoolChange{Val: false},
			Merged:          &maintpb.BoolChange{Val: true},
			MergedAt:        timestamppb.New(t2),
			MergedBy:        &maintpb.GithubUser{Id: 2, Login: "merger"},
			MergeCommitHash: "abc123def456abc123def456abc123def456abc1",
			Head: &maintpb.GithubPullRequestBranch{
				Ref:   "feature-branch",
				Hash:  "1111111111111111111111111111111111111111",
				Owner: "contributor",
				Repo:  "go",
			},
			Base: &maintpb.GithubPullRequestBranch{
				Ref:   "main",
				Hash:  "2222222222222222222222222222222222222222",
				Owner: "golang",
				Repo:  "go",
			},
			PrDetailStatus: &maintpb.GithubIssueSyncStatus{
				ServerDate: timestamppb.Now(),
			},
		},
	})

	pr := gi.PullRequest
	if pr.Draft {
		t.Error("expected Draft to be false")
	}
	if !pr.Merged {
		t.Error("expected Merged to be true")
	}
	if !pr.MergedAt.Equal(t2) {
		t.Errorf("MergedAt = %v; want %v", pr.MergedAt, t2)
	}
	if pr.MergedBy == nil || pr.MergedBy.Login != "merger" {
		t.Errorf("MergedBy = %v; want merger", pr.MergedBy)
	}
	if pr.MergeCommitSHA != "abc123def456abc123def456abc123def456abc1" {
		t.Errorf("MergeCommitSHA = %q", pr.MergeCommitSHA)
	}
	if pr.Head.Ref != "feature-branch" || pr.Head.Owner != "contributor" {
		t.Errorf("Head = %+v", pr.Head)
	}
	if pr.Base.Ref != "main" || pr.Base.Owner != "golang" {
		t.Errorf("Base = %+v", pr.Base)
	}
	if gi.prDetailsSyncedAsOf.IsZero() {
		t.Error("prDetailsSyncedAsOf should be set")
	}
}

func TestProcessMutation_PullRequest_DraftChange(t *testing.T) {
	c := new(Corpus)

	// Create a draft PR.
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:       "golang",
			Repo:        "go",
			Number:      11,
			PullRequest: true,
			User:        &maintpb.GithubUser{Id: 1, Login: "author"},
			Draft:       &maintpb.BoolChange{Val: true},
		},
	})

	gi := c.github.repos[GitHubRepoID{"golang", "go"}].issues[11]
	if !gi.PullRequest.Draft {
		t.Error("expected Draft to be true initially")
	}

	// Mark as ready for review.
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:       "golang",
			Repo:        "go",
			Number:      11,
			PullRequest: true,
			Draft:       &maintpb.BoolChange{Val: false},
		},
	})

	if gi.PullRequest.Draft {
		t.Error("expected Draft to be false after change")
	}
}

func TestProcessMutation_ReviewComments(t *testing.T) {
	c := new(Corpus)

	// Create a PR issue.
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:       "golang",
			Repo:        "go",
			Number:      11,
			PullRequest: true,
			User:        &maintpb.GithubUser{Id: 1, Login: "author"},
			Created:     timestamppb.New(t1),
			Updated:     timestamppb.New(t1),
		},
	})
	gi := c.github.repos[GitHubRepoID{"golang", "go"}].issues[11]

	// Add two review comments (out of chronological order).
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:  "golang",
			Repo:   "go",
			Number: 11,
			ReviewComment: []*maintpb.GithubReviewComment{
				{
					Id:        301,
					User:      &maintpb.GithubUser{Id: 3, Login: "replier"},
					Body:      "second",
					Created:   timestamppb.New(t2),
					Updated:   timestamppb.New(t2),
					ReviewId:  900,
					InReplyTo: 300,
					Path:      "foo/bar.go",
				},
				{
					Id:               300,
					User:             &maintpb.GithubUser{Id: 2, Login: "reviewer"},
					Body:             "first",
					Created:          timestamppb.New(t1),
					Updated:          timestamppb.New(t1),
					ReviewId:         900,
					Path:             "foo/bar.go",
					CommitId:         "1111111111111111111111111111111111111111",
					OriginalCommitId: "1111111111111111111111111111111111111111",
					Line:             10,
					OriginalLine:     10,
					Side:             "RIGHT",
					DiffHunk:         "@@ -1,3 +1,4 @@",
					SubjectType:      "line",
					ActorAssociation: "MEMBER",
				},
			},
		},
	})

	if len(gi.reviewComments) != 2 {
		t.Fatalf("got %d review comments; want 2", len(gi.reviewComments))
	}
	rc := gi.reviewComments[300]
	if rc == nil || rc.User == nil || rc.User.Login != "reviewer" ||
		rc.Body != "first" || rc.Path != "foo/bar.go" || rc.Line != 10 ||
		rc.Side != "RIGHT" || rc.ReviewID != 900 || rc.SubjectType != "line" ||
		rc.ActorAssociation != "MEMBER" {
		t.Errorf("review comment 300 = %+v", rc)
	}
	if got := gi.reviewComments[301]; got == nil || got.InReplyTo != 300 {
		t.Errorf("review comment 301 = %+v; want InReplyTo=300", got)
	}

	// ForeachReviewComment iterates in creation order.
	var order []int64
	gi.ForeachReviewComment(func(rc *GitHubReviewComment) error {
		order = append(order, rc.ID)
		return nil
	})
	if want := []int64{300, 301}; !reflect.DeepEqual(order, want) {
		t.Errorf("iteration order = %v; want %v", order, want)
	}

	// Review comment activity feeds LastModified.
	if got := gi.LastModified(); !got.Equal(t2) {
		t.Errorf("LastModified = %v; want %v", got, t2)
	}

	// A later snapshot of the same comment replaces it wholesale:
	// the body was edited and the comment went outdated (Line reset to 0).
	t3 := t2.Add(time.Hour)
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:  "golang",
			Repo:   "go",
			Number: 11,
			ReviewComment: []*maintpb.GithubReviewComment{{
				Id:               300,
				User:             &maintpb.GithubUser{Id: 2, Login: "reviewer"},
				Body:             "first (edited)",
				Created:          timestamppb.New(t1),
				Updated:          timestamppb.New(t3),
				ReviewId:         900,
				Path:             "foo/bar.go",
				OriginalCommitId: "1111111111111111111111111111111111111111",
				OriginalLine:     10,
				SubjectType:      "line",
			}},
			ReviewCommentStatus: &maintpb.GithubIssueSyncStatus{
				ServerDate: timestamppb.New(t3),
			},
		},
	})

	rc = gi.reviewComments[300]
	if rc.Body != "first (edited)" {
		t.Errorf("Body = %q; want edited body", rc.Body)
	}
	if rc.Line != 0 || rc.CommitID != "" || rc.Side != "" {
		t.Errorf("outdated comment should have Line/CommitID/Side cleared; got %+v", rc)
	}
	if rc.OriginalLine != 10 {
		t.Errorf("OriginalLine = %d; want 10", rc.OriginalLine)
	}
	if !gi.reviewCommentsUpdatedTil.Equal(t3) {
		t.Errorf("reviewCommentsUpdatedTil = %v; want %v", gi.reviewCommentsUpdatedTil, t3)
	}
	if !gi.reviewCommentsSyncedAsOf.Equal(t3) {
		t.Errorf("reviewCommentsSyncedAsOf = %v; want %v", gi.reviewCommentsSyncedAsOf, t3)
	}
	if !gi.reviewCommentsSynced() {
		t.Error("reviewCommentsSynced should be true")
	}
	if got := gi.LastModified(); !got.Equal(t3) {
		t.Errorf("LastModified after edit = %v; want %v", got, t3)
	}

	// Proto round-trip.
	gr := c.github.repos[GitHubRepoID{"golang", "go"}]
	rc2 := gr.newGithubReviewComment(rc.Proto())
	if !reflect.DeepEqual(rc, rc2) {
		t.Errorf("proto round-trip differs: %v", DeepDiff(rc, rc2))
	}
}

func TestProcessMutation_NonPR_IgnoresPRFields(t *testing.T) {
	c := new(Corpus)

	// Create a regular issue (not a PR).
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:  "golang",
			Repo:   "go",
			Number: 12,
			User:   &maintpb.GithubUser{Id: 1, Login: "author"},
		},
	})

	gi := c.github.repos[GitHubRepoID{"golang", "go"}].issues[12]
	if gi.IsPullRequest() {
		t.Error("regular issue should not be a pull request")
	}

	// Apply a mutation with PR fields but pull_request=false.
	// The PR fields should be ignored since this isn't a PR.
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:  "golang",
			Repo:   "go",
			Number: 12,
			Merged: &maintpb.BoolChange{Val: true},
			Head: &maintpb.GithubPullRequestBranch{
				Ref: "some-branch",
			},
		},
	})

	if gi.IsPullRequest() {
		t.Error("issue should still not be a pull request")
	}
}

func TestProcessMutation_Actions_WorkflowRun(t *testing.T) {
	c := new(Corpus)

	c.processMutationLocked(&maintpb.Mutation{
		GithubActions: &maintpb.GithubActionsMutation{
			Owner: "golang",
			Repo:  "go",
			Run: &maintpb.GithubWorkflowRun{
				Id:                 1001,
				Name:               "CI",
				HeadBranch:         "main",
				HeadHash:           "abc123",
				Event:              "push",
				Status:             "completed",
				Conclusion:         "success",
				WorkflowId:         42,
				RunNumber:          100,
				RunAttempt:         1,
				Created:            timestamppb.New(t1),
				Updated:            timestamppb.New(t2),
				RunStarted:         timestamppb.New(t1),
				ActorId:            99,
				Url:                "https://github.com/golang/go/actions/runs/1001",
				PullRequestNumbers: []int64{5, 10},
			},
		},
	})

	gr := c.github.repos[GitHubRepoID{"golang", "go"}]
	if gr == nil {
		t.Fatal("repo not created")
	}
	run := gr.workflowRuns[1001]
	if run == nil {
		t.Fatal("workflow run not created")
	}
	if run.Name != "CI" {
		t.Errorf("Name = %q; want CI", run.Name)
	}
	if run.HeadBranch != "main" {
		t.Errorf("HeadBranch = %q; want main", run.HeadBranch)
	}
	if run.Status != "completed" || run.Conclusion != "success" {
		t.Errorf("Status/Conclusion = %q/%q; want completed/success", run.Status, run.Conclusion)
	}
	if run.WorkflowID != 42 {
		t.Errorf("WorkflowID = %d; want 42", run.WorkflowID)
	}
	if len(run.PRNumbers) != 2 || run.PRNumbers[0] != 5 || run.PRNumbers[1] != 10 {
		t.Errorf("PRNumbers = %v; want [5 10]", run.PRNumbers)
	}
}

func TestProcessMutation_Actions_WorkflowJob(t *testing.T) {
	c := new(Corpus)

	// Create a run first.
	c.processMutationLocked(&maintpb.Mutation{
		GithubActions: &maintpb.GithubActionsMutation{
			Owner: "golang",
			Repo:  "go",
			Run: &maintpb.GithubWorkflowRun{
				Id:   2001,
				Name: "Tests",
			},
		},
	})

	// Add a job to the run.
	c.processMutationLocked(&maintpb.Mutation{
		GithubActions: &maintpb.GithubActionsMutation{
			Owner: "golang",
			Repo:  "go",
			Job: &maintpb.GithubWorkflowJob{
				Id:         3001,
				RunId:      2001,
				Name:       "test-linux",
				Status:     "completed",
				Conclusion: "success",
				Started:    timestamppb.New(t1),
				Completed:  timestamppb.New(t2),
				RunnerName: "ubuntu-latest",
				Labels:     []string{"ubuntu-latest"},
				Step: []*maintpb.GithubWorkflowStep{
					{Name: "Checkout", Status: "completed", Conclusion: "success", Number: 1},
					{Name: "Test", Status: "completed", Conclusion: "success", Number: 2},
				},
			},
		},
	})

	gr := c.github.repos[GitHubRepoID{"golang", "go"}]
	run := gr.workflowRuns[2001]
	if run == nil {
		t.Fatal("run not found")
	}
	job := run.Jobs[3001]
	if job == nil {
		t.Fatal("job not found")
	}
	if job.Name != "test-linux" {
		t.Errorf("job Name = %q; want test-linux", job.Name)
	}
	if job.RunnerName != "ubuntu-latest" {
		t.Errorf("RunnerName = %q; want ubuntu-latest", job.RunnerName)
	}
	if len(job.Steps) != 2 {
		t.Fatalf("got %d steps; want 2", len(job.Steps))
	}
	if job.Steps[0].Name != "Checkout" || job.Steps[1].Name != "Test" {
		t.Errorf("step names = %q, %q", job.Steps[0].Name, job.Steps[1].Name)
	}
}

func TestProcessMutation_Actions_JobBeforeRun(t *testing.T) {
	c := new(Corpus)

	// Job arrives before its run — should create a placeholder run.
	c.processMutationLocked(&maintpb.Mutation{
		GithubActions: &maintpb.GithubActionsMutation{
			Owner: "golang",
			Repo:  "go",
			Job: &maintpb.GithubWorkflowJob{
				Id:    4001,
				RunId: 5001,
				Name:  "build",
			},
		},
	})

	gr := c.github.repos[GitHubRepoID{"golang", "go"}]
	run := gr.workflowRuns[5001]
	if run == nil {
		t.Fatal("placeholder run not created for orphan job")
	}
	if run.Jobs[4001] == nil {
		t.Fatal("job not added to placeholder run")
	}
}

// TestSyncReviewCommentsOnPullRequest verifies that review comment sync
// picks up position changes that GitHub doesn't reflect in a comment's
// updated_at, such as a comment going outdated after a push.
func TestSyncReviewCommentsOnPullRequest(t *testing.T) {
	// line is the current JSON value of comment 300's "line" field.
	line := "10"
	var queries []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/repos/golang/go/pulls/11/comments" {
			http.NotFound(w, r)
			return
		}
		queries = append(queries, r.URL.RawQuery)
		w.Header().Set("Date", time.Now().UTC().Format(http.TimeFormat))
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `[{
			"id": 300,
			"user": {"id": 2, "login": "reviewer"},
			"body": "first",
			"created_at": "2016-01-01T00:00:00Z",
			"updated_at": "2016-01-01T00:00:00Z",
			"pull_request_review_id": 900,
			"path": "foo/bar.go",
			"commit_id": "2222222222222222222222222222222222222222",
			"original_commit_id": "1111111111111111111111111111111111111111",
			"line": %s,
			"original_line": 10,
			"side": "RIGHT",
			"subject_type": "line"
		}]`, line)
	}))
	defer server.Close()

	mc := new(mutationCollector)
	c := &Corpus{mutationLogger: mc}
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:       "golang",
			Repo:        "go",
			Number:      11,
			PullRequest: true,
			User:        &maintpb.GithubUser{Id: 1, Login: "author"},
			Created:     timestamppb.New(t1),
			Updated:     timestamppb.New(t1),
		},
	})
	gr := c.github.repos[GitHubRepoID{"golang", "go"}]
	gi := gr.issues[11]

	gh := github.NewClient(server.Client())
	gh.BaseURL, _ = gh.BaseURL.Parse(server.URL + "/")
	p := &githubRepoPoller{c: c, gr: gr, githubDirect: gh}

	// sync runs one sync and returns the number of review comment
	// snapshots it logged.
	sync := func() int {
		t.Helper()
		before := len(mc.mutations)
		if err := p.syncReviewCommentsOnPullRequest(context.Background(), 11); err != nil {
			t.Fatal(err)
		}
		n := 0
		for _, m := range mc.mutations[before:] {
			n += len(m.GithubIssue.ReviewComment)
		}
		return n
	}

	if n := sync(); n != 1 {
		t.Fatalf("first sync logged %d snapshots; want 1", n)
	}
	if got := gi.reviewComments[300].Line; got != 10 {
		t.Fatalf("Line = %d; want 10", got)
	}
	if !gi.reviewCommentsSynced() {
		t.Error("reviewCommentsSynced = false after sync")
	}
	if n := sync(); n != 0 {
		t.Errorf("unchanged resync logged %d snapshots; want 0", n)
	}

	// The comment goes outdated without its updated_at changing.
	line = "null"
	if n := sync(); n != 1 {
		t.Fatalf("resync after outdating logged %d snapshots; want 1", n)
	}
	if got := gi.reviewComments[300].Line; got != 0 {
		t.Errorf("Line = %d after outdating; want 0", got)
	}

	for _, q := range queries {
		if strings.Contains(q, "since=") {
			t.Errorf("query %q uses since; want full listing", q)
		}
	}
}

func TestDefaultGitHubSyncFilter(t *testing.T) {
	f := DefaultGitHubSyncFilter()
	if !f.Issues || !f.Comments || !f.Events || !f.Reviews || !f.ReviewComments || !f.PRDetails || !f.Reactions {
		t.Error("default filter should enable all standard sync categories")
	}
	if f.Actions {
		t.Error("default filter should not enable Actions")
	}
}

func TestForeachWorkflowRun(t *testing.T) {
	c := new(Corpus)

	for _, id := range []int64{300, 100, 200} {
		c.processMutationLocked(&maintpb.Mutation{
			GithubActions: &maintpb.GithubActionsMutation{
				Owner: "golang",
				Repo:  "go",
				Run:   &maintpb.GithubWorkflowRun{Id: id, Name: fmt.Sprintf("run-%d", id)},
			},
		})
	}

	gr := c.github.repos[GitHubRepoID{"golang", "go"}]
	var ids []int64
	gr.ForeachWorkflowRun(func(r *GitHubWorkflowRun) error {
		ids = append(ids, r.ID)
		return nil
	})
	want := []int64{100, 200, 300}
	if !reflect.DeepEqual(ids, want) {
		t.Errorf("ForeachWorkflowRun IDs = %v; want %v", ids, want)
	}
}

func TestProcessMutation_ProjectMetadata(t *testing.T) {
	c := new(Corpus)

	c.processMutationLocked(&maintpb.Mutation{
		GithubProject: &maintpb.GithubProjectMutation{
			Owner:         "tailscale",
			ProjectNodeId: "PVT_abc",
			ProjectNumber: 42,
			Title:         "My Project",
			StatusOptions: []*maintpb.GithubProjectStatusOption{
				{Id: "opt1", Name: "Todo"},
				{Id: "opt2", Name: "In Progress"},
				{Id: "opt3", Name: "Done"},
			},
		},
	})

	proj := c.github.projects["PVT_abc"]
	if proj == nil {
		t.Fatal("project not created")
	}
	if proj.Owner != "tailscale" {
		t.Errorf("Owner = %q, want tailscale", proj.Owner)
	}
	if proj.Number != 42 {
		t.Errorf("Number = %d, want 42", proj.Number)
	}
	if proj.Title != "My Project" {
		t.Errorf("Title = %q, want My Project", proj.Title)
	}
	// Old-style StatusOptions should be synthesized into Fields.
	statusField := proj.Field("Status")
	if statusField == nil {
		t.Fatal("Status field not synthesized from old StatusOptions")
	}
	if len(statusField.Options) != 3 {
		t.Fatalf("Status options len = %d, want 3", len(statusField.Options))
	}
	if statusField.OptionName("opt2") != "In Progress" {
		t.Errorf("OptionName(opt2) = %q, want In Progress", statusField.OptionName("opt2"))
	}

	// Update title.
	c.processMutationLocked(&maintpb.Mutation{
		GithubProject: &maintpb.GithubProjectMutation{
			Owner:         "tailscale",
			ProjectNodeId: "PVT_abc",
			Title:         "Renamed",
		},
	})
	if proj.Title != "Renamed" {
		t.Errorf("after update, Title = %q, want Renamed", proj.Title)
	}
	// Fields should be unchanged (empty list in mutation does not replace).
	if len(proj.Field("Status").Options) != 3 {
		t.Errorf("Status options should be unchanged, got %d", len(proj.Field("Status").Options))
	}
}

func TestProcessMutation_ProjectItems(t *testing.T) {
	c := new(Corpus)

	// Create an issue.
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:  "tailscale",
			Repo:   "tailscale",
			Number: 100,
			User:   &maintpb.GithubUser{Id: 1, Login: "user1"},
		},
	})

	// Add project item.
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:  "tailscale",
			Repo:   "tailscale",
			Number: 100,
			ProjectItem: []*maintpb.GithubIssueProjectItem{
				{
					ProjectNodeId:  "PVT_abc",
					ItemNodeId:     "PVTI_123",
					StatusOptionId: "opt1",
				},
			},
		},
	})

	gi := c.github.repos[GitHubRepoID{"tailscale", "tailscale"}].issues[100]
	if !gi.InProject("PVT_abc") {
		t.Error("issue should be in project PVT_abc")
	}
	if gi.InProject("PVT_other") {
		t.Error("issue should not be in project PVT_other")
	}

	item := gi.projectItems["PVT_abc"]
	if item == nil {
		t.Fatal("project item not found")
	}
	// Old-style StatusOptionId should be synthesized into fieldValues.
	if raw := item.fieldValues["Status"]; raw != "opt1" {
		t.Errorf("Status fieldValue = %q, want opt1", raw)
	}

	// Update status.
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:  "tailscale",
			Repo:   "tailscale",
			Number: 100,
			ProjectItem: []*maintpb.GithubIssueProjectItem{
				{
					ProjectNodeId:  "PVT_abc",
					ItemNodeId:     "PVTI_123",
					StatusOptionId: "opt2",
				},
			},
		},
	})

	item = gi.projectItems["PVT_abc"]
	if raw := item.fieldValues["Status"]; raw != "opt2" {
		t.Errorf("after update, Status fieldValue = %q, want opt2", raw)
	}

	// Remove from project.
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:                "tailscale",
			Repo:                 "tailscale",
			Number:               100,
			RemovedProjectItemId: []string{"PVT_abc"},
		},
	})

	if gi.InProject("PVT_abc") {
		t.Error("issue should no longer be in project PVT_abc")
	}
}

func TestProcessMutation_ProjectEvents(t *testing.T) {
	c := new(Corpus)

	// Create an issue.
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:  "tailscale",
			Repo:   "tailscale",
			Number: 200,
			User:   &maintpb.GithubUser{Id: 1, Login: "user1"},
		},
	})

	// Add project events.
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:  "tailscale",
			Repo:   "tailscale",
			Number: 200,
			ProjectEvent: []*maintpb.GithubProjectEvent{
				{
					Id:            "ev1",
					EventType:     "added",
					ActorId:       42,
					ProjectNodeId: "PVT_abc",
					WasAutomated:  true,
				},
				{
					Id:             "ev2",
					EventType:      "status_changed",
					ActorId:        42,
					ProjectNodeId:  "PVT_abc",
					PreviousStatus: "Todo",
					Status:         "In Progress",
				},
			},
		},
	})

	gi := c.github.repos[GitHubRepoID{"tailscale", "tailscale"}].issues[200]
	if len(gi.projectEvents) != 2 {
		t.Fatalf("got %d project events, want 2", len(gi.projectEvents))
	}

	ev1 := gi.projectEvents["ev1"]
	if ev1.Type != "added" {
		t.Errorf("ev1 Type = %q, want added", ev1.Type)
	}
	if !ev1.WasAutomated {
		t.Error("ev1 should be automated")
	}
	if ev1.Actor == nil || ev1.Actor.ID != 42 {
		t.Error("ev1 actor should have ID 42")
	}

	ev2 := gi.projectEvents["ev2"]
	if ev2.Type != "status_changed" {
		t.Errorf("ev2 Type = %q, want status_changed", ev2.Type)
	}
	if ev2.PreviousStatus != "Todo" || ev2.Status != "In Progress" {
		t.Errorf("ev2 status = %q -> %q, want Todo -> In Progress", ev2.PreviousStatus, ev2.Status)
	}

	// Duplicate events should not be added (same ID).
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:  "tailscale",
			Repo:   "tailscale",
			Number: 200,
			ProjectEvent: []*maintpb.GithubProjectEvent{
				{
					Id:        "ev1",
					EventType: "added",
				},
			},
		},
	})
	// Should still have 2 events (ev1 was updated in place, not duplicated).
	if len(gi.projectEvents) != 2 {
		t.Fatalf("after re-adding ev1, got %d events, want 2", len(gi.projectEvents))
	}
}

func TestProjectStatusName(t *testing.T) {
	c := new(Corpus)

	// Create project with status options.
	c.processMutationLocked(&maintpb.Mutation{
		GithubProject: &maintpb.GithubProjectMutation{
			Owner:         "tailscale",
			ProjectNodeId: "PVT_abc",
			ProjectNumber: 1,
			Title:         "Test",
			StatusOptions: []*maintpb.GithubProjectStatusOption{
				{Id: "opt1", Name: "Todo"},
				{Id: "opt2", Name: "Done"},
			},
		},
	})

	// Create issue in the project.
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:  "tailscale",
			Repo:   "tailscale",
			Number: 1,
			User:   &maintpb.GithubUser{Id: 1},
			ProjectItem: []*maintpb.GithubIssueProjectItem{
				{ProjectNodeId: "PVT_abc", ItemNodeId: "PVTI_1", StatusOptionId: "opt1"},
			},
		},
	})

	proj := c.github.projects["PVT_abc"]
	gi := c.github.repos[GitHubRepoID{"tailscale", "tailscale"}].issues[1]

	if got := gi.ProjectStatusName(proj); got != "Todo" {
		t.Errorf("ProjectStatusName = %q, want Todo", got)
	}
	if got := gi.ProjectStatusName(nil); got != "" {
		t.Errorf("ProjectStatusName(nil) = %q, want empty", got)
	}
}

func TestProcessMutation_AllFieldTypes(t *testing.T) {
	c := new(Corpus)

	// Project with all 5 field types.
	c.processMutationLocked(&maintpb.Mutation{
		GithubProject: &maintpb.GithubProjectMutation{
			Owner:         "tailscale",
			ProjectNodeId: "PVT_all",
			ProjectNumber: 1,
			Title:         "All Fields",
			Fields: []*maintpb.GithubProjectField{
				{
					Name: "Status",
					Type: "single_select",
					Options: []*maintpb.GithubProjectStatusOption{
						{Id: "s1", Name: "Todo"},
						{Id: "s2", Name: "Done"},
					},
				},
				{
					Name: "Sprint",
					Type: "iteration",
					Iterations: []*maintpb.GithubProjectIteration{
						{Id: "it1", Title: "Sprint 1", StartDate: "2026-04-01", Duration: 14},
						{Id: "it2", Title: "Sprint 2", StartDate: "2026-04-15", Duration: 14},
					},
				},
				{Name: "Notes", Type: "text"},
				{Name: "Story Points", Type: "number"},
				{Name: "Due Date", Type: "date"},
			},
		},
	})

	proj := c.github.projects["PVT_all"]
	if proj == nil {
		t.Fatal("project not created")
	}
	if len(proj.Fields) != 5 {
		t.Fatalf("Fields len = %d, want 5", len(proj.Fields))
	}

	// Single-select field.
	status := proj.Field("Status")
	if status == nil || status.Type != GitHubProjectFieldSingleSelect {
		t.Fatal("Status field missing or wrong type")
	}
	if len(status.Options) != 2 {
		t.Fatalf("Status options = %d, want 2", len(status.Options))
	}
	if status.OptionName("s1") != "Todo" {
		t.Errorf("Status.OptionName(s1) = %q, want Todo", status.OptionName("s1"))
	}

	// Iteration field.
	sprint := proj.Field("Sprint")
	if sprint == nil || sprint.Type != GitHubProjectFieldIteration {
		t.Fatal("Sprint field missing or wrong type")
	}
	if len(sprint.Iterations) != 2 {
		t.Fatalf("Sprint iterations = %d, want 2", len(sprint.Iterations))
	}
	it := sprint.Iterations["it1"]
	if it.Title != "Sprint 1" || it.StartDate != "2026-04-01" || it.Duration != 14 {
		t.Errorf("Sprint iteration it1 = %+v", it)
	}

	// Text, Number, Date fields.
	for _, name := range []string{"Notes", "Story Points", "Due Date"} {
		f := proj.Field(name)
		if f == nil {
			t.Errorf("field %q not found", name)
		}
	}
	if proj.Field("Notes").Type != GitHubProjectFieldText {
		t.Errorf("Notes type = %q, want text", proj.Field("Notes").Type)
	}
	if proj.Field("Story Points").Type != GitHubProjectFieldNumber {
		t.Errorf("Story Points type = %q, want number", proj.Field("Story Points").Type)
	}
	if proj.Field("Due Date").Type != GitHubProjectFieldDate {
		t.Errorf("Due Date type = %q, want date", proj.Field("Due Date").Type)
	}
}

func TestProcessMutation_FieldValues_AllTypes(t *testing.T) {
	c := new(Corpus)

	// Set up project.
	c.processMutationLocked(&maintpb.Mutation{
		GithubProject: &maintpb.GithubProjectMutation{
			Owner:         "tailscale",
			ProjectNodeId: "PVT_fv",
			ProjectNumber: 1,
			Title:         "Test",
			Fields: []*maintpb.GithubProjectField{
				{
					Name: "Status",
					Type: "single_select",
					Options: []*maintpb.GithubProjectStatusOption{
						{Id: "s1", Name: "In Progress"},
					},
				},
				{
					Name: "Sprint",
					Type: "iteration",
					Iterations: []*maintpb.GithubProjectIteration{
						{Id: "it1", Title: "Sprint 1"},
					},
				},
				{Name: "Notes", Type: "text"},
				{Name: "Points", Type: "number"},
				{Name: "Due", Type: "date"},
			},
		},
	})

	points := 3.5
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:  "tailscale",
			Repo:   "tailscale",
			Number: 1,
			User:   &maintpb.GithubUser{Id: 1},
			ProjectItem: []*maintpb.GithubIssueProjectItem{
				{
					ProjectNodeId: "PVT_fv",
					ItemNodeId:    "PVTI_1",
					FieldValues: []*maintpb.GithubProjectItemFieldValue{
						{FieldName: "Status", Value: &maintpb.GithubProjectItemFieldValue_SingleSelectOptionId{SingleSelectOptionId: "s1"}},
						{FieldName: "Sprint", Value: &maintpb.GithubProjectItemFieldValue_IterationId{IterationId: "it1"}},
						{FieldName: "Notes", Value: &maintpb.GithubProjectItemFieldValue_TextValue{TextValue: "hello"}},
						{FieldName: "Points", Value: &maintpb.GithubProjectItemFieldValue_NumberValue{NumberValue: points}},
						{FieldName: "Due", Value: &maintpb.GithubProjectItemFieldValue_DateValue{DateValue: "2026-05-01"}},
					},
				},
			},
		},
	})

	gi := c.github.repos[GitHubRepoID{"tailscale", "tailscale"}].issues[1]
	item := gi.projectItems["PVT_fv"]
	if item == nil {
		t.Fatal("project item not found")
	}

	// All values stored as raw strings internally.
	wantRaw := map[string]projectFieldValue{
		"Status": "s1",
		"Sprint": "it1",
		"Notes":  "hello",
		"Points": "3.5",
		"Due":    "2026-05-01",
	}
	for name, want := range wantRaw {
		if got := item.fieldValues[name]; got != want {
			t.Errorf("fieldValues[%q] = %q, want %q", name, got, want)
		}
	}

	// Number zero value is stored as "0" (not empty).
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:  "tailscale",
			Repo:   "tailscale",
			Number: 1,
			ProjectItem: []*maintpb.GithubIssueProjectItem{
				{
					ProjectNodeId: "PVT_fv",
					ItemNodeId:    "PVTI_1",
					FieldValues: []*maintpb.GithubProjectItemFieldValue{
						{FieldName: "Points", Value: &maintpb.GithubProjectItemFieldValue_NumberValue{NumberValue: 0}},
					},
				},
			},
		},
	})
	item = gi.projectItems["PVT_fv"]
	if got := item.fieldValues["Points"]; got != "0" {
		t.Errorf("Points zero value: fieldValues = %q, want \"0\"", got)
	}
}

func TestProjectFieldValue(t *testing.T) {
	c := new(Corpus)

	c.processMutationLocked(&maintpb.Mutation{
		GithubProject: &maintpb.GithubProjectMutation{
			Owner:         "tailscale",
			ProjectNodeId: "PVT_pfv",
			ProjectNumber: 1,
			Title:         "Test",
			Fields: []*maintpb.GithubProjectField{
				{
					Name: "Status",
					Type: "single_select",
					Options: []*maintpb.GithubProjectStatusOption{
						{Id: "s1", Name: "In Progress"},
					},
				},
			},
		},
	})

	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:  "tailscale",
			Repo:   "tailscale",
			Number: 1,
			User:   &maintpb.GithubUser{Id: 1},
			ProjectItem: []*maintpb.GithubIssueProjectItem{
				{
					ProjectNodeId: "PVT_pfv",
					ItemNodeId:    "PVTI_1",
					FieldValues: []*maintpb.GithubProjectItemFieldValue{
						{FieldName: "Status", Value: &maintpb.GithubProjectItemFieldValue_SingleSelectOptionId{SingleSelectOptionId: "s1"}},
					},
				},
			},
		},
	})

	proj := c.github.projects["PVT_pfv"]
	gi := c.github.repos[GitHubRepoID{"tailscale", "tailscale"}].issues[1]

	// ProjectFieldValue returns a typed value.
	fv := gi.ProjectFieldValue(proj, "Status")
	if !fv.IsSet() || fv.OptionID() != "s1" {
		t.Errorf("ProjectFieldValue(Status) = %q, want s1", fv.OptionID())
	}
	if fv.Type() != GitHubProjectFieldSingleSelect {
		t.Errorf("ProjectFieldValue(Status).Type() = %q, want single_select", fv.Type())
	}

	// Unknown field returns zero value.
	if fv := gi.ProjectFieldValue(proj, "NoSuchField"); fv.IsSet() {
		t.Errorf("ProjectFieldValue(NoSuchField).IsSet() = true, want false")
	}

	// Nil-safe.
	if fv := (*GitHubIssue)(nil).ProjectFieldValue(proj, "Status"); fv.IsSet() {
		t.Errorf("nil.ProjectFieldValue.IsSet() = true, want false")
	}
	if fv := gi.ProjectFieldValue(nil, "Status"); fv.IsSet() {
		t.Errorf("ProjectFieldValue(nil proj).IsSet() = true, want false")
	}
}

// TestProjectStatusName_BackwardCompat verifies that old-style mutations
// (only StatusOptions/StatusOptionID, no Fields/FieldValues) still work
// through ProjectStatusName.
func TestProjectStatusName_BackwardCompat(t *testing.T) {
	c := new(Corpus)

	// Old-style project: only StatusOptions, no Fields.
	c.processMutationLocked(&maintpb.Mutation{
		GithubProject: &maintpb.GithubProjectMutation{
			Owner:         "tailscale",
			ProjectNodeId: "PVT_old",
			ProjectNumber: 1,
			Title:         "Old Project",
			StatusOptions: []*maintpb.GithubProjectStatusOption{
				{Id: "opt1", Name: "Todo"},
				{Id: "opt2", Name: "Done"},
			},
		},
	})

	// Old-style item: only StatusOptionId, no FieldValues.
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:  "tailscale",
			Repo:   "tailscale",
			Number: 2,
			User:   &maintpb.GithubUser{Id: 1},
			ProjectItem: []*maintpb.GithubIssueProjectItem{
				{
					ProjectNodeId:  "PVT_old",
					ItemNodeId:     "PVTI_old",
					StatusOptionId: "opt2",
				},
			},
		},
	})

	proj := c.github.projects["PVT_old"]
	gi := c.github.repos[GitHubRepoID{"tailscale", "tailscale"}].issues[2]

	if got := gi.ProjectStatusName(proj); got != "Done" {
		t.Errorf("ProjectStatusName = %q, want Done", got)
	}
}

// TestProjectStatusName_NewStyle verifies that new-style mutations
// (with Fields/FieldValues) work through ProjectStatusName.
func TestProjectStatusName_NewStyle(t *testing.T) {
	c := new(Corpus)

	c.processMutationLocked(&maintpb.Mutation{
		GithubProject: &maintpb.GithubProjectMutation{
			Owner:         "tailscale",
			ProjectNodeId: "PVT_new",
			ProjectNumber: 1,
			Title:         "New Project",
			Fields: []*maintpb.GithubProjectField{
				{
					Name: "Status",
					Type: "single_select",
					Options: []*maintpb.GithubProjectStatusOption{
						{Id: "s1", Name: "Blocked"},
					},
				},
			},
		},
	})

	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:  "tailscale",
			Repo:   "tailscale",
			Number: 3,
			User:   &maintpb.GithubUser{Id: 1},
			ProjectItem: []*maintpb.GithubIssueProjectItem{
				{
					ProjectNodeId: "PVT_new",
					ItemNodeId:    "PVTI_new",
					FieldValues: []*maintpb.GithubProjectItemFieldValue{
						{FieldName: "Status", Value: &maintpb.GithubProjectItemFieldValue_SingleSelectOptionId{SingleSelectOptionId: "s1"}},
					},
				},
			},
		},
	})

	proj := c.github.projects["PVT_new"]
	gi := c.github.repos[GitHubRepoID{"tailscale", "tailscale"}].issues[3]

	if got := gi.ProjectStatusName(proj); got != "Blocked" {
		t.Errorf("ProjectStatusName = %q, want Blocked", got)
	}
}

func TestProcessMutation_IssueType(t *testing.T) {
	c := new(Corpus)

	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:  "tailscale",
			Repo:   "tailscale",
			Number: 10,
			User:   &maintpb.GithubUser{Id: 1},
		},
	})

	gi := c.github.repos[GitHubRepoID{"tailscale", "tailscale"}].issues[10]
	if gi.IssueType != "" {
		t.Errorf("IssueType = %q, want empty", gi.IssueType)
	}

	// Set type.
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:     "tailscale",
			Repo:      "tailscale",
			Number:    10,
			IssueType: "Bug",
		},
	})
	if gi.IssueType != "Bug" {
		t.Errorf("IssueType = %q, want Bug", gi.IssueType)
	}

	// Update type.
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:     "tailscale",
			Repo:      "tailscale",
			Number:    10,
			IssueType: "Feature",
		},
	})
	if gi.IssueType != "Feature" {
		t.Errorf("IssueType = %q, want Feature", gi.IssueType)
	}

	// Empty string should not overwrite (proto3 default).
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:  "tailscale",
			Repo:   "tailscale",
			Number: 10,
		},
	})
	if gi.IssueType != "Feature" {
		t.Errorf("IssueType = %q, want Feature (should not be cleared)", gi.IssueType)
	}
}

func TestProcessMutation_IssueFields(t *testing.T) {
	c := new(Corpus)

	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:  "tailscale",
			Repo:   "tailscale",
			Number: 10,
			User:   &maintpb.GithubUser{Id: 1},
		},
	})

	gi := c.github.repos[GitHubRepoID{"tailscale", "tailscale"}].issues[10]
	if gi.IssueFields != nil {
		t.Errorf("IssueFields = %v, want nil", gi.IssueFields)
	}

	// Set a snapshot of fields.
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:             "tailscale",
			Repo:              "tailscale",
			Number:            10,
			IssueFieldsSynced: true,
			IssueField: []*maintpb.GithubIssueFieldValue{
				{FieldName: "Color", Value: "Green"},
				{FieldName: "Size", Value: "Large"},
				{FieldName: "Shape", Value: "Square"},
			},
		},
	})
	if got, want := gi.IssueFieldValue("Color"), "Green"; got != want {
		t.Errorf("Color = %q, want %q", got, want)
	}
	if got, want := gi.IssueFieldValue("Shape"), "Square"; got != want {
		t.Errorf("Shape = %q, want %q", got, want)
	}

	// A mutation that doesn't touch issue fields must not clear them.
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:  "tailscale",
			Repo:   "tailscale",
			Number: 10,
		},
	})
	if got, want := gi.IssueFieldValue("Color"), "Green"; got != want {
		t.Errorf("Color = %q after no-op mutation, want %q (should not be cleared)", got, want)
	}

	// A new snapshot replaces wholesale: Size and Shape dropped, Weight added.
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:             "tailscale",
			Repo:              "tailscale",
			Number:            10,
			IssueFieldsSynced: true,
			IssueField: []*maintpb.GithubIssueFieldValue{
				{FieldName: "Color", Value: "Blue"},
				{FieldName: "Weight", Value: "Heavy"},
			},
		},
	})
	if got, want := gi.IssueFieldValue("Color"), "Blue"; got != want {
		t.Errorf("Color = %q, want %q", got, want)
	}
	if got, want := gi.IssueFieldValue("Weight"), "Heavy"; got != want {
		t.Errorf("Weight = %q, want %q", got, want)
	}
	if got := gi.IssueFieldValue("Size"); got != "" {
		t.Errorf("Size = %q, want empty (dropped by new snapshot)", got)
	}

	// An empty synced snapshot clears all fields.
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:             "tailscale",
			Repo:              "tailscale",
			Number:            10,
			IssueFieldsSynced: true,
		},
	})
	if gi.IssueFields != nil {
		t.Errorf("IssueFields = %v after empty synced snapshot, want nil", gi.IssueFields)
	}
}

func TestFieldValuesChanged(t *testing.T) {
	existing := &GitHubIssueProjectItem{
		fieldValues: map[string]projectFieldValue{
			"Status": "s1",
			"Points": "3",
		},
	}

	// Same values → no change.
	same := map[string]*maintpb.GithubProjectItemFieldValue{
		"Status": {FieldName: "Status", Value: &maintpb.GithubProjectItemFieldValue_SingleSelectOptionId{SingleSelectOptionId: "s1"}},
		"Points": {FieldName: "Points", Value: &maintpb.GithubProjectItemFieldValue_NumberValue{NumberValue: 3}},
	}
	if fieldValuesChanged(existing, same) {
		t.Error("should not report changed for identical values")
	}

	// Different single-select → changed.
	diff := map[string]*maintpb.GithubProjectItemFieldValue{
		"Status": {FieldName: "Status", Value: &maintpb.GithubProjectItemFieldValue_SingleSelectOptionId{SingleSelectOptionId: "s2"}},
		"Points": {FieldName: "Points", Value: &maintpb.GithubProjectItemFieldValue_NumberValue{NumberValue: 3}},
	}
	if !fieldValuesChanged(existing, diff) {
		t.Error("should report changed for different Status value")
	}

	// Extra field → changed.
	extra := map[string]*maintpb.GithubProjectItemFieldValue{
		"Status": {FieldName: "Status", Value: &maintpb.GithubProjectItemFieldValue_SingleSelectOptionId{SingleSelectOptionId: "s1"}},
		"Points": {FieldName: "Points", Value: &maintpb.GithubProjectItemFieldValue_NumberValue{NumberValue: 3}},
		"Notes":  {FieldName: "Notes", Value: &maintpb.GithubProjectItemFieldValue_TextValue{TextValue: "hi"}},
	}
	if !fieldValuesChanged(existing, extra) {
		t.Error("should report changed for extra field")
	}
}

func TestProcessMutation_IssueFieldChanges(t *testing.T) {
	c := new(Corpus)
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner: "tailscale", Repo: "tailscale", Number: 11,
			User: &maintpb.GithubUser{Id: 1},
		},
	})
	gi := c.github.repos[GitHubRepoID{"tailscale", "tailscale"}].issues[11]

	collect := func() []*GitHubIssueFieldChange {
		var got []*GitHubIssueFieldChange
		gi.ForeachIssueFieldChange(func(ch *GitHubIssueFieldChange) error {
			got = append(got, ch)
			return nil
		})
		return got
	}
	if got := collect(); len(got) != 0 {
		t.Errorf("got %d changes on a fresh issue, want 0", len(got))
	}

	day := func(d int) *timestamppb.Timestamp {
		return timestamppb.New(time.Date(2026, 3, d, 12, 0, 0, 0, time.UTC))
	}
	sync := func(changes ...*maintpb.GithubIssueFieldChange) {
		t.Helper()
		c.processMutationLocked(&maintpb.Mutation{
			GithubIssue: &maintpb.GithubIssueMutation{
				Owner: "tailscale", Repo: "tailscale", Number: 11,
				IssueFieldChangesSynced: true,
				IssueFieldChange:        changes,
			},
		})
	}

	sync(
		&maintpb.GithubIssueFieldChange{Id: "c1", FieldName: "Color", EventType: "changed", PreviousValue: "Green", Value: "Blue", ActorId: 1, Created: day(1)},
		&maintpb.GithubIssueFieldChange{Id: "c2", FieldName: "Size", EventType: "changed", PreviousValue: "Large", Value: "Small", Created: day(2)},
	)
	got := collect()
	if len(got) != 2 {
		t.Fatalf("got %d changes, want 2", len(got))
	}
	if got[0].ID != "c1" || got[1].ID != "c2" {
		t.Errorf("order = %q, %q; want c1, c2 (as delivered)", got[0].ID, got[1].ID)
	}
	if g := got[0]; g.FieldName != "Color" || g.PreviousValue != "Green" || g.Value != "Blue" {
		t.Errorf("c1 = %+v, want Color Green -> Blue", g)
	}
	if got[0].Actor == nil || got[0].Actor.ID != 1 {
		t.Errorf("c1 actor = %+v, want id 1", got[0].Actor)
	}
	if got[1].Actor != nil {
		t.Errorf("c2 actor = %+v, want nil (no actor id)", got[1].Actor)
	}
	if !got[0].Created.Equal(time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)) {
		t.Errorf("c1 created = %v, want 2026-03-01T12:00:00Z", got[0].Created)
	}

	// A later snapshot replaces the previous one rather than merging into it,
	// so a repeated change is not duplicated and a longer list grows the history.
	sync(
		&maintpb.GithubIssueFieldChange{Id: "c1", FieldName: "Color", PreviousValue: "Green", Value: "Blue", Created: day(1)},
		&maintpb.GithubIssueFieldChange{Id: "c2", FieldName: "Size", PreviousValue: "Large", Value: "Small", Created: day(2)},
		&maintpb.GithubIssueFieldChange{Id: "c3", FieldName: "Color", PreviousValue: "Blue", Value: "Red", Created: day(3)},
	)
	if got := collect(); len(got) != 3 || got[2].ID != "c3" {
		t.Fatalf("after second snapshot got %d changes (last %q), want 3 ending in c3", len(got), lastID(got))
	}

	// Replacement can also shrink. This is what separates a snapshot from an
	// accumulating history: the corpus holds what GitHub last reported.
	sync(&maintpb.GithubIssueFieldChange{Id: "c9", FieldName: "Shape", PreviousValue: "Square", Value: "Round", Created: day(4)})
	if got := collect(); len(got) != 1 || got[0].ID != "c9" {
		t.Fatalf("after shrinking snapshot got %d changes (last %q), want just c9", len(got), lastID(got))
	}

	// A mutation that doesn't set the synced flag must leave the history alone.
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner: "tailscale", Repo: "tailscale", Number: 11,
		},
	})
	if got := collect(); len(got) != 1 {
		t.Errorf("got %d changes after an unrelated mutation, want 1 (not cleared)", len(got))
	}
}

// TestProcessMutation_IssueFieldChangeEventTypes checks that replay carries the
// event type through, and that a record written before the field existed still
// replays as a change.
func TestProcessMutation_IssueFieldChangeEventTypes(t *testing.T) {
	c := new(Corpus)
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner: "tailscale", Repo: "tailscale", Number: 12,
			IssueFieldChangesSynced: true,
			IssueFieldChange: []*maintpb.GithubIssueFieldChange{
				{Id: "a1", FieldName: "Color", EventType: "added", Value: "Green"},
				{Id: "c1", FieldName: "Color", EventType: "changed", PreviousValue: "Green", Value: "Blue"},
				{Id: "r1", FieldName: "Color", EventType: "removed"},
				// Written by a build that synced only changes and had no
				// event_type to set. It is a change, not an unknown.
				{Id: "old", FieldName: "Size", PreviousValue: "Large", Value: "Small"},
			},
		},
	})
	gi := c.github.repos[GitHubRepoID{"tailscale", "tailscale"}].issues[12]

	var got []*GitHubIssueFieldChange
	gi.ForeachIssueFieldChange(func(ch *GitHubIssueFieldChange) error {
		got = append(got, ch)
		return nil
	})
	want := []struct{ id, typ, prev, val string }{
		{"a1", "added", "", "Green"},
		{"c1", "changed", "Green", "Blue"},
		{"r1", "removed", "", ""},
		{"old", "changed", "Large", "Small"},
	}
	if len(got) != len(want) {
		t.Fatalf("got %d changes, want %d", len(got), len(want))
	}
	for i, w := range want {
		g := got[i]
		if g.ID != w.id || g.Type != w.typ || g.PreviousValue != w.prev || g.Value != w.val {
			t.Errorf("change %d = %+v, want %v", i, g, w)
		}
	}
}

func lastID(chs []*GitHubIssueFieldChange) string {
	if len(chs) == 0 {
		return ""
	}
	return chs[len(chs)-1].ID
}

// graphqlRoundTripper is a test http.RoundTripper that returns a canned
// GraphQL response body for any POST to the GitHub GraphQL endpoint.
type graphqlRoundTripper struct {
	body []byte
}

func (rt *graphqlRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	return &http.Response{
		StatusCode: 200,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(bytes.NewReader(rt.body)),
	}, nil
}

// TestSyncProjectsForIssue_MockFullFields tests the full sync pipeline with
// a canned GraphQL response containing all field types populated.
func TestSyncProjectsForIssue_MockFullFields(t *testing.T) {
	// Canned response from a real GitHub API call — an issue in the
	// Eng-Tooling project with Status, Priority, Size (single-select),
	// Start date, Target date (date), test-string (text),
	// test-Iteration (iteration), and test-number (number) all populated.
	const responseJSON = `{
  "data": {
    "repository": {
      "issueOrPullRequest": {
        "issueType": null,
        "projectItems": {
          "nodes": [
            {
              "id": "PVTI_lADOAuqoO84BMo0zzgjr1DM",
              "updatedAt": "2026-04-05T01:49:08Z",
              "project": {
                "id": "PVT_kwDOAuqoO84BMo0z",
                "number": 182,
                "title": "Eng-Tooling",
                "closed": false,
                "fields": {
                  "nodes": [
                    {"name": "Title", "dataType": "TITLE"},
                    {"name": "Assignees", "dataType": "ASSIGNEES"},
                    {
                      "name": "Status",
                      "options": [
                        {"id": "6ee59bb4", "name": "Epic"},
                        {"id": "f75ad846", "name": "Backlog"},
                        {"id": "47fc9ee4", "name": "In progress"},
                        {"id": "98236657", "name": "Done"}
                      ]
                    },
                    {"name": "Labels", "dataType": "LABELS"},
                    {"name": "Linked pull requests", "dataType": "LINKED_PULL_REQUESTS"},
                    {"name": "Milestone", "dataType": "MILESTONE"},
                    {"name": "Repository", "dataType": "REPOSITORY"},
                    {"name": "Reviewers", "dataType": "REVIEWERS"},
                    {"name": "Parent issue", "dataType": "PARENT_ISSUE"},
                    {"name": "Sub-issues progress", "dataType": "SUB_ISSUES_PROGRESS"},
                    {
                      "name": "Priority",
                      "options": [
                        {"id": "79628723", "name": "Urgent"},
                        {"id": "0a877460", "name": "High"},
                        {"id": "da944a9c", "name": "Medium"},
                        {"id": "6b329321", "name": "Low"}
                      ]
                    },
                    {
                      "name": "Size",
                      "options": [
                        {"id": "6c6483d2", "name": "XS"},
                        {"id": "f784b110", "name": "S"},
                        {"id": "7515a9f1", "name": "M"},
                        {"id": "817d0097", "name": "L"},
                        {"id": "db339eb2", "name": "XL"}
                      ]
                    },
                    {"name": "Start date", "dataType": "DATE"},
                    {"name": "Target date", "dataType": "DATE"},
                    {"name": "test-string", "dataType": "TEXT"},
                    {
                      "name": "test-Iteration",
                      "configuration": {
                        "iterations": [
                          {"id": "2da64e13", "title": "test-Iteration 1", "startDate": "2026-04-06", "duration": 14},
                          {"id": "340bb15d", "title": "test-Iteration 2", "startDate": "2026-04-20", "duration": 14},
                          {"id": "a32cade0", "title": "test-Iteration 3", "startDate": "2026-05-04", "duration": 14}
                        ]
                      }
                    },
                    {"name": "test-number", "dataType": "NUMBER"}
                  ]
                }
              },
              "fieldValues": {
                "nodes": [
                  {},
                  {},
                  {"text": "some issue title", "field": {"name": "Title"}},
                  {"optionId": "6ee59bb4", "field": {"name": "Status"}},
                  {"optionId": "db339eb2", "field": {"name": "Size"}},
                  {"date": "2025-04-10", "field": {"name": "Start date"}},
                  {"optionId": "da944a9c", "field": {"name": "Priority"}},
                  {"date": "2026-12-25", "field": {"name": "Target date"}},
                  {"text": "some string", "field": {"name": "test-string"}},
                  {"iterationId": "340bb15d", "title": "test-Iteration 2", "startDate": "2026-04-20", "duration": 14, "field": {"name": "test-Iteration"}},
                  {"number": 42.0, "field": {"name": "test-number"}}
                ]
              }
            }
          ]
        },
        "timelineItems": {
          "nodes": [
            {
              "__typename": "AddedToProjectV2Event",
              "id": "ATPVTE_add1",
              "createdAt": "2026-01-14T22:29:22Z",
              "wasAutomated": false,
              "actor": {"databaseId": 1328629, "login": "swarkentin"},
              "project": {"id": "PVT_kwDOAuqoO84BMo0z"}
            },
            {
              "__typename": "ProjectV2ItemStatusChangedEvent",
              "id": "PVTISC_sc1",
              "createdAt": "2026-01-14T22:29:23Z",
              "wasAutomated": false,
              "actor": {},
              "project": {"id": "PVT_kwDOAuqoO84BMo0z"},
              "previousStatus": "",
              "status": "Backlog"
            },
            {
              "__typename": "ProjectV2ItemStatusChangedEvent",
              "id": "PVTISC_sc2",
              "createdAt": "2026-03-23T00:46:14Z",
              "wasAutomated": false,
              "actor": {"databaseId": 2621, "login": "bradfitz"},
              "project": {"id": "PVT_kwDOAuqoO84BMo0z"},
              "previousStatus": "Backlog",
              "status": "Epic"
            }
          ]
        }
      }
    }
  }
}`

	hc := &http.Client{Transport: &graphqlRoundTripper{body: []byte(responseJSON)}}
	c := new(Corpus)

	// Pre-seed the issue.
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:  "tailscale",
			Repo:   "corp",
			Number: 100,
			User:   &maintpb.GithubUser{Id: 1},
		},
	})

	if err := c.SyncProjectsForIssue(context.Background(), hc, "tailscale", "corp", 100); err != nil {
		t.Fatalf("SyncProjectsForIssue: %v", err)
	}

	// --- Verify project metadata ---
	proj := c.github.projects["PVT_kwDOAuqoO84BMo0z"]
	if proj == nil {
		t.Fatal("project not created")
	}
	if proj.Title != "Eng-Tooling" {
		t.Errorf("project title = %q, want Eng-Tooling", proj.Title)
	}
	if proj.Number != 182 {
		t.Errorf("project number = %d, want 182", proj.Number)
	}

	// Mirror fields should be filtered out; only custom fields should remain.
	mirrorFields := []string{"Title", "Assignees", "Labels", "Linked pull requests",
		"Milestone", "Repository", "Reviewers", "Parent issue", "Sub-issues progress"}
	for _, name := range mirrorFields {
		if proj.Field(name) != nil {
			t.Errorf("mirror field %q should not be in proj.Fields", name)
		}
	}

	// Custom fields should be present with correct types.
	wantFields := map[string]GitHubProjectFieldType{
		"Status":         GitHubProjectFieldSingleSelect,
		"Priority":       GitHubProjectFieldSingleSelect,
		"Size":           GitHubProjectFieldSingleSelect,
		"Start date":     GitHubProjectFieldDate,
		"Target date":    GitHubProjectFieldDate,
		"test-string":    GitHubProjectFieldText,
		"test-Iteration": GitHubProjectFieldIteration,
		"test-number":    GitHubProjectFieldNumber,
	}
	if len(proj.Fields) != len(wantFields) {
		t.Errorf("proj.Fields has %d entries, want %d", len(proj.Fields), len(wantFields))
	}
	for name, wantType := range wantFields {
		f := proj.Field(name)
		if f == nil {
			t.Errorf("field %q not found", name)
			continue
		}
		if f.Type != wantType {
			t.Errorf("field %q type = %q, want %q", name, f.Type, wantType)
		}
	}

	// Single-select options.
	if f := proj.Field("Status"); f != nil {
		if len(f.Options) != 4 {
			t.Errorf("Status has %d options, want 4", len(f.Options))
		}
		if f.OptionName("6ee59bb4") != "Epic" {
			t.Errorf("Status option 6ee59bb4 = %q, want Epic", f.OptionName("6ee59bb4"))
		}
	}

	// Iteration schema.
	if f := proj.Field("test-Iteration"); f != nil {
		if len(f.Iterations) != 3 {
			t.Errorf("test-Iteration has %d iterations, want 3", len(f.Iterations))
		}
		it := f.Iterations["340bb15d"]
		if it == nil || it.Title != "test-Iteration 2" || it.StartDate != "2026-04-20" || it.Duration != 14 {
			t.Errorf("iteration 340bb15d = %+v", it)
		}
	}

	// Status field options should be accessible via Fields.
	if sf := proj.Field("Status"); sf == nil || len(sf.Options) != 4 {
		t.Errorf("Status field options count = %v, want 4", sf)
	}

	// --- Verify issue field values ---
	gi := c.github.repos[GitHubRepoID{"tailscale", "corp"}].issues[100]
	item := gi.projectItems["PVT_kwDOAuqoO84BMo0z"]
	if item == nil {
		t.Fatal("project item not found")
	}

	// All field values stored as raw strings.
	wantRaw := map[string]projectFieldValue{
		"Status":         "6ee59bb4",
		"Priority":       "da944a9c",
		"Size":           "db339eb2",
		"Start date":     "2025-04-10",
		"Target date":    "2026-12-25",
		"test-string":    "some string",
		"test-Iteration": "340bb15d",
		"test-number":    "42",
	}
	for name, want := range wantRaw {
		if got := item.fieldValues[name]; got != want {
			t.Errorf("fieldValues[%q] = %q, want %q", name, got, want)
		}
	}

	// Title is a mirror field value; it should NOT appear in fieldValues.
	if _, ok := item.fieldValues["Title"]; ok {
		t.Errorf("Title should not be in fieldValues (mirror field)")
	}

	// issueType was null → should remain empty.
	if gi.IssueType != "" {
		t.Errorf("IssueType = %q, want empty (was null in response)", gi.IssueType)
	}

	// --- Verify timeline events ---
	if len(gi.projectEvents) != 3 {
		t.Fatalf("projectEvents = %d, want 3", len(gi.projectEvents))
	}

	ev := gi.projectEvents["ATPVTE_add1"]
	if ev == nil || ev.Type != "added" {
		t.Errorf("add event: got %+v", ev)
	}
	if ev != nil && (ev.Actor == nil || ev.Actor.ID != 1328629) {
		t.Errorf("add event actor: got %+v", ev.Actor)
	}

	ev = gi.projectEvents["PVTISC_sc1"]
	if ev == nil || ev.Type != "status_changed" || ev.PreviousStatus != "" || ev.Status != "Backlog" {
		t.Errorf("status_changed event 1: got %+v", ev)
	}
	// Actor was empty {} — should have no actor.
	if ev != nil && ev.Actor != nil {
		t.Errorf("status_changed event 1 should have nil actor (was empty {}), got %+v", ev.Actor)
	}

	ev = gi.projectEvents["PVTISC_sc2"]
	if ev == nil || ev.PreviousStatus != "Backlog" || ev.Status != "Epic" {
		t.Errorf("status_changed event 2: got %+v", ev)
	}
	if ev != nil && (ev.Actor == nil || ev.Actor.ID != 2621) {
		t.Errorf("status_changed event 2 actor: got %+v", ev.Actor)
	}
}

// TestSyncProjectsForIssue_MockSparseFields tests with an issue in a project
// where only Status is set and all other custom fields are unset.
func TestSyncProjectsForIssue_MockSparseFields(t *testing.T) {
	const responseJSON = `{
  "data": {
    "repository": {
      "issueOrPullRequest": {
        "issueType": null,
        "projectItems": {
          "nodes": [
            {
              "id": "PVTI_sparse",
              "updatedAt": "2026-03-23T00:33:17Z",
              "project": {
                "id": "PVT_kwDOAuqoO84BMo0z",
                "number": 182,
                "title": "Eng-Tooling",
                "closed": false,
                "fields": {
                  "nodes": [
                    {"name": "Title", "dataType": "TITLE"},
                    {"name": "Assignees", "dataType": "ASSIGNEES"},
                    {
                      "name": "Status",
                      "options": [
                        {"id": "6ee59bb4", "name": "Epic"},
                        {"id": "f75ad846", "name": "Backlog"}
                      ]
                    },
                    {"name": "Labels", "dataType": "LABELS"},
                    {
                      "name": "Priority",
                      "options": [
                        {"id": "da944a9c", "name": "Medium"}
                      ]
                    },
                    {"name": "test-string", "dataType": "TEXT"},
                    {"name": "test-number", "dataType": "NUMBER"},
                    {"name": "Start date", "dataType": "DATE"},
                    {
                      "name": "test-Iteration",
                      "configuration": {
                        "iterations": [
                          {"id": "2da64e13", "title": "test-Iteration 1", "startDate": "2026-04-06", "duration": 14}
                        ]
                      }
                    }
                  ]
                }
              },
              "fieldValues": {
                "nodes": [
                  {},
                  {},
                  {"text": "some issue title", "field": {"name": "Title"}},
                  {"optionId": "6ee59bb4", "field": {"name": "Status"}}
                ]
              }
            }
          ]
        },
        "timelineItems": {
          "nodes": [
            {
              "__typename": "AddedToProjectV2Event",
              "id": "ATPVTE_sparse1",
              "createdAt": "2026-03-22T17:33:18Z",
              "wasAutomated": false,
              "actor": {},
              "project": {"id": "PVT_kwDOAuqoO84BMo0z"}
            }
          ]
        }
      }
    }
  }
}`

	hc := &http.Client{Transport: &graphqlRoundTripper{body: []byte(responseJSON)}}
	c := new(Corpus)

	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:  "tailscale",
			Repo:   "corp",
			Number: 200,
			User:   &maintpb.GithubUser{Id: 1},
		},
	})

	if err := c.SyncProjectsForIssue(context.Background(), hc, "tailscale", "corp", 200); err != nil {
		t.Fatalf("SyncProjectsForIssue: %v", err)
	}

	gi := c.github.repos[GitHubRepoID{"tailscale", "corp"}].issues[200]
	item := gi.projectItems["PVT_kwDOAuqoO84BMo0z"]
	if item == nil {
		t.Fatal("project item not found")
	}

	// Only Status should have a value.
	if raw := item.fieldValues["Status"]; raw != "6ee59bb4" {
		t.Errorf("Status: got %q, want 6ee59bb4", raw)
	}

	// All other custom fields should be absent.
	for _, name := range []string{"Priority", "test-string", "test-number", "Start date", "test-Iteration"} {
		if _, ok := item.fieldValues[name]; ok {
			t.Errorf("field %q should not have a value (unset)", name)
		}
	}

	// Title (mirror) should not appear.
	if _, ok := item.fieldValues["Title"]; ok {
		t.Errorf("Title should not be in fieldValues (mirror field)")
	}

	// Project fields schema should still be fully populated.
	proj := c.github.projects["PVT_kwDOAuqoO84BMo0z"]
	if proj == nil {
		t.Fatal("project not created")
	}
	wantCustomFields := 6 // Status, Priority, test-string, test-number, Start date, test-Iteration
	if len(proj.Fields) != wantCustomFields {
		var names []string
		for n := range proj.Fields {
			names = append(names, n)
		}
		t.Errorf("proj.Fields = %v (%d), want %d custom fields", names, len(proj.Fields), wantCustomFields)
	}

	// Only 1 timeline event.
	if len(gi.projectEvents) != 1 {
		t.Errorf("projectEvents = %d, want 1", len(gi.projectEvents))
	}
}

// TestSyncProjectsForIssue_MockNoChange verifies that a second sync with
// identical data does not emit a new mutation.
func TestSyncProjectsForIssue_MockNoChange(t *testing.T) {
	const responseJSON = `{
  "data": {
    "repository": {
      "issueOrPullRequest": {
        "issueType": null,
        "projectItems": {
          "nodes": [
            {
              "id": "PVTI_nc",
              "updatedAt": "2026-04-01T00:00:00Z",
              "project": {
                "id": "PVT_nc",
                "number": 1,
                "title": "Test",
                "closed": false,
                "fields": {
                  "nodes": [
                    {
                      "name": "Status",
                      "options": [{"id": "s1", "name": "Todo"}]
                    }
                  ]
                }
              },
              "fieldValues": {
                "nodes": [
                  {"optionId": "s1", "field": {"name": "Status"}}
                ]
              }
            }
          ]
        },
        "timelineItems": {"nodes": []}
      }
    }
  }
}`

	callCount := 0
	hc := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		callCount++
		return &http.Response{
			StatusCode: 200,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body:       io.NopCloser(bytes.NewReader([]byte(responseJSON))),
		}, nil
	})}

	c := new(Corpus)
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:  "test",
			Repo:   "repo",
			Number: 1,
			User:   &maintpb.GithubUser{Id: 1},
		},
	})

	ctx := context.Background()

	// First sync — should produce mutations.
	if err := c.SyncProjectsForIssue(ctx, hc, "test", "repo", 1); err != nil {
		t.Fatalf("first sync: %v", err)
	}
	gi := c.github.repos[GitHubRepoID{"test", "repo"}].issues[1]
	if item := gi.projectItems["PVT_nc"]; item == nil {
		t.Fatal("project item not created after first sync")
	}

	// Count mutations before second sync.
	projBefore := c.github.projects["PVT_nc"]
	itemBefore := gi.projectItems["PVT_nc"]

	// Second sync with identical data — should be a no-op.
	if err := c.SyncProjectsForIssue(ctx, hc, "test", "repo", 1); err != nil {
		t.Fatalf("second sync: %v", err)
	}

	// The project and item pointers should be the same objects (no new mutation processed).
	projAfter := c.github.projects["PVT_nc"]
	itemAfter := gi.projectItems["PVT_nc"]
	if projBefore != projAfter {
		t.Error("project object changed on no-op sync (new mutation was emitted)")
	}
	if itemBefore != itemAfter {
		t.Error("project item object changed on no-op sync (new mutation was emitted)")
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

// TestSyncProjectsForIssue_MockIssueFieldChanges decodes a canned
// ISSUE_FIELD_CHANGED_EVENT response and checks that a second identical sync
// emits no mutation.
func TestSyncProjectsForIssue_MockIssueFieldChanges(t *testing.T) {
	const responseJSON = `{
  "data": {
    "repository": {
      "issueOrPullRequest": {
        "issueType": null,
        "issueFieldValues": {
          "pageInfo": { "hasNextPage": false },
          "nodes": [
            { "__typename": "IssueFieldSingleSelectValue", "field": {"name": "Color"}, "value": "Red" }
          ]
        },
        "issueFieldChanges": {
          "pageInfo": { "hasNextPage": false },
          "nodes": [
            {
              "__typename": "IssueFieldAddedEvent",
              "id": "IFAE_1",
              "createdAt": "2026-03-01T12:00:00Z",
              "value": "Green",
              "actor": {"databaseId": 7, "login": "alice"},
              "issueField": {"name": "Color"}
            },
            {
              "__typename": "IssueFieldChangedEvent",
              "id": "IFCE_1",
              "createdAt": "2026-03-02T12:00:00Z",
              "previousValue": "Green",
              "newValue": "Blue",
              "actor": {"databaseId": 7, "login": "alice"},
              "issueField": {"name": "Color"}
            },
            {
              "__typename": "IssueFieldChangedEvent",
              "id": "IFCE_2",
              "createdAt": "2026-03-03T12:00:00Z",
              "previousValue": "Blue",
              "newValue": "Red",
              "actor": {"databaseId": 7, "login": "alice"},
              "issueField": {"name": "Color"}
            },
            {
              "__typename": "IssueFieldRemovedEvent",
              "id": "IFRE_1",
              "createdAt": "2026-03-04T12:00:00Z",
              "actor": {"databaseId": 7, "login": "alice"},
              "issueField": {"name": "Size"}
            }
          ]
        },
        "projectItems": { "nodes": [] },
        "timelineItems": { "nodes": [] }
      }
    }
  }
}`

	hc := &http.Client{Transport: &graphqlRoundTripper{body: []byte(responseJSON)}}
	c := new(Corpus)
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner: "tailscale", Repo: "corp", Number: 100,
			User: &maintpb.GithubUser{Id: 1},
		},
	})
	if err := c.SyncProjectsForIssue(context.Background(), hc, "tailscale", "corp", 100); err != nil {
		t.Fatalf("SyncProjectsForIssue: %v", err)
	}
	gi := c.github.repos[GitHubRepoID{"tailscale", "corp"}].issues[100]

	var got []*GitHubIssueFieldChange
	gi.ForeachIssueFieldChange(func(ch *GitHubIssueFieldChange) error {
		got = append(got, ch)
		return nil
	})
	// Each event type reports a different pair of values. An added event has
	// no previous value, and a removed event has neither value, because GitHub
	// does not say what the field held.
	want := []struct{ id, field, typ, prev, val string }{
		{"IFAE_1", "Color", "added", "", "Green"},
		{"IFCE_1", "Color", "changed", "Green", "Blue"},
		{"IFCE_2", "Color", "changed", "Blue", "Red"},
		{"IFRE_1", "Size", "removed", "", ""},
	}
	if len(got) != len(want) {
		t.Fatalf("got %d changes, want %d", len(got), len(want))
	}
	for i, w := range want {
		g := got[i]
		if g.ID != w.id || g.FieldName != w.field || g.Type != w.typ ||
			g.PreviousValue != w.prev || g.Value != w.val {
			t.Errorf("change %d = %+v, want %v", i, g, w)
		}
		if g.Actor == nil || g.Actor.ID != 7 {
			t.Errorf("change %d actor = %+v, want id 7", i, g.Actor)
		}
	}
	if !got[0].Created.Equal(time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)) {
		t.Errorf("IFAE_1 created = %v, want 2026-03-01T12:00:00Z", got[0].Created)
	}

	// Re-syncing the identical response must not emit another mutation. Replay
	// rebuilds the slice from scratch, so a redundant mutation would replace
	// these with equal-but-distinct values.
	before := gi.issueFieldChanges[0]
	if err := c.SyncProjectsForIssue(context.Background(), hc, "tailscale", "corp", 100); err != nil {
		t.Fatalf("second SyncProjectsForIssue: %v", err)
	}
	if gi.issueFieldChanges[0] != before {
		t.Error("re-sync replaced the stored changes (a redundant mutation was emitted)")
	}
}

// TestSyncProjectsForIssue_IssueFieldsTruncated verifies that when the
// issueFieldValues connection is paginated (hasNextPage=true), the sync skips
// the issue-fields snapshot rather than persisting a truncated, authoritative
// set that would wholesale-delete the overflow from the corpus.
func TestSyncProjectsForIssue_IssueFieldsTruncated(t *testing.T) {
	const responseJSON = `{
  "data": {
    "repository": {
      "issueOrPullRequest": {
        "issueFieldValues": {
          "pageInfo": { "hasNextPage": true },
          "nodes": [
            { "__typename": "IssueFieldSingleSelectValue", "field": {"name": "Priority"}, "value": "P9" }
          ]
        },
        "projectItems": { "nodes": [] },
        "timelineItems": { "nodes": [] }
      }
    }
  }
}`

	hc := &http.Client{Transport: &graphqlRoundTripper{body: []byte(responseJSON)}}
	c := new(Corpus)

	// Pre-seed the issue with an existing issue-fields snapshot.
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:             "tailscale",
			Repo:              "corp",
			Number:            100,
			User:              &maintpb.GithubUser{Id: 1},
			IssueFieldsSynced: true,
			IssueField: []*maintpb.GithubIssueFieldValue{
				{FieldName: "Color", Value: "Green"},
			},
		},
	})

	if err := c.SyncProjectsForIssue(context.Background(), hc, "tailscale", "corp", 100); err != nil {
		t.Fatalf("SyncProjectsForIssue: %v", err)
	}

	gi := c.github.repos[GitHubRepoID{"tailscale", "corp"}].issues[100]
	// The truncated response must neither clobber the existing snapshot...
	if got, want := gi.IssueFieldValue("Color"), "Green"; got != want {
		t.Errorf("Color = %q, want %q (truncated sync must not overwrite existing fields)", got, want)
	}
	// ...nor apply the partial node it did return.
	if got := gi.IssueFieldValue("Priority"); got != "" {
		t.Errorf("Priority = %q, want empty (truncated nodes must not be applied)", got)
	}
}

// TestSyncProjectsForIssue is an integration test that calls the real GitHub
// GraphQL API and verifies that FieldValues and IssueType are populated in the
// corpus after a sync.
//
// It requires a GitHub personal access token (read:project + repo scopes) in
// the GITHUB_TOKEN environment variable. The issue to sync is configured via:
//
//	MAINTNER_TEST_OWNER  (default: tailscale)
//	MAINTNER_TEST_REPO   (default: tailscale)
//	MAINTNER_TEST_ISSUE  (required — no default; supply a number for an issue
//	                      that belongs to a GitHub Projects V2 project)
//
// Example:
//
//	GITHUB_TOKEN=ghp_... MAINTNER_TEST_ISSUE=12345 \
//	  go test ./maintner/ -run TestSyncProjectsForIssue -v
func TestSyncProjectsForIssue(t *testing.T) {
	token := os.Getenv("GITHUB_TOKEN")
	if token == "" {
		t.Skip("GITHUB_TOKEN not set")
	}
	issueStr := os.Getenv("MAINTNER_TEST_ISSUE")
	if issueStr == "" {
		t.Skip("MAINTNER_TEST_ISSUE not set")
	}
	var issueNum int
	if _, err := fmt.Sscan(issueStr, &issueNum); err != nil || issueNum <= 0 {
		t.Fatalf("MAINTNER_TEST_ISSUE=%q: must be a positive integer", issueStr)
	}

	owner := os.Getenv("MAINTNER_TEST_OWNER")
	if owner == "" {
		owner = "tailscale"
	}
	repo := os.Getenv("MAINTNER_TEST_REPO")
	if repo == "" {
		repo = "tailscale"
	}

	hc := oauth2.NewClient(context.Background(),
		oauth2.StaticTokenSource(&oauth2.Token{AccessToken: token}))

	c := new(Corpus)
	c.processMutationLocked(&maintpb.Mutation{
		GithubIssue: &maintpb.GithubIssueMutation{
			Owner:  owner,
			Repo:   repo,
			Number: int32(issueNum),
			User:   &maintpb.GithubUser{Id: 1},
		},
	})

	ctx := context.Background()
	if err := c.SyncProjectsForIssue(ctx, hc, owner, repo, int32(issueNum)); err != nil {
		t.Fatalf("SyncProjectsForIssue: %v", err)
	}

	gr := c.github.repos[GitHubRepoID{owner, repo}]
	gi := gr.issues[int32(issueNum)]

	t.Logf("IssueType: %q", gi.IssueType)
	t.Logf("issue fields: %d", len(gi.IssueFields))
	for name, val := range gi.IssueFields {
		t.Logf("  %s = %q", name, val)
	}
	t.Logf("issue field changes: %d", len(gi.issueFieldChanges))
	gi.ForeachIssueFieldChange(func(ch *GitHubIssueFieldChange) error {
		actor := ""
		if ch.Actor != nil {
			actor = ch.Actor.Login
		}
		t.Logf("  %s: %s %s %q -> %q by %s (id %s)",
			ch.Created.Format(time.RFC3339), ch.Type, ch.FieldName, ch.PreviousValue, ch.Value, actor, ch.ID)
		return nil
	})
	t.Logf("project items: %d", len(gi.projectItems))
	for projID, item := range gi.projectItems {
		proj := c.github.projects[projID]
		t.Logf("  project %s (%s):", projID, proj.Title)
		item.ForeachFieldValue(func(fv GitHubProjectFieldValue) error {
			t.Logf("    %s (type=%s)", fv.Name(), fv.Type())
			return nil
		})
		if proj != nil {
			for _, f := range proj.Fields {
				t.Logf("    field schema: %s (type=%s)", f.Name, f.Type)
			}
		}
	}
}

// TestGitHubIssue_LastModified verifies that LastModified advances for every
// kind of activity it's meant to track — comments, events, project-board
// events, Projects V2 item field-value/Status changes, and org-level
// issue-field/issue-type edits — and that reactions deliberately do NOT advance
// it.
func TestGitHubIssue_LastModified(t *testing.T) {
	base := t1
	at := func(h int) time.Time { return base.Add(time.Duration(h) * time.Hour) }

	c := new(Corpus)
	repo := GitHubRepoID{"tailscale", "tailscale"}
	const num = 42

	apply := func(m *maintpb.GithubIssueMutation) {
		m.Owner, m.Repo, m.Number = repo.Owner, repo.Repo, num
		c.processMutationLocked(&maintpb.Mutation{GithubIssue: m})
	}
	issue := func() *GitHubIssue { return c.github.repos[repo].issues[num] }
	wantLM := func(step string, want time.Time) {
		t.Helper()
		if got := issue().LastModified(); !got.Equal(want) {
			t.Errorf("after %s: LastModified = %v; want %v", step, got, want)
		}
	}

	// 1. New issue. LastModified == Updated.
	apply(&maintpb.GithubIssueMutation{
		User:    &maintpb.GithubUser{Id: 1, Login: "author"},
		Created: timestamppb.New(base),
		Updated: timestamppb.New(at(1)),
	})
	wantLM("create", at(1))

	// 2. A comment edited later advances LastModified (commentsUpdatedTil).
	apply(&maintpb.GithubIssueMutation{
		Comment: []*maintpb.GithubIssueCommentMutation{{
			Id:      100,
			User:    &maintpb.GithubUser{Id: 1, Login: "author"},
			Created: timestamppb.New(at(1)),
			Updated: timestamppb.New(at(2)),
		}},
	})
	wantLM("comment", at(2))

	// 3. A timeline event advances it (eventMaxTime).
	apply(&maintpb.GithubIssueMutation{
		Event: []*maintpb.GithubIssueEvent{{
			Id:        200,
			EventType: "labeled",
			Created:   timestamppb.New(at(3)),
		}},
	})
	wantLM("event", at(3))

	// 4. A project-board event advances it (blind spot #2).
	apply(&maintpb.GithubIssueMutation{
		ProjectEvent: []*maintpb.GithubProjectEvent{{
			Id:            "PE_1",
			EventType:     "status_changed",
			ProjectNodeId: "PVT_abc",
			Created:       timestamppb.New(at(4)),
		}},
	})
	wantLM("project event", at(4))

	// 5. A Projects V2 item field-value/Status change advances it (blind spot #3).
	apply(&maintpb.GithubIssueMutation{
		ProjectItem: []*maintpb.GithubIssueProjectItem{{
			ProjectNodeId: "PVT_abc",
			ItemNodeId:    "PVTI_1",
			UpdatedAt:     timestamppb.New(at(5)),
		}},
	})
	wantLM("project item", at(5))

	// 6. An org-level issue-field edit advances it via the observation
	//    timestamp (blind spot #1).
	apply(&maintpb.GithubIssueMutation{
		IssueFieldsSynced: true,
		IssueField:        []*maintpb.GithubIssueFieldValue{{FieldName: "Priority", Value: "P1"}},
		MetaChangedDate:   timestamppb.New(at(6)),
	})
	wantLM("issue field", at(6))

	// 7. A reaction created later must NOT advance LastModified.
	apply(&maintpb.GithubIssueMutation{
		Reaction: []*maintpb.GithubReaction{{
			Id:      300,
			UserId:  2,
			Content: "+1",
			Created: timestamppb.New(at(7)),
		}},
	})
	wantLM("reaction (excluded)", at(6))
}
