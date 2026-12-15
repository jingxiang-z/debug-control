package httpapi

import (
	"context"
	"database/sql"
	"errors"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jingxiang-z/sreplane/internal/auth"
	"github.com/jingxiang-z/sreplane/internal/controlplane/auditlog"
	v1 "github.com/jingxiang-z/sreplane/pkg/client/v1"
	authz "k8s.io/api/authorization/v1"
)

const auditID = "6cab67ab-916c-43f1-8047-d02cffe17063"

type audits struct {
	list func(auditlog.ListParams) ([]auditlog.AuditEntry, error)
	get  func(string) (auditlog.AuditEntry, error)
}

func (a audits) List(_ context.Context, p auditlog.ListParams) ([]auditlog.AuditEntry, error) {
	return a.list(p)
}
func (a audits) Get(_ context.Context, id string) (auditlog.AuditEntry, error) { return a.get(id) }

func auditClient(t *testing.T, store AuditReader, review reviewFunc, token string) *v1.Client {
	t.Helper()
	a, err := auth.NewTokenReviewAuthenticator(auth.TokenReviewConfig{Client: tokens{}})
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(New(Config{Authenticator: a, Reviewer: review, AuditStore: store}))
	t.Cleanup(ts.Close)
	client, err := v1.NewClient(ts.URL, v1.WithToken(token))
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func TestAuditSDK(t *testing.T) {
	zero, ms := int32(0), int32(14)
	now := time.Now().UTC()
	row := auditlog.AuditEntry{ID: auditID, Machine: id, Actor: "a+b", RequestID: "op-1", Action: "exec", Command: "echo", Args: []string{"hello world"}, Result: "ok", BytesTransferred: 1 << 34, ExitCode: &zero, StartTime: now, EndTime: now, RecordedAt: now}
	log := auditlog.AuditEntry{Action: "logs", Source: "journal:app", OriginalActor: "alice", CancellationActor: "bob", TimeToKillMs: &ms}
	store := audits{
		list: func(p auditlog.ListParams) ([]auditlog.AuditEntry, error) {
			switch p.Offset {
			case 0:
				if p != (auditlog.ListParams{Machine: id, Actor: "a+b", Action: "exec", Limit: 2}) {
					t.Errorf("filters: %+v", p)
				}
				return []auditlog.AuditEntry{row, row}, nil
			case 1:
				if p.Limit != 2 {
					t.Errorf("limit: %d", p.Limit)
				}
				return []auditlog.AuditEntry{row}, nil
			default:
				t.Errorf("offset %d", p.Offset)
				return nil, nil
			}
		},
		get: func(key string) (auditlog.AuditEntry, error) {
			if key != auditID {
				t.Errorf("lookup %q", key)
			}
			return row, nil
		},
	}
	allowed := reviewFunc(func(s authz.SubjectAccessReviewSpec) authz.SubjectAccessReviewStatus {
		a := s.ResourceAttributes
		ok := s.User == "alice" && a.Resource == "audits" && ((a.Verb == "list" && a.Name == "") || (a.Verb == "get" && a.Name == auditID))
		return authz.SubjectAccessReviewStatus{Allowed: ok}
	})
	c := auditClient(t, store, allowed, "valid")
	opts := v1.ListAuditsOptions{MachineID: id, Actor: "a+b", Action: "exec", PageSize: 1}
	page, err := c.ListAudits(t.Context(), opts)
	if err != nil || len(page.Items) != 1 || page.NextPageToken == "" {
		t.Fatalf("page: %+v %v", page, err)
	}
	r, err := c.GetAudit(t.Context(), page.Items[0].ID)
	want := v1.AuditRecord{ID: auditID, MachineID: id, OperationID: "op-1", Actor: "a+b", Action: "exec", Command: "echo", Args: row.Args, Result: "ok", ExitCode: &zero, BytesTransferred: 1 << 34, StartTime: now, EndTime: now, RecordedAt: now}
	if err != nil || !reflect.DeepEqual(r, &want) || !reflect.DeepEqual(page.Items[0], want) {
		t.Fatalf("record: %+v, page: %+v, error: %v", r, page, err)
	}
	opts.PageToken = page.NextPageToken
	page, err = c.ListAudits(t.Context(), opts)
	if err != nil || len(page.Items) != 1 || page.NextPageToken != "" {
		t.Fatalf("last page: %+v %v", page, err)
	}
	c = auditClient(t, audits{list: func(p auditlog.ListParams) ([]auditlog.AuditEntry, error) {
		if p.Limit != 501 {
			t.Errorf("limit %d", p.Limit)
		}
		return []auditlog.AuditEntry{log}, nil
	}}, allowed, "valid")
	page, err = c.ListAudits(t.Context(), v1.ListAuditsOptions{PageSize: 1000})
	if err != nil || len(page.Items) != 1 {
		t.Fatalf("logs: %+v %v", page, err)
	}
	item := page.Items[0]
	if item.ExitCode != nil || item.Source != log.Source || item.CancellationActor != "bob" || item.OriginalActor != "alice" || item.TimeToKillMs == nil || *item.TimeToKillMs != ms {
		t.Fatalf("log: %+v", item)
	}
}

func TestAuditErrors(t *testing.T) {
	allow := reviewFunc(func(authz.SubjectAccessReviewSpec) authz.SubjectAccessReviewStatus {
		return authz.SubjectAccessReviewStatus{Allowed: true}
	})
	listOnly := reviewFunc(func(s authz.SubjectAccessReviewSpec) authz.SubjectAccessReviewStatus {
		return authz.SubjectAccessReviewStatus{Allowed: s.ResourceAttributes.Verb == "list"}
	})
	check := func(err error, status int) {
		t.Helper()
		var e *v1.APIError
		if !errors.As(err, &e) || e.StatusCode != status || e.Code == "" || strings.Contains(e.Message, "private") {
			t.Fatalf("expected HTTP %d, got %v", status, err)
		}
	}
	// Unconfigured callbacks fail the test on any premature database access.
	c := auditClient(t, audits{}, listOnly, "valid")
	_, err := c.GetAudit(t.Context(), auditID)
	check(err, 403)
	c = auditClient(t, audits{}, allow, "invalid")
	_, err = c.ListAudits(t.Context(), v1.ListAuditsOptions{})
	check(err, 401)
	c = auditClient(t, audits{}, allow, "valid")
	_, err = c.GetAudit(t.Context(), "not-a-uuid")
	check(err, 400)
	for _, opts := range []v1.ListAuditsOptions{{Action: "bad"}, {PageToken: "-1"}, {PageToken: "bad"}} {
		_, err = c.ListAudits(t.Context(), opts)
		check(err, 400)
	}
	c = auditClient(t, nil, allow, "valid")
	_, err = c.GetAudit(t.Context(), auditID)
	check(err, 503)
	_, err = c.ListAudits(t.Context(), v1.ListAuditsOptions{})
	check(err, 503)
	c = auditClient(t, audits{
		get:  func(string) (auditlog.AuditEntry, error) { return auditlog.AuditEntry{}, sql.ErrNoRows },
		list: func(auditlog.ListParams) ([]auditlog.AuditEntry, error) { return nil, errors.New("private SQL error") },
	}, allow, "valid")
	_, err = c.GetAudit(t.Context(), auditID)
	check(err, 404)
	_, err = c.ListAudits(t.Context(), v1.ListAuditsOptions{})
	check(err, 503)
}
