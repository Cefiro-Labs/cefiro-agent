package handlers

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"
)

type fakeRGW struct {
	out  string
	err  error
	ops  []string
	args map[string]string
}

func (f *fakeRGW) Execute(_ context.Context, _ string, op string, args map[string]string) (string, string, error) {
	f.ops = append(f.ops, op)
	f.args = args
	return f.out, "", f.err
}

type codedErr struct{ code rgwadmin.Code }

func (e codedErr) Error() string          { return "fixed text of " + string(e.code) }
func (e codedErr) RGWCode() rgwadmin.Code { return e.code }
func rgwRequest(op string) *pb.CephAdminCommandRequest {
	return &pb.CephAdminCommandRequest{Namespace: "rook-ceph", Operation: op, Args: map[string]string{"store": "s"}}
}

// An rgw_ operation goes to the RGW executor, every other to the RADOS one.
func TestHandleAdminCommandRoutesByExecutorClass(t *testing.T) {
	rgw := &fakeRGW{out: `{"list":{}}`}
	rados := &countingAdmin{}
	logger := slog.New(slog.DiscardHandler)

	res := HandleAdminCommand(context.Background(), "c1", rgwRequest(rgwadmin.OpUserList), rados, rgw, logger)
	assert.Equal(t, `{"list":{}}`, res.GetCephAdminCommandResponse().GetJsonOutput())
	assert.Empty(t, res.GetCephAdminCommandResponse().GetError())
	assert.False(t, res.GetMutationNotStarted())
	assert.Equal(t, []string{rgwadmin.OpUserList}, rgw.ops)
	assert.Equal(t, map[string]string{"store": "s"}, rgw.args)
	assert.Zero(t, rados.calls, "the RADOS executor never saw it")

	_ = HandleAdminCommand(context.Background(), "c2", rgwRequest("osd_out"), rados, rgw, logger)
	assert.Equal(t, 1, rados.calls)
	assert.Len(t, rgw.ops, 1, "the RGW executor never saw a RADOS operation")
}

func TestHandleAdminCommandWithoutRGWExecutorRefusesAsNotStarted(t *testing.T) {
	res := HandleAdminCommand(context.Background(), "c1", rgwRequest(rgwadmin.OpKeyCreate), &countingAdmin{}, nil, slog.New(slog.DiscardHandler))
	r := res.GetCephAdminCommandResponse()
	assert.True(t, res.GetMutationNotStarted())
	assert.Equal(t, "rgw:disabled", r.GetStatus())
	assert.Equal(t, rgwadmin.Text(rgwadmin.CodeDisabled, true), r.GetError())
	assert.Empty(t, r.GetJsonOutput())
}

// A failure carries the code's status and fixed text, never the error's own text
// and never an output; the logs hold no output either.
func TestHandleAdminCommandRGWFailuresAreCodes(t *testing.T) {
	for _, tc := range []struct {
		op         string
		code       rgwadmin.Code
		notStarted bool
	}{
		{rgwadmin.OpUserRemove, rgwadmin.CodeUserOwnsBuckets, true},
		{rgwadmin.OpKeyCreate, rgwadmin.CodeTimeout, false},
		{rgwadmin.OpUserInfo, rgwadmin.CodeTimeout, false},
		{rgwadmin.OpUserInfo, rgwadmin.CodeNoSuchUser, true},
	} {
		var logs bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
		rgw := &fakeRGW{out: "CANARY-SECRET-OUT", err: codedErr{tc.code}}
		res := HandleAdminCommand(context.Background(), "c", rgwRequest(tc.op), nil, rgw, logger)
		r := res.GetCephAdminCommandResponse()
		assert.Equal(t, tc.notStarted, res.GetMutationNotStarted(), tc.op)
		assert.Equal(t, rgwadmin.Status(tc.code), r.GetStatus())
		assert.Equal(t, rgwadmin.Text(tc.code, !rgwadmin.IsReadOnly(tc.op)), r.GetError())
		assert.Empty(t, r.GetJsonOutput())
		assert.NotContains(t, logs.String(), "CANARY")
		assert.NotContains(t, logs.String(), "fixed text of")
	}
	// An error that names no code is a gateway error, unknown for a mutation.
	res := HandleAdminCommand(context.Background(), "c", rgwRequest(rgwadmin.OpKeyCreate), nil, &fakeRGW{err: errors.New("secret CANARY")}, slog.New(slog.DiscardHandler))
	r := res.GetCephAdminCommandResponse()
	require.Equal(t, "rgw:gateway_error", r.GetStatus())
	assert.False(t, res.GetMutationNotStarted())
	assert.NotContains(t, r.GetError(), "CANARY")
}

type countingAdmin struct{ calls int }

func (c *countingAdmin) ExecuteBoundAdminCommand(context.Context, string, string, map[string]string, string) (string, string, error) {
	c.calls++
	return "{}", "", nil
}

type preReadErr struct{ code rgwadmin.Code }

func (e preReadErr) Error() string            { return "read failed" }
func (e preReadErr) RGWCode() rgwadmin.Code   { return e.code }
func (e preReadErr) MutationNotStarted() bool { return true }

// A failed read before a write is not started and says so with the read's text
// (criterion 37), whatever code the read failed with.
func TestHandleAdminCommandPreReadFailureIsNotStarted(t *testing.T) {
	res := HandleAdminCommand(context.Background(), "c", rgwRequest(rgwadmin.OpKeyRemove), nil, &fakeRGW{err: preReadErr{rgwadmin.CodeTimeout}}, slog.New(slog.DiscardHandler))
	assert.True(t, res.GetMutationNotStarted())
	assert.Equal(t, rgwadmin.Text(rgwadmin.CodeTimeout, false), res.GetCephAdminCommandResponse().GetError())
}

// The show-once secret of a successful operation is in the result and in no log
// line the handler writes.
func TestHandleAdminCommandNeverLogsAShowOnceSecret(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	rgw := &fakeRGW{out: `{"secret":{"kind":"s3","secret_key":"CANARY-SHOW-ONCE-SECRET"}}`}
	res := HandleAdminCommand(context.Background(), "c", rgwRequest(rgwadmin.OpKeyCreate), nil, rgw, logger)
	assert.Contains(t, res.GetCephAdminCommandResponse().GetJsonOutput(), "CANARY-SHOW-ONCE-SECRET")
	assert.NotEmpty(t, logs.String())
	assert.NotContains(t, logs.String(), "CANARY")
}

// A bucket write that failed after its guard read carries what the read saw (the audit's before), and a failure of
// anything else carries nothing: the gateway's text is never carried, and the error text is the operation's
// (docs/specs/object-buckets.md, criteria 13, 14 and 17).
func TestHandleAdminCommandBucketWriteFailureCarriesTheGuardRead(t *testing.T) {
	const before = `{"before":{"bucket":"photos","owner":"alice","size_bytes":10,"size_actual_bytes":4096,"objects":2}}`
	for _, tc := range []struct {
		op         string
		code       rgwadmin.Code
		notStarted bool
		carries    bool
		text       string
	}{
		{rgwadmin.OpBucketRemove, rgwadmin.CodeGatewayError, false, true, "Outcome unknown: some of the bucket's objects may have been removed. Read the bucket again after a few minutes: Cefiro settles the removal from that read"},
		{rgwadmin.OpBucketLink, rgwadmin.CodeTimeout, false, true, "Outcome unknown: read the bucket's owner before retrying"},
		{rgwadmin.OpBucketQuotaSet, rgwadmin.CodeQuotaBelowUsage, true, true, rgwadmin.Text(rgwadmin.CodeQuotaBelowUsage, true)},
		{rgwadmin.OpBucketRateLimitSet, rgwadmin.CodeManagedUnchecked, true, true, "Could not check whether Rook, a COSI driver or Cefiro manages this bucket or user; nothing was changed"},
		{rgwadmin.OpUserRemove, rgwadmin.CodeUserOwnsBuckets, true, false, rgwadmin.Text(rgwadmin.CodeUserOwnsBuckets, true)},
		{rgwadmin.OpBucketList, rgwadmin.CodeTimeout, false, false, rgwadmin.Text(rgwadmin.CodeTimeout, false)},
	} {
		var logs bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
		rgw := &fakeRGW{out: before, err: codedErr{tc.code}}
		res := HandleAdminCommand(context.Background(), "c", rgwRequest(tc.op), nil, rgw, logger)
		r := res.GetCephAdminCommandResponse()
		assert.Equal(t, tc.notStarted, res.GetMutationNotStarted(), tc.op)
		assert.Equal(t, rgwadmin.Status(tc.code), r.GetStatus())
		assert.Equal(t, tc.text, r.GetError(), tc.op)
		if tc.carries {
			assert.JSONEq(t, before, r.GetJsonOutput(), tc.op)
		} else {
			assert.Empty(t, r.GetJsonOutput(), tc.op)
		}
		assert.NotContains(t, logs.String(), "alice", "the output is never logged")
		assert.NotContains(t, r.GetError(), "fixed text of")
	}
}
