package rgwadmin

import (
	"context"
	"sort"
	"strings"
	"sync"

	"github.com/ceph/go-ceph/rgw/admin"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	api "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"
)

const (
	listLimit   = 200
	listWorkers = 4
)

// opUserList lists the ids under the prefix (sorted), then reads the info of
// the first 200 with at most four calls at a time inside one budget. An id
// whose read failed, or that the budget did not reach, is in unread (criterion 35).
func opUserList(ctx context.Context, s *session, args map[string]string) (api.Result, error) {
	ctx, cancel := context.WithTimeout(ctx, s.e.timeouts.list)
	defer cancel()
	var ids *[]string
	err := s.call(ctx, func(c context.Context, a *admin.API) error {
		var e error
		ids, e = a.GetUsers(c)
		return e
	})
	if err != nil {
		return api.Result{}, err
	}
	listed := filterIDs(ids, args[api.ArgPrefix])
	list := &api.UserList{Users: []api.UserSummary{}, Total: len(listed), Unread: []string{}}
	if len(listed) > listLimit {
		list.Truncated = true
		listed = listed[:listLimit]
	}
	rows := s.readSummaries(ctx, listed)
	for i, id := range listed {
		if rows[i] == nil {
			list.Unread = append(list.Unread, id)
			continue
		}
		list.Users = append(list.Users, *rows[i])
	}
	return api.Result{List: list}, nil
}

func filterIDs(ids *[]string, prefix string) []string {
	out := []string{}
	if ids == nil {
		return out
	}
	for _, id := range *ids {
		if strings.HasPrefix(id, prefix) {
			out = append(out, id)
		}
	}
	sort.Strings(out)
	return out
}

// readSummaries reads the ids with a bounded pool. A worker that panics or fails
// leaves its row nil; the panic value is dropped, not logged.
func (s *session) readSummaries(ctx context.Context, ids []string) []*api.UserSummary {
	rows := make([]*api.UserSummary, len(ids))
	next := make(chan int)
	var wg sync.WaitGroup
	for w := 0; w < listWorkers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			worker := s.fork()
			for i := range next {
				rows[i] = worker.readSummary(ctx, ids[i])
			}
		}()
	}
	for i := range ids {
		next <- i
	}
	close(next)
	wg.Wait()
	return rows
}

func (s *session) readSummary(ctx context.Context, id string) (row *api.UserSummary) {
	defer func() {
		if recover() != nil {
			// The value is dropped, not logged: it could hold a response.
			metrics.CountPanic("rgwadmin", "list_worker")
			row = nil
		}
	}()
	if ctx.Err() != nil {
		return nil
	}
	state, err := s.readUser(ctx, id)
	if err != nil {
		return nil
	}
	sum := summaryOf(state.user, state.system, state.admin)
	if sum.UserID == "" {
		sum.UserID = id
	}
	return &sum
}
