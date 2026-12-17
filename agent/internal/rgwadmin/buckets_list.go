package rgwadmin

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	api "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"
)

const (
	// bucketPageSize is max-entries of one metadata list page; with api.BucketListNames it makes at most ten pages.
	bucketPageSize = 1000
	bucketMaxPages = api.BucketListNames / bucketPageSize
)

// wireKeyPage is a metadata list page. With max-entries RGW answers keys, truncated, count and marker; a gateway
// that answers a bare array sends one complete page. Keys and Marker are pointers so that an absent member can be
// told from an empty one: a page without keys is not a page.
type wireKeyPage struct {
	Keys      *[]string `json:"keys"`
	Truncated *flexBool `json:"truncated"`
	Marker    *string   `json:"marker"`
}

// keyPage is a validated page.
type keyPage struct {
	Keys      []string
	Truncated bool
	Marker    string
}

// decodeKeyPage accepts a JSON array, or an object whose keys member is an array (an explicit empty one is a valid
// empty page), whose truncated member is a boolean and, when truncated, that carries a marker string. Anything else
// (null, {}, {"keys":null}) is not read as a final page: an answer without an inventory is not an empty store.
func decodeKeyPage(body []byte) (keyPage, bool) {
	trimmed := strings.TrimSpace(string(body))
	if strings.HasPrefix(trimmed, "[") {
		var keys []string
		if json.Unmarshal(body, &keys) != nil || keys == nil {
			return keyPage{}, false
		}
		return keyPage{Keys: keys}, true
	}
	var wire wireKeyPage
	if json.Unmarshal(body, &wire) != nil || wire.Keys == nil || *wire.Keys == nil || wire.Truncated == nil {
		return keyPage{}, false
	}
	page := keyPage{Keys: *wire.Keys, Truncated: bool(*wire.Truncated)}
	if page.Truncated {
		if wire.Marker == nil {
			return keyPage{}, false
		}
		page.Marker = *wire.Marker
	}
	return page, true
}

// bucketNames lists the names of the store page by page (GET /admin/metadata/bucket?max-entries=1000&marker=<m>,
// at most ten pages and 10,000 names, including gateways that ignore max-entries). A page that cannot be read fails
// the list: a list cut short without saying so would read as the whole store.
func (s *session) bucketNames(ctx context.Context) (names []string, truncated bool, err error) {
	marker := ""
	for page := 0; page < bucketMaxPages; page++ {
		q := url.Values{"max-entries": {strconv.Itoa(bucketPageSize)}}
		if marker != "" {
			q.Set("marker", marker)
		}
		body, err := s.signed(ctx, http.MethodGet, pathMetadataBucket, q)
		if err != nil {
			return nil, false, signedFailure(err, false)
		}
		got, ok := decodeKeyPage(body)
		if !ok {
			return nil, false, refuse(api.CodeInvalidResponse, false)
		}
		remaining := api.BucketListNames - len(names)
		if len(got.Keys) >= remaining {
			return append(names, got.Keys[:remaining]...), len(got.Keys) > remaining || got.Truncated, nil
		}
		names = append(names, got.Keys...)
		if !got.Truncated {
			return names, false, nil
		}
		if got.Marker == "" || got.Marker == marker {
			// A truncated page that gives no way on: the rest cannot be read.
			return names, true, nil
		}
		marker = got.Marker
	}
	return names, true, nil
}

// opBucketList lists the names under the prefix (sorted), then makes the guard read of the first 200 with at most
// four calls at a time inside one budget. A name outside the bucket form is not read, and a name whose read failed
// or that the budget did not reach is in unread (criterion 6).
func opBucketList(ctx context.Context, s *session, args map[string]string) (api.Result, error) {
	ctx, cancel := context.WithTimeout(ctx, s.e.timeouts.list)
	defer cancel()
	all, more, err := s.bucketNames(ctx)
	if err != nil {
		return api.Result{}, err
	}
	prefix := args[api.ArgPrefix]
	seen := map[string]bool{}
	listed := []string{}
	for _, n := range all {
		if strings.HasPrefix(n, prefix) && !seen[n] {
			seen[n] = true
			listed = append(listed, n)
		}
	}
	sort.Strings(listed)
	list := &api.BucketList{Buckets: []api.BucketStats{}, Total: len(listed), Truncated: more, Unread: []string{}}
	if len(listed) > api.BucketListReads {
		list.Truncated = true
		listed = listed[:api.BucketListReads]
	}
	rows := s.readBucketRows(ctx, listed)
	for i, name := range listed {
		if rows[i] == nil {
			list.Unread = append(list.Unread, name)
			continue
		}
		list.Buckets = append(list.Buckets, *rows[i])
	}
	return api.Result{BucketList: list}, nil
}

// readBucketRows makes the guard reads with a bounded pool. A name outside the bucket form is never sent to the
// gateway; a worker that panics or fails leaves its row nil, and the panic value is dropped, not logged.
func (s *session) readBucketRows(ctx context.Context, names []string) []*api.BucketStats {
	rows := make([]*api.BucketStats, len(names))
	next := make(chan int)
	var wg sync.WaitGroup
	for w := 0; w < listWorkers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			worker := s.fork()
			for i := range next {
				rows[i] = worker.readBucketRow(ctx, names[i])
			}
		}()
	}
	for i := range names {
		next <- i
	}
	close(next)
	wg.Wait()
	return rows
}

func (s *session) readBucketRow(ctx context.Context, name string) (row *api.BucketStats) {
	defer func() {
		if recover() != nil {
			metrics.CountPanic("rgwadmin", "list_worker")
			row = nil
		}
	}()
	if ctx.Err() != nil || !api.ValidBucket(name) {
		return nil
	}
	g, err := s.readBucket(ctx, name)
	if err != nil {
		return nil
	}
	return g.stats
}
