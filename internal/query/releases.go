package query

import (
	"net/http"
	"net/url"
	"time"
)

func releaseWindow(values url.Values) (int64, int64, error) {
	start, end, err := timeBounds(values)
	if err != nil {
		return 0, 0, err
	}
	to := time.Now().UnixNano()
	if end != nil {
		to = *end
	}
	from := max(int64(0), to-int64(24*time.Hour))
	if start != nil {
		from = *start
	}
	if from >= to || to-from > int64(7*24*time.Hour) {
		return 0, 0, invalid("choose a positive window of at most seven days")
	}
	return from, to, nil
}

func (s *server) releaseVersions(r *http.Request) (any, error) {
	values, err := params(r, "start_time", "end_time")
	if err != nil {
		return nil, err
	}
	start, end, err := releaseWindow(values)
	if err != nil {
		return nil, err
	}
	return s.store.ReleaseVersions(r.Context(), start, end)
}

func (s *server) releaseComparison(r *http.Request) (any, error) {
	values, err := params(r, "service", "baseline", "candidate", "start_time", "end_time")
	if err != nil {
		return nil, err
	}
	service, baseline, candidate := values.Get("service"), values.Get("baseline"), values.Get("candidate")
	if !validService(service) || !validService(baseline) || !validService(candidate) || baseline == candidate {
		return nil, invalid("a service and two distinct versions are required")
	}
	start, end, err := releaseWindow(values)
	if err != nil {
		return nil, err
	}
	return s.store.ReleaseEndpoints(r.Context(), service, baseline, candidate, start, end)
}
