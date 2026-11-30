package query

import "net/http"

func (s *server) dependencies(r *http.Request) (any, error) {
	values, err := params(r, "start_time", "end_time")
	if err != nil {
		return nil, err
	}
	start, end, err := releaseWindow(values)
	if err != nil {
		return nil, err
	}
	return s.store.Dependencies(r.Context(), start, end)
}
