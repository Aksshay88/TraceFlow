package query

import (
	"encoding/base64"
	"math"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	defaultLimit = 50
	maxLimit     = 100
)

func params(r *http.Request, allowed ...string) (url.Values, error) {
	if len(r.URL.RawQuery) > 4096 {
		return nil, invalid("query parameters are too long")
	}
	values, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return nil, invalid("malformed query parameters")
	}
	for key, occurrences := range values {
		if !slices.Contains(allowed, key) {
			return nil, invalid("unsupported query parameter")
		}
		if len(occurrences) != 1 || occurrences[0] == "" {
			return nil, invalid("parameters must be nonempty and appear once")
		}
	}
	return values, nil
}

func pageLimit(values url.Values) (int, error) {
	value := values.Get("limit")
	if value == "" {
		return defaultLimit, nil
	}
	limit, err := strconv.Atoi(value)
	if err != nil || limit < 1 || limit > maxLimit {
		return 0, invalid("limit must be an integer from 1 to 100")
	}
	return limit, nil
}

func timeBounds(values url.Values) (*int64, *int64, error) {
	read := func(key string) (*int64, error) {
		value := values.Get(key)
		if value == "" {
			return nil, nil
		}
		parsed, err := time.Parse(time.RFC3339Nano, value)
		if err != nil || parsed.Before(time.Unix(0, 0)) || parsed.After(time.Unix(0, math.MaxInt64)) {
			return nil, invalid(key + " must be an RFC3339 timestamp within Unix nanosecond range")
		}
		ns := parsed.UnixNano()
		return &ns, nil
	}
	start, err := read("start_time")
	if err != nil {
		return nil, nil, err
	}
	end, err := read("end_time")
	if err != nil {
		return nil, nil, err
	}
	if start != nil && end != nil && *start >= *end {
		return nil, nil, invalid("start_time must precede end_time")
	}
	return start, end, nil
}

func validService(value string) bool {
	return len(value) <= 255 && strings.TrimSpace(value) != "" && utf8.ValidString(value) && !strings.ContainsRune(value, 0)
}

func encodePosition(timestamp int64, key string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(strconv.FormatInt(timestamp, 10) + ":" + key))
}

func readPosition(cursor string, validKey func(string) bool) (int64, string, error) {
	if len(cursor) > 128 {
		return 0, "", invalid("invalid cursor")
	}
	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return 0, "", invalid("invalid cursor")
	}
	stamp, key, _ := strings.Cut(string(raw), ":")
	ns, err := strconv.ParseInt(stamp, 10, 64)
	if err != nil || ns < 0 || !validKey(key) {
		return 0, "", invalid("invalid cursor")
	}
	return ns, key, nil
}
