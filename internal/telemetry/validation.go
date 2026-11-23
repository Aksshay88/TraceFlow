package telemetry

import (
	"encoding/hex"
	"errors"
	"fmt"

	common "go.opentelemetry.io/proto/otlp/common/v1"
)

const (
	MaxRequestBytes    = 4 << 20
	MaxRecordsPerBatch = 1024
	MaxRecordBytes     = 512 << 10
	MaxBatchBytes      = 8 << 20
	maxCollectionSize  = 128
	maxValueDepth      = 16
	maxServiceNameSize = 255
)

// ErrLimitExceeded signals a payload that must be reduced before retrying.
var ErrLimitExceeded = errors.New("telemetry payload limit exceeded")

func limit(field string, count, max int) error {
	if count > max {
		return fmt.Errorf("%w: %s has %d, maximum is %d", ErrLimitExceeded, field, count, max)
	}
	return nil
}

func identifier(field string, raw []byte, size int, optional bool) (string, error) {
	if len(raw) == 0 && optional {
		return "", nil
	}
	if len(raw) == size {
		for _, b := range raw {
			if b != 0 {
				return hex.EncodeToString(raw), nil
			}
		}
	}
	return "", fmt.Errorf("%s must be a nonzero %d-byte identifier", field, size)
}

func attributes(list []*common.KeyValue, depth int) (map[string]any, error) {
	if len(list) == 0 {
		return nil, nil
	}
	if err := limit("attribute list entries", len(list), maxCollectionSize); err != nil {
		return nil, err
	}
	result := make(map[string]any, len(list))
	for _, item := range list {
		key := item.GetKey()
		if key == "" || item.GetKeyStrindex() != 0 {
			return nil, errors.New("attribute keys must be nonempty strings")
		}
		if _, exists := result[key]; exists {
			return nil, errors.New("attribute keys must be unique within a list")
		}
		value, err := anyValue(item.GetValue(), depth)
		if err != nil {
			return nil, err
		}
		result[key] = value
	}
	return result, nil
}
