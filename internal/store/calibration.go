package store

import (
	"context"
	"time"
)

// CalibrationHistoryStore is an optional durable store for node-reported runs.
type CalibrationHistoryStore interface {
	UpsertCalibration(context.Context, string, string, time.Time, *time.Time, string, []byte) error
	ListCalibrations(context.Context, string, int) ([][]byte, error)
}
