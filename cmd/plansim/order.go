package main

import (
	"sort"
	"vram-governor/internal/trace"
)

func sortRecords(records []trace.Record) {
	sort.SliceStable(records, func(i, j int) bool {
		if records[i].Arrival.Equal(records[j].Arrival) {
			return records[i].ID < records[j].ID
		}
		return records[i].Arrival.Before(records[j].Arrival)
	})
}
