// plansim compares admission policies using content-free trace/capability exports.
package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
	"vram-governor/internal/planner"
	"vram-governor/internal/planner/sim"
	"vram-governor/internal/trace"
)

func source(path string) (io.ReadCloser, error) {
	if strings.HasPrefix(path, "http://") || strings.HasPrefix(path, "https://") {
		req, err := http.NewRequest(http.MethodGet, path, nil)
		if err != nil {
			return nil, err
		}
		if token := os.Getenv("PLANSIM_TOKEN"); token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		client := &http.Client{Timeout: 30 * time.Second}
		response, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		if response.StatusCode != http.StatusOK {
			response.Body.Close()
			return nil, fmt.Errorf("export returned HTTP %d", response.StatusCode)
		}
		return response.Body, nil
	}
	return os.Open(path)
}
func execute(args []string, out io.Writer) error {
	flags := flag.NewFlagSet("plansim", flag.ContinueOnError)
	validate := flags.Bool("validate", false, "compare today replay with actual trace outcomes")
	details := flags.Bool("details", false, "include per-job replay and validation results")
	tracePath := flags.String("trace", "", "trace JSONL file or admin URL")
	capabilityPath := flags.String("capability", "", "capability JSON file or admin URL")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *tracePath == "" || *capabilityPath == "" {
		return fmt.Errorf("-trace and -capability are required")
	}
	input, err := source(*tracePath)
	if err != nil {
		return err
	}
	defer input.Close()
	records := []trace.Record{}
	scanner := bufio.NewScanner(input)
	scanner.Buffer(make([]byte, 4096), 4<<20)
	for scanner.Scan() {
		if strings.TrimSpace(scanner.Text()) == "" {
			continue
		}
		var r trace.Record
		if err = json.Unmarshal(scanner.Bytes(), &r); err != nil {
			return fmt.Errorf("trace row %d: %w", len(records)+1, err)
		}
		records = append(records, r)
	}
	if err = scanner.Err(); err != nil {
		return err
	}
	capInput, err := source(*capabilityPath)
	if err != nil {
		return err
	}
	defer capInput.Close()
	var views []planner.CapabilityView
	if err = json.NewDecoder(capInput).Decode(&views); err != nil {
		return err
	}
	evidence := sim.BuildEvidence(records, views)
	results := []sim.Metrics{}
	var replayErr error
	var validation sim.Validation
	for _, policy := range []string{"today", "planner"} {
		r, err := sim.ReplayRecords(evidence, records, policy)
		if policy == "today" && *validate {
			validation = sim.Validate(records, r)
		}
		if err != nil && replayErr == nil {
			replayErr = err
		}
		if !*details {
			r.Jobs = nil
		}
		if len(r.UnplacedExamples) > 5 {
			r.UnplacedExamples = r.UnplacedExamples[:5]
		}
		results = append(results, r)
	}
	encoder := json.NewEncoder(out)
	encoder.SetIndent("", "  ")
	if *validate {
		if !*details {
			validation.PerJob = nil
		}
		err = encoder.Encode(struct {
			Validation sim.Validation `json:"validation"`
			Comparison []sim.Metrics  `json:"comparison"`
		}{validation, results})
	} else {
		err = encoder.Encode(results)
	}
	if err != nil {
		return err
	}
	return replayErr
}
func main() {
	if err := execute(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
