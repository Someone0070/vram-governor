package warmkeeper

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"
)

// A node runs one llama.cpp router per GPU and per GPU set; the keeper must
// see all of them (watching only the first one left the 27B, which runs on
// three cards, unpinned). RouterURL "auto" finds them from their systemd
// units on every poll, so a route added later is picked up; otherwise it is
// a comma-separated list of base URLs.

var unitDir = "/etc/systemd/system"

var portFlag = regexp.MustCompile(`--port (\d+)`)

// routerURLs lists the routers to watch.
func routerURLs(configured string) []string {
	if configured != "" && configured != "auto" {
		var out []string
		for _, url := range strings.Split(configured, ",") {
			if url = strings.TrimSpace(url); url != "" {
				out = append(out, url)
			}
		}
		return out
	}
	units, _ := filepath.Glob(filepath.Join(unitDir, "llama-*.service"))
	sort.Strings(units)
	var out []string
	for _, unit := range units {
		text, err := os.ReadFile(unit)
		if err != nil {
			continue
		}
		// a drop-in's ExecStart replaces the unit's
		dropins, _ := filepath.Glob(unit + ".d/*.conf")
		sort.Strings(dropins)
		for _, dropin := range dropins {
			if extra, err := os.ReadFile(dropin); err == nil {
				text = append(append(text, '\n'), extra...)
			}
		}
		if ports := portFlag.FindAllSubmatch(text, -1); len(ports) > 0 {
			out = append(out, "http://127.0.0.1:"+string(ports[len(ports)-1][1]))
		}
	}
	return out
}

// fetchAllRouterModels merges every router's models: a model is loaded if
// any router has it loaded.
func fetchAllRouterModels(ctx context.Context, client *http.Client, configured string) ([]RouterModel, error) {
	urls := routerURLs(configured)
	if len(urls) == 0 {
		return nil, fmt.Errorf("no llama.cpp router found")
	}
	byID := map[string]*RouterModel{}
	var order []string
	failures := 0
	var lastErr error
	for _, url := range urls {
		list, err := fetchRouterModels(ctx, client, url)
		if err != nil {
			failures++
			lastErr = err
			continue
		}
		for _, rm := range list {
			merged := byID[rm.ID]
			if merged == nil {
				copy := rm
				byID[rm.ID] = &copy
				order = append(order, rm.ID)
				continue
			}
			merged.Loaded = merged.Loaded || rm.Loaded
			if len(merged.Files) == 0 {
				merged.Files = rm.Files
			}
		}
	}
	if failures == len(urls) {
		return nil, lastErr
	}
	out := make([]RouterModel, 0, len(order))
	for _, id := range order {
		out = append(out, *byID[id])
	}
	return out, nil
}

// hintMaxAge drops a hint the node agent stopped refreshing (the controller
// resends it every minute while connected).
const hintMaxAge = 3 * time.Minute

// hinted reads the controller's list of models with queued work.
func (k *Keeper) hinted() []string {
	if k.cfg.HintPath == "" {
		return nil
	}
	data, err := os.ReadFile(k.cfg.HintPath)
	if err != nil {
		return nil
	}
	var hint struct {
		Models []string  `json:"models"`
		At     time.Time `json:"at"`
	}
	if json.Unmarshal(data, &hint) != nil || k.now().Sub(hint.At) > hintMaxAge {
		return nil
	}
	return hint.Models
}
