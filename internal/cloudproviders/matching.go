package cloudproviders

import (
	"regexp"
	"sort"
	"strings"
)

type ModelMatch struct {
	LBModel    string
	Confidence float64
}

var quantSuffix = regexp.MustCompile(`-(?:q[0-9]+(?:-[0-9]+|-[km](?:-[sml])?)?|fp[0-9]+|bf[0-9]+|awq|gguf)$`)
var sizeToken = regexp.MustCompile(`^a?[0-9]+[bm]$`)
var familyVersion = regexp.MustCompile(`^([a-z]+)([0-9].*)$`)

func normalizeModel(id string) string {
	id = strings.ToLower(strings.TrimSpace(id))
	if i := strings.LastIndexByte(id, '/'); i >= 0 {
		id = id[i+1:]
	}
	id = strings.NewReplacer("_", "-", ".", "-", " ", "-").Replace(id)
	for {
		next := quantSuffix.ReplaceAllString(id, "")
		if next == id {
			return id
		}
		id = next
	}
}

func modelTokens(id string) (tokens, sizes, core map[string]bool) {
	tokens, sizes, core = map[string]bool{}, map[string]bool{}, map[string]bool{}
	parts := strings.FieldsFunc(id, func(r rune) bool { return r == '-' })
	var versions []string
	for i, part := range parts {
		if part == "it" {
			part = "instruct"
		}
		if sizeToken.MatchString(part) {
			sizes[part], tokens[part] = true, true
			continue
		}
		if m := familyVersion.FindStringSubmatch(part); m != nil {
			tokens[m[1]], tokens[m[2]] = true, true
			core[m[1]], core[m[2]] = true, true
			versions = append(versions, m[2])
		} else {
			tokens[part] = true
			if i == 0 || strings.ContainsAny(part, "0123456789") {
				core[part] = true
			}
			if strings.ContainsAny(part, "0123456789") {
				versions = append(versions, part)
			}
		}
	}
	// Token sets alone would treat version 3.8 as equivalent to version 8.3.
	if len(versions) > 0 {
		core["version:"+strings.Join(versions, "-")] = true
	}
	return
}

func sameTokens(a, b map[string]bool) bool {
	if len(a) != len(b) {
		return false
	}
	for k := range a {
		if !b[k] {
			return false
		}
	}
	return true
}

// matchModels is deliberately conservative about family, version and size.
func matchModels(lbModels, providerModels []string) map[string]ModelMatch {
	lbModels = append([]string(nil), lbModels...)
	sort.Strings(lbModels)
	out := make(map[string]ModelMatch, len(providerModels))
	for _, provider := range providerModels {
		p := normalizeModel(provider)
		pt, ps, pc := modelTokens(p)
		best := ModelMatch{}
		for _, lb := range lbModels {
			n := normalizeModel(lb)
			if n == "" || p == "" {
				continue
			}
			confidence := 0.0
			if p == n {
				confidence = 1
			} else {
				lt, ls, lc := modelTokens(n)
				if !sameTokens(ps, ls) || !sameTokens(pc, lc) {
					continue
				}
				common := 0
				for token := range pt {
					if lt[token] {
						common++
					}
				}
				confidence = float64(common) / float64(len(pt)+len(lt)-common)
				if confidence == 1 {
					confidence = .98
				}
			}
			if confidence >= .8 && confidence > best.Confidence {
				best = ModelMatch{lb, confidence}
			}
		}
		out[provider] = best
	}
	return out
}
