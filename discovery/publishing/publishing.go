// Copyright The Prometheus Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package publishing

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/cespare/xxhash/v2"
	"github.com/prometheus/common/model"

	"github.com/prometheus/prometheus/discovery/targetgroup"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/scrape"
)

func NewPublishingHandler(tr func(context.Context) map[string][]*scrape.Target) http.HandlerFunc {
	working := sync.Map{}
	activeLock := sync.RWMutex{}
	active := map[string]int{}
	lastPurge := time.Now()
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		query := r.URL.Query()

		promId := query.Get("prom_id")
		if promId != "" {
			working.Store(promId, true)
		}

		activeLock.RLock()
		selector := selectorFor(active, promId)
		activeLock.RUnlock()

		targets := tr(ctx)
		w.Header().Add("content-type", "application/json")
		out, err := filterTargets(targets, selector)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		sorted := slices.SortedFunc(slices.Values(out), func(a, b *targetgroup.Group) int {
			return strings.Compare(a.Source, b.Source)
		})

		_ = json.NewEncoder(w).Encode(sorted)

		if time.Now().Sub(lastPurge) > time.Minute {
			activeLock.Lock()
			active = make(map[string]int)
			known := []string{}
			working.Range(func(k, v any) bool {
				known = append(known, k.(string))
				return true
			})
			slices.Sort(known)
			for idx, id := range known {
				active[id] = idx
			}
			working.Clear()
			lastPurge = time.Now()
			activeLock.Unlock()
		}
	}
}

type instanceSelector func(hash uint64) bool

func selectorFor(active map[string]int, promId string) instanceSelector {
	if promId == "" {
		// if no prom id is sent, accept all targets
		return func(_ uint64) bool { return true }
	}
	n := len(active)
	instanceIdx, ok := active[promId]
	if !ok || n == 0 {
		// instance does not exist in target set yet, waiting for next purge
		return func(_ uint64) bool { return false }
	}
	return func(hash uint64) bool { return hash%uint64(n) == uint64(instanceIdx) }
}

func filterTargets(targets map[string][]*scrape.Target, include instanceSelector) ([]*targetgroup.Group, error) {
	out := []*targetgroup.Group{}
	for _, ts := range targets {
		for _, t := range ts {
			converted := convert(t)

			hash := xxhash.New()
			// hash json representation to ensure consistent ordering
			if err := json.NewEncoder(hash).Encode(converted); err != nil {
				return nil, fmt.Errorf("encoding target as json: %w", err)
			}

			converted.Source = hex.EncodeToString(hash.Sum(nil))
			pos := hash.Sum64()
			if include(pos) {
				out = append(out, converted)
			}
		}
	}
	return out, nil
}

func convert(t *scrape.Target) *targetgroup.Group {
	b := labels.NewBuilder(labels.EmptyLabels())
	lbls := t.AllLabels(b)
	lblset := model.LabelSet{}
	for k, v := range lbls.Map() {
		if k == model.AddressLabel {
			continue
		}
		lblset[model.LabelName(k)] = model.LabelValue(v)
	}
	return &targetgroup.Group{
		Targets: []model.LabelSet{
			{
				model.AddressLabel: model.LabelValue(lbls.Get(model.AddressLabel)),
			},
		},
		Labels: lblset,
	}
}
