// Copyright 2024 The Prometheus Authors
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
package getmetricdata

import (
	"context"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/common/promslog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/prometheus-community/yet-another-cloudwatch-exporter/pkg/clients/cloudwatch"
	"github.com/prometheus-community/yet-another-cloudwatch-exporter/pkg/model"
	"github.com/prometheus-community/yet-another-cloudwatch-exporter/pkg/promutil"
)

const (
	modeCold    = "cold"
	modeNormal  = "normal"
	modeCatchUp = "catch-up"

	// noEntry as sinceLast means the series has no cache entry.
	noEntry = -1
)

var scrapeIntervalDims = []model.Dimension{{Name: "LoadBalancer", Value: "app/example/1"}}

// windowClient is a CloudWatch that remembers the window it was asked for and
// answers with the first bucket of it, or with nothing when empty is set.
type windowClient struct {
	empty         bool
	start         time.Time
	length, delay int64
}

func (c *windowClient) GetMetricData(_ context.Context, data []*model.CloudwatchData, _ string, start, _ time.Time) []cloudwatch.MetricDataResult {
	params := data[0].GetMetricDataProcessingParams
	c.start, c.length, c.delay = start, params.Length, params.Delay
	result := cloudwatch.MetricDataResult{ID: params.QueryID}
	if !c.empty {
		result.DataPoints = []cloudwatch.DataPoint{{Value: aws.Float64(1), Timestamp: start}}
	}
	return []cloudwatch.MetricDataResult{result}
}

// scrapeResult is what one scrape of one series did.
type scrapeResult struct {
	mode          string
	length, delay int64
	// refetched and lost count buckets relative to the first bucket after the
	// cached one: refetched were asked for again, lost were never asked for.
	refetched, lost int64
}

// scrapeOnce seeds the cache as if the newest point of a series is sinceLast
// seconds before the current period boundary, then runs one scrape. It also
// returns the TTL of the series' cache entry after the scrape.
func scrapeOnce(t *testing.T, interval time.Duration, period, sinceLast int64, empty bool) (scrapeResult, time.Duration) {
	t.Helper()
	periodDuration := time.Duration(period) * time.Second
	for {
		boundary := time.Now().Truncate(periodDuration)
		result, ttl := scrapeFrom(t, boundary, interval, period, sinceLast, empty)
		// The processor reads the clock itself. If a period boundary passed
		// meanwhile, the seed was one period off, so go again.
		if time.Now().Truncate(periodDuration).Equal(boundary) {
			return result, ttl
		}
	}
}

func scrapeFrom(t *testing.T, boundary time.Time, interval time.Duration, period, sinceLast int64, empty bool) (scrapeResult, time.Duration) {
	t.Helper()
	cache := NewTimeseriesCache()
	defer cache.Stop()

	periodDuration := time.Duration(period) * time.Second
	key := BuildCacheKey("AWS/ApplicationELB", "RequestCount", scrapeIntervalDims, "Sum")
	last := boundary.Add(-time.Duration(sinceLast) * time.Second)
	if sinceLast != noEntry {
		cache.Set(key, TimeseriesCacheEntry{LastTimestamp: last, Interval: period}, time.Hour)
	}

	client := &windowClient{empty: empty}
	cp := NewCachingProcessor(promslog.NewNopLogger(), NewDefaultProcessor(promslog.NewNopLogger(), client, 500, 1), cache,
		CachingProcessorConfig{MinPeriods: 1, MaxPeriods: 5, ScrapeInterval: interval})

	misses := testutil.ToFloat64(promutil.TimeseriesCacheMissCounter)
	gaps := testutil.ToFloat64(promutil.TimeseriesCacheGapDetectedCounter)
	_, err := cp.Run(context.Background(), "AWS/ApplicationELB", []*model.CloudwatchData{{
		MetricName: "RequestCount",
		Namespace:  "AWS/ApplicationELB",
		Dimensions: scrapeIntervalDims,
		// Length is deliberately one period: the interval must not come from here.
		GetMetricDataProcessingParams: &model.GetMetricDataProcessingParams{Period: period, Length: period, Statistic: "Sum"},
	}})
	require.NoError(t, err)

	result := scrapeResult{mode: modeNormal, length: client.length, delay: client.delay}
	switch {
	case testutil.ToFloat64(promutil.TimeseriesCacheMissCounter) > misses:
		result.mode = modeCold
	case testutil.ToFloat64(promutil.TimeseriesCacheGapDetectedCounter) > gaps:
		result.mode = modeCatchUp
	}
	if sinceLast != noEntry {
		overlap := int64(last.Add(periodDuration).Sub(client.start) / periodDuration)
		result.refetched, result.lost = max(overlap, 0), max(-overlap, 0)
	}
	item := cache.cache.Get(key)
	require.NotNil(t, item)
	return result, item.TTL()
}

// With a scrape interval longer than the period, an on-time scrape must ask for
// exactly the buckets since the last one: nothing twice, nothing skipped.
func TestCachingProcessor_ScrapeIntervalWindows(t *testing.T) {
	testCases := []struct {
		name      string
		interval  time.Duration
		period    int64
		sinceLast int64 // current period boundary minus newest cached point, seconds
		expected  scrapeResult
	}{
		// 10m at 300s: extra 300, gap check 1200, catch-up cap 2100.
		{"10m: cold start", 10 * time.Minute, 300, noEntry, scrapeResult{mode: modeCold, length: 600, delay: 300}},
		{"10m: on time", 10 * time.Minute, 300, 1200, scrapeResult{mode: modeNormal, length: 600, delay: 300}},
		{"10m: one period early", 10 * time.Minute, 300, 900, scrapeResult{mode: modeNormal, length: 600, delay: 300, refetched: 1}},
		{"10m: one period late", 10 * time.Minute, 300, 1500, scrapeResult{mode: modeCatchUp, length: 1800, delay: 0, refetched: 2}},
		{"10m: one missed run", 10 * time.Minute, 300, 1800, scrapeResult{mode: modeCatchUp, length: 2100, delay: 0, refetched: 2}},
		{"10m: two missed runs", 10 * time.Minute, 300, 2400, scrapeResult{mode: modeCatchUp, length: 2100, delay: 0}},
		{"10m: three missed runs hit the cap", 10 * time.Minute, 300, 3000, scrapeResult{mode: modeCatchUp, length: 2100, delay: 0, lost: 2}},

		// 7m rounds up to 10m: the period boundary moves by one or two periods between runs.
		{"7m: cold start", 7 * time.Minute, 300, noEntry, scrapeResult{mode: modeCold, length: 600, delay: 300}},
		{"7m: boundary moved one period", 7 * time.Minute, 300, 900, scrapeResult{mode: modeNormal, length: 600, delay: 300, refetched: 1}},
		{"7m: boundary moved two periods", 7 * time.Minute, 300, 1200, scrapeResult{mode: modeNormal, length: 600, delay: 300}},

		// 15m at 300s: extra 600, gap check 1500, catch-up cap 2700.
		{"15m: cold start", 15 * time.Minute, 300, noEntry, scrapeResult{mode: modeCold, length: 900, delay: 300}},
		{"15m: on time", 15 * time.Minute, 300, 1500, scrapeResult{mode: modeNormal, length: 900, delay: 300}},
		{"15m: one missed run", 15 * time.Minute, 300, 2400, scrapeResult{mode: modeCatchUp, length: 2700, delay: 0, refetched: 2}},
		{"15m: two missed runs hit the cap", 15 * time.Minute, 300, 3300, scrapeResult{mode: modeCatchUp, length: 2700, delay: 0, lost: 1}},

		// 20m at 300s: extra 900, gap check 1800, catch-up cap 3300.
		{"20m: cold start", 20 * time.Minute, 300, noEntry, scrapeResult{mode: modeCold, length: 1200, delay: 300}},
		{"20m: on time", 20 * time.Minute, 300, 1800, scrapeResult{mode: modeNormal, length: 1200, delay: 300}},
		{"20m: one missed run", 20 * time.Minute, 300, 3000, scrapeResult{mode: modeCatchUp, length: 3300, delay: 0, refetched: 2}},

		// 30m at 300s: extra 1500, gap check 2400, catch-up cap 4500.
		{"30m: cold start", 30 * time.Minute, 300, noEntry, scrapeResult{mode: modeCold, length: 1800, delay: 300}},
		{"30m: on time", 30 * time.Minute, 300, 2400, scrapeResult{mode: modeNormal, length: 1800, delay: 300}},
		{"30m: one period late", 30 * time.Minute, 300, 2700, scrapeResult{mode: modeCatchUp, length: 3000, delay: 0, refetched: 2}},
		{"30m: one missed run", 30 * time.Minute, 300, 4200, scrapeResult{mode: modeCatchUp, length: 4500, delay: 0, refetched: 2}},

		// 60m at 300s: extra 3300, gap check 4200, catch-up cap 8100.
		{"60m: cold start", 60 * time.Minute, 300, noEntry, scrapeResult{mode: modeCold, length: 3600, delay: 300}},
		{"60m: on time", 60 * time.Minute, 300, 4200, scrapeResult{mode: modeNormal, length: 3600, delay: 300}},
		{"60m: one missed run", 60 * time.Minute, 300, 7800, scrapeResult{mode: modeCatchUp, length: 8100, delay: 0, refetched: 2}},

		// 60s period under 10m: extra 540, gap check 780, catch-up cap 1680.
		{"60s under 10m: cold start", 10 * time.Minute, 60, noEntry, scrapeResult{mode: modeCold, length: 600, delay: 120}},
		{"60s under 10m: on time", 10 * time.Minute, 60, 780, scrapeResult{mode: modeNormal, length: 600, delay: 120}},
		{"60s under 10m: one period late", 10 * time.Minute, 60, 840, scrapeResult{mode: modeCatchUp, length: 900, delay: 0, refetched: 2}},
		{"60s under 10m: one missed run", 10 * time.Minute, 60, 1380, scrapeResult{mode: modeCatchUp, length: 1440, delay: 0, refetched: 2}},
		{"60s under 10m: two missed runs hit the cap", 10 * time.Minute, 60, 1980, scrapeResult{mode: modeCatchUp, length: 1680, delay: 0, lost: 4}},

		// A period longer than the interval gets no extra.
		{"4h under 10m: cold start", 10 * time.Minute, 4 * 3600, noEntry, scrapeResult{mode: modeCold, length: 4 * 3600, delay: 300}},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got, _ := scrapeOnce(t, tc.interval, tc.period, tc.sinceLast, false)
			assert.Equal(t, tc.expected, got)
		})
	}
}

// An interval of at most one period must leave every window as it is without one.
func TestCachingProcessor_ScrapeIntervalWithinPeriodChangesNothing(t *testing.T) {
	testCases := []struct {
		name      string
		period    int64
		sinceLast int64
		expected  scrapeResult
	}{
		{"300s: cold start", 300, noEntry, scrapeResult{mode: modeCold, length: 300, delay: 300}},
		{"300s: on time", 300, 900, scrapeResult{mode: modeNormal, length: 300, delay: 300}},
		{"300s: one missed run", 300, 1200, scrapeResult{mode: modeCatchUp, length: 1500, delay: 0, refetched: 2}},
		{"300s: capped", 300, 2100, scrapeResult{mode: modeCatchUp, length: 1500, delay: 0, lost: 1}},
		{"60s: cold start", 60, noEntry, scrapeResult{mode: modeCold, length: 60, delay: 120}},
		{"60s: on time", 60, 240, scrapeResult{mode: modeNormal, length: 60, delay: 120}},
		{"60s: one missed run", 60, 300, scrapeResult{mode: modeCatchUp, length: 360, delay: 0, refetched: 2}},
		{"60s: capped", 60, 900, scrapeResult{mode: modeCatchUp, length: 600, delay: 0, lost: 4}},
	}

	for _, tc := range testCases {
		period := time.Duration(tc.period) * time.Second
		for _, interval := range []time.Duration{0, period / 2, period} {
			t.Run(tc.name+" interval "+interval.String(), func(t *testing.T) {
				got, _ := scrapeOnce(t, interval, tc.period, tc.sinceLast, false)
				assert.Equal(t, tc.expected, got)
			})
		}
	}
}

// A cache entry has to outlive the longest catch-up window, on both write paths:
// a real point, and the marker left by an empty cold start.
func TestCachingProcessor_ScrapeIntervalCacheExpiry(t *testing.T) {
	testCases := []struct {
		name     string
		interval time.Duration
		period   int64
		expected time.Duration
	}{
		{"no interval at 300s", 0, 300, 30 * time.Minute},
		{"5m at 300s", 5 * time.Minute, 300, 30 * time.Minute},
		{"60s at 60s", time.Minute, 60, 11 * time.Minute},
		{"7m at 300s", 7 * time.Minute, 300, 40 * time.Minute},
		{"10m at 300s", 10 * time.Minute, 300, 40 * time.Minute},
		{"15m at 300s", 15 * time.Minute, 300, 50 * time.Minute},
		{"20m at 300s", 20 * time.Minute, 300, 60 * time.Minute},
		{"30m at 300s", 30 * time.Minute, 300, 80 * time.Minute},
		{"60m at 300s", 60 * time.Minute, 300, 140 * time.Minute},
		{"10m at 60s", 10 * time.Minute, 60, 29 * time.Minute},
		{"10m at 4h", 10 * time.Minute, 4 * 3600, 12 * time.Hour},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			_, fromPoint := scrapeOnce(t, tc.interval, tc.period, noEntry, false)
			assert.Equal(t, tc.expected, fromPoint, "entry written from a real point")
			_, fromEmptyColdStart := scrapeOnce(t, tc.interval, tc.period, noEntry, true)
			assert.Equal(t, tc.expected, fromEmptyColdStart, "entry written by an empty cold start")
		})
	}
}
