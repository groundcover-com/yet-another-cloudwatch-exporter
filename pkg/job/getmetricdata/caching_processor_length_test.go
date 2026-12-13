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
	"fmt"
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

var lengthTestDims = []model.Dimension{{Name: "LoadBalancer", Value: "app/example/1"}}

// windowClient is a CloudWatch that remembers the window it was asked for and
// answers with one point per period in it, or with nothing when empty is set.
type windowClient struct {
	empty         bool
	start         time.Time
	length, delay int64
}

func (c *windowClient) GetMetricData(_ context.Context, data []*model.CloudwatchData, _ string, start, end time.Time) []cloudwatch.MetricDataResult {
	params := data[0].GetMetricDataProcessingParams
	c.start, c.length, c.delay = start, params.Length, params.Delay
	result := cloudwatch.MetricDataResult{ID: params.QueryID}
	period := time.Duration(params.Period) * time.Second
	bucket := start.Truncate(period)
	if bucket.Before(start) {
		bucket = bucket.Add(period)
	}
	for ; bucket.Before(end) && !c.empty; bucket = bucket.Add(period) {
		result.DataPoints = append(result.DataPoints, cloudwatch.DataPoint{Value: aws.Float64(1), Timestamp: bucket})
	}
	return []cloudwatch.MetricDataResult{result}
}

// scrapeWindow is what one scrape of one series asked CloudWatch for.
type scrapeWindow struct {
	mode          string
	length, delay int64
	// refetched and lost count buckets relative to the first bucket after the
	// cached one: refetched were asked for again, lost were never asked for.
	refetched, lost int64
}

// scrapeResult is what one scrape of one series did.
type scrapeResult struct {
	scrapeWindow
	// delivered is every point left after deduplication, oldest first, as
	// seconds before the current period boundary.
	delivered []int64
	// ttl is the TTL of the series' cache entry after the scrape.
	ttl time.Duration
}

// scrapeOnce seeds the cache as if the newest point of a series is sinceLast
// seconds before the current period boundary, then runs one scrape of a metric
// configured with the given length.
func scrapeOnce(t *testing.T, length, period, sinceLast int64, empty bool) scrapeResult {
	t.Helper()
	periodDuration := time.Duration(period) * time.Second
	for {
		boundary := time.Now().Truncate(periodDuration)
		result := scrapeFrom(t, boundary, length, period, sinceLast, empty)
		// The processor reads the clock itself. If a period boundary passed
		// meanwhile, the seed was one period off, so go again.
		if time.Now().Truncate(periodDuration).Equal(boundary) {
			return result
		}
	}
}

func scrapeFrom(t *testing.T, boundary time.Time, length, period, sinceLast int64, empty bool) scrapeResult {
	t.Helper()
	cache := NewTimeseriesCache()
	defer cache.Stop()

	periodDuration := time.Duration(period) * time.Second
	key := BuildCacheKey("AWS/ApplicationELB", "RequestCount", lengthTestDims, "Sum")
	last := boundary.Add(-time.Duration(sinceLast) * time.Second)
	if sinceLast != noEntry {
		cache.Set(key, TimeseriesCacheEntry{LastTimestamp: last, Interval: period}, time.Hour)
	}

	client := &windowClient{empty: empty}
	cp := NewCachingProcessor(promslog.NewNopLogger(), NewDefaultProcessor(promslog.NewNopLogger(), client, 500, 1), cache,
		CachingProcessorConfig{MinPeriods: 1, MaxPeriods: 5})

	misses := testutil.ToFloat64(promutil.TimeseriesCacheMissCounter)
	gaps := testutil.ToFloat64(promutil.TimeseriesCacheGapDetectedCounter)
	results, err := cp.Run(context.Background(), "AWS/ApplicationELB", []*model.CloudwatchData{{
		MetricName:                    "RequestCount",
		Namespace:                     "AWS/ApplicationELB",
		Dimensions:                    lengthTestDims,
		GetMetricDataProcessingParams: &model.GetMetricDataProcessingParams{Period: period, Length: length, Statistic: "Sum"},
	}})
	require.NoError(t, err)
	require.Len(t, results, 1)

	result := scrapeResult{scrapeWindow: scrapeWindow{mode: modeNormal, length: client.length, delay: client.delay}}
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
	for _, point := range results[0].GetMetricDataResult.DataPoints {
		result.delivered = append(result.delivered, int64(boundary.Sub(point.Timestamp)/time.Second))
	}
	item := cache.cache.Get(key)
	require.NotNil(t, item)
	result.ttl = item.TTL()
	return result
}

// scrapeEvery runs scrapes interval seconds apart on its own clock, which starts
// at 0, and returns the timestamp of every point delivered. The processor reads
// the wall clock, so each scrape starts from the cache entry the one before it
// left, as old as it would be by then. Every scrape after the first has to be a
// normal one.
func scrapeEvery(t *testing.T, interval, length, period, scrapes int64) []int64 {
	t.Helper()
	var delivered []int64
	var last, expires int64
	for scrape := range scrapes {
		now := scrape * interval
		boundary := now - now%period
		sinceLast := int64(noEntry)
		if now < expires {
			sinceLast = boundary - last
		}

		got := scrapeOnce(t, length, period, sinceLast, false)
		if scrape > 0 {
			require.Equal(t, modeNormal, got.mode, "scrape %d", scrape)
		}
		require.Equal(t, effectiveDelay(period), got.delay, "scrape %d", scrape)

		for _, age := range got.delivered {
			last = boundary - age
			delivered = append(delivered, last)
		}
		if len(got.delivered) > 0 {
			expires = now + int64(got.ttl/time.Second)
		}
	}
	return delivered
}

// With a length that covers the scrape interval, scrapes one interval apart
// deliver every period exactly once, up to the newest published one, without
// ever going through catch-up.
func TestCachingProcessor_LengthCoveringScrapeIntervalDeliversEveryPeriodOnce(t *testing.T) {
	const scrapes = 36
	testCases := []struct {
		name                     string
		interval, length, period int64
	}{
		{"5m interval at 300s", 300, 300, 300},
		{"10m interval at 300s", 600, 600, 300},
		{"15m interval at 300s", 900, 900, 300},
		{"20m interval at 300s", 1200, 1200, 300},
		{"30m interval at 300s", 1800, 1800, 300},
		{"60m interval at 300s", 3600, 3600, 300},
		{"10m interval at 60s", 600, 600, 60},
		// An interval that is not a whole number of periods: the length is rounded
		// up, so scrapes overlap and the points already delivered are dropped.
		{"7m interval at 300s", 420, 600, 300},
		// A length of two periods on a metric scraped many times per period.
		{"5m interval at 3600s with length 7200", 300, 7200, 3600},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			delivered := scrapeEvery(t, tc.interval, tc.length, tc.period, scrapes)

			require.NotEmpty(t, delivered)
			for i := 1; i < len(delivered); i++ {
				require.Equal(t, delivered[i-1]+tc.period, delivered[i], "point %d", i)
			}
			lastScrape := (scrapes - 1) * tc.interval
			published := lastScrape - lastScrape%tc.period - effectiveDelay(tc.period) - 1
			assert.Equal(t, published-published%tc.period, delivered[len(delivered)-1], "newest published period")
		})
	}
}

// A scrape must ask for exactly the buckets since the last one: nothing twice,
// nothing skipped, as long as it is on time for the configured length.
func TestCachingProcessor_LengthLongerThanPeriodWindows(t *testing.T) {
	testCases := []struct {
		name      string
		length    int64
		period    int64
		sinceLast int64 // current period boundary minus newest cached point, seconds
		expected  scrapeWindow
	}{
		// 600 at 300s: extra 300, gap check 1200, catch-up cap 2100.
		{"600 at 300s: cold start", 600, 300, noEntry, scrapeWindow{mode: modeCold, length: 600, delay: 300}},
		{"600 at 300s: on time", 600, 300, 1200, scrapeWindow{mode: modeNormal, length: 600, delay: 300}},
		{"600 at 300s: one period early", 600, 300, 900, scrapeWindow{mode: modeNormal, length: 600, delay: 300, refetched: 1}},
		{"600 at 300s: one period late", 600, 300, 1500, scrapeWindow{mode: modeCatchUp, length: 1800, delay: 0, refetched: 2}},
		{"600 at 300s: one missed run", 600, 300, 1800, scrapeWindow{mode: modeCatchUp, length: 2100, delay: 0, refetched: 2}},
		{"600 at 300s: two missed runs", 600, 300, 2400, scrapeWindow{mode: modeCatchUp, length: 2100, delay: 0}},
		{"600 at 300s: three missed runs hit the cap", 600, 300, 3000, scrapeWindow{mode: modeCatchUp, length: 2100, delay: 0, lost: 2}},

		// 420 rounds up to 600.
		{"420 at 300s: on time", 420, 300, 1200, scrapeWindow{mode: modeNormal, length: 600, delay: 300}},

		// 900 at 300s: extra 600, gap check 1500, catch-up cap 2700.
		{"900 at 300s: cold start", 900, 300, noEntry, scrapeWindow{mode: modeCold, length: 900, delay: 300}},
		{"900 at 300s: on time", 900, 300, 1500, scrapeWindow{mode: modeNormal, length: 900, delay: 300}},
		{"900 at 300s: one missed run", 900, 300, 2400, scrapeWindow{mode: modeCatchUp, length: 2700, delay: 0, refetched: 2}},
		{"900 at 300s: two missed runs hit the cap", 900, 300, 3300, scrapeWindow{mode: modeCatchUp, length: 2700, delay: 0, lost: 1}},

		// 1200 at 300s: extra 900, gap check 1800, catch-up cap 3300.
		{"1200 at 300s: cold start", 1200, 300, noEntry, scrapeWindow{mode: modeCold, length: 1200, delay: 300}},
		{"1200 at 300s: on time", 1200, 300, 1800, scrapeWindow{mode: modeNormal, length: 1200, delay: 300}},
		{"1200 at 300s: one missed run", 1200, 300, 3000, scrapeWindow{mode: modeCatchUp, length: 3300, delay: 0, refetched: 2}},

		// 3600 at 300s: extra 3300, gap check 4200, catch-up cap 8100.
		{"3600 at 300s: cold start", 3600, 300, noEntry, scrapeWindow{mode: modeCold, length: 3600, delay: 300}},
		{"3600 at 300s: on time", 3600, 300, 4200, scrapeWindow{mode: modeNormal, length: 3600, delay: 300}},
		{"3600 at 300s: one missed run", 3600, 300, 7800, scrapeWindow{mode: modeCatchUp, length: 8100, delay: 0, refetched: 2}},

		// 600 at 60s: extra 540, gap check 780, catch-up cap 1680.
		{"600 at 60s: cold start", 600, 60, noEntry, scrapeWindow{mode: modeCold, length: 600, delay: 120}},
		{"600 at 60s: on time", 600, 60, 780, scrapeWindow{mode: modeNormal, length: 600, delay: 120}},
		{"600 at 60s: one period late", 600, 60, 840, scrapeWindow{mode: modeCatchUp, length: 900, delay: 0, refetched: 2}},
		{"600 at 60s: one missed run", 600, 60, 1380, scrapeWindow{mode: modeCatchUp, length: 1440, delay: 0, refetched: 2}},
		{"600 at 60s: two missed runs hit the cap", 600, 60, 1980, scrapeWindow{mode: modeCatchUp, length: 1680, delay: 0, lost: 4}},

		// 7200 at 3600s: extra 3600, gap check 11100, catch-up cap 14400.
		{"7200 at 3600s: cold start", 7200, 3600, noEntry, scrapeWindow{mode: modeCold, length: 7200, delay: 300}},
		{"7200 at 3600s: same hour as the last scrape", 7200, 3600, 3600, scrapeWindow{mode: modeNormal, length: 7200, delay: 300, refetched: 2}},
		{"7200 at 3600s: next hour", 7200, 3600, 7200, scrapeWindow{mode: modeNormal, length: 7200, delay: 300, refetched: 1}},
		{"7200 at 3600s: one hour missed", 7200, 3600, 10800, scrapeWindow{mode: modeNormal, length: 7200, delay: 300}},
		{"7200 at 3600s: two hours missed", 7200, 3600, 14400, scrapeWindow{mode: modeCatchUp, length: 14400, delay: 0, refetched: 1}},
		{"7200 at 3600s: four hours missed hit the cap", 7200, 3600, 21600, scrapeWindow{mode: modeCatchUp, length: 14400, delay: 0, lost: 1}},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got := scrapeOnce(t, tc.length, tc.period, tc.sinceLast, false)
			assert.Equal(t, tc.expected, got.scrapeWindow)
		})
	}
}

// A length of at most one period must leave every window as it was before the
// length was read.
func TestCachingProcessor_LengthWithinPeriodChangesNothing(t *testing.T) {
	testCases := []struct {
		name      string
		period    int64
		sinceLast int64
		expected  scrapeWindow
	}{
		{"300s: cold start", 300, noEntry, scrapeWindow{mode: modeCold, length: 300, delay: 300}},
		{"300s: on time", 300, 900, scrapeWindow{mode: modeNormal, length: 300, delay: 300}},
		{"300s: one missed run", 300, 1200, scrapeWindow{mode: modeCatchUp, length: 1500, delay: 0, refetched: 2}},
		{"300s: capped", 300, 2100, scrapeWindow{mode: modeCatchUp, length: 1500, delay: 0, lost: 1}},
		{"60s: cold start", 60, noEntry, scrapeWindow{mode: modeCold, length: 60, delay: 120}},
		{"60s: on time", 60, 240, scrapeWindow{mode: modeNormal, length: 60, delay: 120}},
		{"60s: one missed run", 60, 300, scrapeWindow{mode: modeCatchUp, length: 360, delay: 0, refetched: 2}},
		{"60s: capped", 60, 900, scrapeWindow{mode: modeCatchUp, length: 600, delay: 0, lost: 4}},
		{"4h: cold start", 4 * 3600, noEntry, scrapeWindow{mode: modeCold, length: 4 * 3600, delay: 300}},
	}

	for _, tc := range testCases {
		for _, length := range []int64{0, tc.period / 2, tc.period} {
			t.Run(fmt.Sprintf("%s length %d", tc.name, length), func(t *testing.T) {
				got := scrapeOnce(t, length, tc.period, tc.sinceLast, false)
				assert.Equal(t, tc.expected, got.scrapeWindow)
			})
		}
	}
}

// A cache entry has to outlive the longest catch-up window, on both write paths:
// a real point, and the marker left by an empty cold start.
func TestCachingProcessor_LengthCacheExpiry(t *testing.T) {
	testCases := []struct {
		name     string
		length   int64
		period   int64
		expected time.Duration
	}{
		{"no length at 300s", 0, 300, 30 * time.Minute},
		{"300 at 300s", 300, 300, 30 * time.Minute},
		{"60 at 60s", 60, 60, 11 * time.Minute},
		{"420 at 300s", 420, 300, 40 * time.Minute},
		{"600 at 300s", 600, 300, 40 * time.Minute},
		{"900 at 300s", 900, 300, 50 * time.Minute},
		{"1200 at 300s", 1200, 300, 60 * time.Minute},
		{"3600 at 300s", 3600, 300, 140 * time.Minute},
		{"600 at 60s", 600, 60, 29 * time.Minute},
		{"7200 at 3600s", 7200, 3600, 5 * time.Hour},
		{"600 at 4h", 600, 4 * 3600, 12 * time.Hour},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			fromPoint := scrapeOnce(t, tc.length, tc.period, noEntry, false)
			assert.Equal(t, tc.expected, fromPoint.ttl, "entry written from a real point")
			fromEmptyColdStart := scrapeOnce(t, tc.length, tc.period, noEntry, true)
			assert.Equal(t, tc.expected, fromEmptyColdStart.ttl, "entry written by an empty cold start")
		})
	}
}
