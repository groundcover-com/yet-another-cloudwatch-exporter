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
	"math"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/prometheus/common/promslog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/prometheus-community/yet-another-cloudwatch-exporter/pkg/clients/cloudwatch"
	"github.com/prometheus-community/yet-another-cloudwatch-exporter/pkg/model"
)

const testLookback = 5 * time.Minute

// lookbackCall is one GetMetricData call: the window asked for and how many series shared it.
type lookbackCall struct {
	start, end time.Time
	delay      int64
	series     int
}

// lookbackClient is a CloudWatch that remembers what it was asked for and answers every
// series with one point per period in the window.
type lookbackClient struct {
	// empty makes it answer with no points.
	empty bool
	// until, when set, is where the series stopped reporting: no point at or after it.
	until time.Time
	calls []lookbackCall
}

func (c *lookbackClient) GetMetricData(_ context.Context, data []*model.CloudwatchData, _ string, start, end time.Time) []cloudwatch.MetricDataResult {
	c.calls = append(c.calls, lookbackCall{start: start, end: end, delay: data[0].GetMetricDataProcessingParams.Delay, series: len(data)})
	results := make([]cloudwatch.MetricDataResult, 0, len(data))
	for _, series := range data {
		result := cloudwatch.MetricDataResult{ID: series.GetMetricDataProcessingParams.QueryID}
		period := time.Duration(series.GetMetricDataProcessingParams.Period) * time.Second
		at := start.Truncate(period)
		if at.Before(start) {
			at = at.Add(period)
		}
		for ; at.Before(end) && !c.empty && (c.until.IsZero() || at.Before(c.until)); at = at.Add(period) {
			result.DataPoints = append(result.DataPoints, cloudwatch.DataPoint{Value: aws.Float64(1), Timestamp: at})
		}
		results = append(results, result)
	}
	return results
}

func newLookbackProcessor(client *lookbackClient, cache *TimeseriesCache, config CachingProcessorConfig) *CachingProcessor {
	return NewCachingProcessor(promslog.NewNopLogger(), NewDefaultProcessor(promslog.NewNopLogger(), client, 500, 1), cache, config)
}

func queueRequest(queue string, period int64) *model.CloudwatchData {
	return &model.CloudwatchData{
		MetricName: "ApproximateNumberOfMessagesVisible",
		Namespace:  "AWS/SQS",
		Dimensions: []model.Dimension{{Name: "QueueName", Value: queue}},
		GetMetricDataProcessingParams: &model.GetMetricDataProcessingParams{
			Period: period, Length: period, Statistic: "Sum",
		},
	}
}

func timestamps(result *model.CloudwatchData) []time.Time {
	var at []time.Time
	for _, point := range result.GetMetricDataResult.DataPoints {
		at = append(at, point.Timestamp)
	}
	return at
}

// The lookback is a length of time, so it adds a different number of periods to
// each metric: as many as it takes to cover it.
func TestCachingProcessor_ColdStartLookbackAddsWholePeriods(t *testing.T) {
	testCases := []struct {
		name        string
		period      int64
		minPeriods  int64
		lookback    time.Duration
		wantPeriods int64
	}{
		{"60s period, 5m lookback: 1 + 5", 60, 1, testLookback, 6},
		{"300s period, 5m lookback: 1 + 1", 300, 1, testLookback, 2},
		{"3600s period, 5m lookback: 1 + 1, rounded up", 3600, 1, testLookback, 2},
		{"120s period, 5m lookback: 1 + 3, rounded up", 120, 1, testLookback, 4},
		{"60s period, 3 minPeriods, 5m lookback: 3 + 5", 60, 3, testLookback, 8},
		{"60s period, no lookback", 60, 1, 0, 1},
		{"300s period, 3 minPeriods, no lookback", 300, 3, 0, 3},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cache := NewTimeseriesCache()
			defer cache.Stop()
			client := &lookbackClient{}
			cp := newLookbackProcessor(client, cache, CachingProcessorConfig{MinPeriods: tc.minPeriods, MaxPeriods: 5, ColdStartLookback: tc.lookback})

			results, err := cp.Run(context.Background(), "AWS/SQS", []*model.CloudwatchData{queueRequest("orders", tc.period)})
			require.NoError(t, err)
			require.Len(t, results, 1)
			require.Len(t, client.calls, 1)

			assert.Equal(t, time.Duration(tc.wantPeriods*tc.period)*time.Second, client.calls[0].end.Sub(client.calls[0].start))
			assert.Equal(t, effectiveDelay(tc.period), client.calls[0].delay, "the lookback must not move the end of the window")
			assert.Len(t, results[0].GetMetricDataResult.DataPoints, int(tc.wantPeriods))
		})
	}
}

// A length longer than the period and the lookback add up: the cold start asks for
// the whole length, then the lookback on top of it.
func TestCachingProcessor_ColdStartLookbackAddsToALengthLongerThanThePeriod(t *testing.T) {
	cache := NewTimeseriesCache()
	defer cache.Stop()
	client := &lookbackClient{}
	cp := newLookbackProcessor(client, cache, CachingProcessorConfig{MinPeriods: 1, MaxPeriods: 5, ColdStartLookback: testLookback})

	request := queueRequest("orders", 300)
	request.GetMetricDataProcessingParams.Length = 1800

	_, err := cp.Run(context.Background(), "AWS/SQS", []*model.CloudwatchData{request})
	require.NoError(t, err)
	require.Len(t, client.calls, 1)

	assert.Equal(t, 35*time.Minute, client.calls[0].end.Sub(client.calls[0].start))
}

// Once a series has a cache entry the lookback is over: the next scrape asks for one period.
func TestCachingProcessor_ColdStartLookbackEndsAfterTheColdStart(t *testing.T) {
	cache := NewTimeseriesCache()
	defer cache.Stop()
	client := &lookbackClient{}
	cp := newLookbackProcessor(client, cache, CachingProcessorConfig{MinPeriods: 1, MaxPeriods: 5, ColdStartLookback: testLookback})

	for range 2 {
		_, err := cp.Run(context.Background(), "AWS/SQS", []*model.CloudwatchData{queueRequest("orders", 60)})
		require.NoError(t, err)
	}
	require.Len(t, client.calls, 2)

	assert.Equal(t, 6*time.Minute, client.calls[0].end.Sub(client.calls[0].start))
	assert.Equal(t, time.Minute, client.calls[1].end.Sub(client.calls[1].start))
}

// A cold-start series shares its GetMetricData call with series of the same period
// that are already cached, and the call takes the longest window. The cached series
// is asked for the lookback too, and delivers none of it again.
func TestCachingProcessor_ColdStartLookbackWidensTheSharedCallButNotWhatCachedSeriesDeliver(t *testing.T) {
	cache := NewTimeseriesCache()
	defer cache.Stop()
	client := &lookbackClient{}
	cp := newLookbackProcessor(client, cache, CachingProcessorConfig{MinPeriods: 1, MaxPeriods: 5, ColdStartLookback: testLookback})

	results, err := cp.Run(context.Background(), "AWS/SQS", []*model.CloudwatchData{queueRequest("orders", 60)})
	require.NoError(t, err)
	alreadyDelivered := timestamps(results[0])
	require.Len(t, alreadyDelivered, 6)

	results, err = cp.Run(context.Background(), "AWS/SQS", []*model.CloudwatchData{queueRequest("orders", 60), queueRequest("returns", 60)})
	require.NoError(t, err)
	require.Len(t, results, 2)
	require.Len(t, client.calls, 2)

	assert.Equal(t, 2, client.calls[1].series)
	assert.Equal(t, 6*time.Minute, client.calls[1].end.Sub(client.calls[1].start))
	for _, at := range timestamps(results[0]) {
		assert.True(t, at.After(alreadyDelivered[len(alreadyDelivered)-1]), "%s was delivered twice", at)
	}
	assert.Len(t, results[1].GetMetricDataResult.DataPoints, 6)
}

// The catch-up after an empty cold start starts from the cold-start window, so with
// a lookback it reaches back for the whole wider window.
func TestCachingProcessor_EmptyColdStartWithLookbackCatchesUpNextScrape(t *testing.T) {
	// Periods in a cold start with the lookback: one, plus enough to cover it.
	for period, wantPeriods := range map[int64]int64{60: 6, 300: 2, 3600: 2} {
		t.Run(time.Duration(period*int64(time.Second)).String(), func(t *testing.T) {
			cache := NewTimeseriesCache()
			defer cache.Stop()
			gap := math.NaN()
			client := &lookbackClient{empty: true}
			cp := newLookbackProcessor(client, cache, CachingProcessorConfig{MinPeriods: 1, MaxPeriods: 5, ColdStartLookback: testLookback, GapValue: &gap})

			results, err := cp.Run(context.Background(), "AWS/SQS", []*model.CloudwatchData{queueRequest("orders", period)})
			require.NoError(t, err)
			require.Len(t, results, 1)
			assert.Empty(t, results[0].GetMetricDataResult.DataPoints)
			require.Len(t, client.calls, 1)
			assert.Equal(t, time.Duration(wantPeriods*period)*time.Second, client.calls[0].end.Sub(client.calls[0].start))

			// Every period the cold start asked for is published by the next scrape.
			client.empty = false
			results, err = cp.Run(context.Background(), "AWS/SQS", []*model.CloudwatchData{queueRequest("orders", period)})
			require.NoError(t, err)
			require.Len(t, results, 1)
			require.Len(t, client.calls, 2)
			// Another cold start would ask for the same periods; only the catch-up has no delay.
			assert.Zero(t, client.calls[1].delay)

			periodDuration := time.Duration(period) * time.Second
			delivered := timestamps(results[0])
			for at := client.calls[0].end.Add(-periodDuration).Truncate(periodDuration); !at.Before(client.calls[0].start); at = at.Add(-periodDuration) {
				assert.Contains(t, delivered, at, "a period the cold start asked for was not caught up")
			}
			for _, point := range results[0].GetMetricDataResult.DataPoints {
				assert.False(t, math.IsNaN(*point.Value), "a series with no data yet must not get a gap value")
			}
		})
	}
}

// Without a lookback, a series that stopped reporting a few minutes before a cold
// start comes back empty and is treated as never seen. With one, the cold start
// delivers its last points, so the next scrape ends it with the gap value like any
// cached series that went silent.
func TestCachingProcessor_ColdStartLookbackFindsASeriesThatStoppedAndEndsItWithTheGapValue(t *testing.T) {
	cache := NewTimeseriesCache()
	defer cache.Stop()
	gap := math.NaN()
	client := &lookbackClient{until: time.Now().Add(-testLookback)}
	cp := newLookbackProcessor(client, cache, CachingProcessorConfig{MinPeriods: 1, MaxPeriods: 5, ColdStartLookback: testLookback, GapValue: &gap})

	results, err := cp.Run(context.Background(), "AWS/SQS", []*model.CloudwatchData{queueRequest("orders", 60)})
	require.NoError(t, err)
	lastPoints := timestamps(results[0])
	require.NotEmpty(t, lastPoints)

	results, err = cp.Run(context.Background(), "AWS/SQS", []*model.CloudwatchData{queueRequest("orders", 60)})
	require.NoError(t, err)

	require.Len(t, results[0].GetMetricDataResult.DataPoints, 1)
	ending := results[0].GetMetricDataResult.DataPoints[0]
	assert.True(t, math.IsNaN(*ending.Value))
	assert.Equal(t, lastPoints[len(lastPoints)-1].Add(time.Minute), ending.Timestamp)
}
