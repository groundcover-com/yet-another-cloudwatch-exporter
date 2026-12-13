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
package exporter

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestWithCacheColdStartLookback(t *testing.T) {
	opts := defaultOptions()

	require.Error(t, WithCacheColdStartLookback(-time.Second)(&opts))
	require.Zero(t, opts.cachingProcessorCfg.ColdStartLookback)

	require.NoError(t, WithCacheColdStartLookback(5*time.Minute)(&opts))
	require.Equal(t, 5*time.Minute, opts.cachingProcessorCfg.ColdStartLookback)
}
