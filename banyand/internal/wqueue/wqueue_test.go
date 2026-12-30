// Licensed to Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Apache Software Foundation (ASF) licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package wqueue

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/common"
	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
	obsservice "github.com/apache/skywalking-banyandb/banyand/observability/services"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/logger"
)

type mockSubQueue struct{}

func (m *mockSubQueue) Close() error {
	return nil
}

type mockSubQueueOption struct{}

func TestQueue_GetTimeRange(t *testing.T) {
	tests := []struct {
		inputTime       time.Time
		expectedStart   time.Time
		expectedEnd     time.Time
		name            string
		segmentInterval storage.IntervalRule
	}{
		{
			name: "hour interval",
			segmentInterval: storage.IntervalRule{
				Unit: storage.HOUR,
				Num:  1,
			},
			inputTime:     time.Date(2023, 12, 15, 14, 30, 45, 123456789, time.UTC),
			expectedStart: time.Date(2023, 12, 15, 14, 0, 0, 0, time.UTC),
			expectedEnd:   time.Date(2023, 12, 15, 15, 0, 0, 0, time.UTC),
		},
		{
			name: "day interval",
			segmentInterval: storage.IntervalRule{
				Unit: storage.DAY,
				Num:  1,
			},
			inputTime:     time.Date(2023, 12, 15, 14, 30, 45, 123456789, time.UTC),
			expectedStart: time.Date(2023, 12, 15, 0, 0, 0, 0, time.UTC),
			expectedEnd:   time.Date(2023, 12, 16, 0, 0, 0, 0, time.UTC),
		},
		{
			// The range is one hour of the 2-hour bucket [14:00, 16:00).
			name: "multiple hours interval, first hour of the bucket",
			segmentInterval: storage.IntervalRule{
				Unit: storage.HOUR,
				Num:  2,
			},
			inputTime:     time.Date(2023, 12, 15, 14, 30, 45, 123456789, time.UTC),
			expectedStart: time.Date(2023, 12, 15, 14, 0, 0, 0, time.UTC),
			expectedEnd:   time.Date(2023, 12, 15, 15, 0, 0, 0, time.UTC),
		},
		{
			name: "multiple hours interval, second hour of the bucket",
			segmentInterval: storage.IntervalRule{
				Unit: storage.HOUR,
				Num:  2,
			},
			inputTime:     time.Date(2023, 12, 15, 15, 30, 45, 123456789, time.UTC),
			expectedStart: time.Date(2023, 12, 15, 15, 0, 0, 0, time.UTC),
			expectedEnd:   time.Date(2023, 12, 15, 16, 0, 0, 0, time.UTC),
		},
		{
			// The range is the last day of the 3-day bucket 2023-12-13 .. 2023-12-16.
			name: "multiple days interval, last day of the bucket",
			segmentInterval: storage.IntervalRule{
				Unit: storage.DAY,
				Num:  3,
			},
			inputTime:     time.Date(2023, 12, 15, 14, 30, 45, 123456789, time.UTC),
			expectedStart: time.Date(2023, 12, 15, 0, 0, 0, 0, time.UTC),
			expectedEnd:   time.Date(2023, 12, 16, 0, 0, 0, 0, time.UTC),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Create a temporary directory for the test
			tempDir := t.TempDir()

			// Create queue options
			opts := Opts[*mockSubQueue, mockSubQueueOption]{
				Option:          mockSubQueueOption{},
				Metrics:         nil,
				SubQueueCreator: createMockSubQueue,
				Location:        tempDir,
				ShardNum:        1,
				SegmentInterval: tt.segmentInterval,
				GetNodes:        func(_ common.ShardID) []string { return []string{"node1"} },
			}

			// Create context with position
			ctx := context.Background()
			ctx = common.SetPosition(ctx, func(_ common.Position) common.Position {
				return common.Position{
					Database: "test-db",
					Stage:    "test-stage",
				}
			})
			ctx = context.WithValue(ctx, logger.ContextKey, logger.GetLogger("test"))

			// Create queue
			queue, err := Open[*mockSubQueue, mockSubQueueOption](ctx, opts, "test-group")
			require.NoError(t, err)
			defer queue.Close()

			// Test GetTimeRange
			timeRange := queue.GetTimeRange(tt.inputTime)

			// Verify results
			assert.Equal(t, tt.expectedStart, timeRange.Start)
			assert.Equal(t, tt.expectedEnd, timeRange.End)
			assert.True(t, timeRange.IncludeStart)
			assert.False(t, timeRange.IncludeEnd)
		})
	}
}

func createMockSubQueue(_ fs.FileSystem, _ string, _ common.Position, _ *logger.Logger,
	_ mockSubQueueOption, _ any, _ string, _ common.ShardID, _ func() []string,
) (*mockSubQueue, error) {
	return &mockSubQueue{}, nil
}

func TestQueue_GetOrCreateShardConcurrent(t *testing.T) {
	const (
		shardCount = 8
		callers    = 64
	)
	ctx := context.WithValue(context.Background(), logger.ContextKey, logger.GetLogger("test"))
	queue, openErr := Open(ctx, Opts[*mockSubQueue, mockSubQueueOption]{
		SubQueueCreator: createMockSubQueue,
		Location:        t.TempDir(),
		ShardNum:        shardCount,
	}, "test-group")
	require.NoError(t, openErr)
	t.Cleanup(func() { require.NoError(t, queue.Close()) })

	start := make(chan struct{})
	var workers sync.WaitGroup
	results := make([]*Shard[*mockSubQueue], callers)
	failures := make([]error, callers)
	for caller := 0; caller < callers; caller++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			<-start
			results[caller], failures[caller] = queue.GetOrCreateShard(common.ShardID(caller % shardCount))
		}()
	}
	close(start)
	workers.Wait()

	require.Len(t, queue.SubQueues(), shardCount)
	for caller, shard := range results {
		require.NoError(t, failures[caller])
		require.NotNil(t, shard)
		assert.Equal(t, common.ShardID(caller%shardCount), shard.id)
		assert.Same(t, results[caller%shardCount], shard)
	}
}

type collectSubQueue struct {
	id     common.ShardID
	closed atomic.Bool
}

func (c *collectSubQueue) Close() error {
	c.closed.Store(true)
	return nil
}

func openCollectQueue(t *testing.T, collect func(*collectSubQueue)) *Queue[*collectSubQueue, mockSubQueueOption] {
	t.Helper()
	opts := Opts[*collectSubQueue, mockSubQueueOption]{
		Group:    "test-group",
		Location: t.TempDir(),
		GetNodes: func(common.ShardID) []string { return nil },
		SubQueueCreator: func(_ fs.FileSystem, _ string, _ common.Position, _ *logger.Logger,
			_ mockSubQueueOption, _ any, _ string, shardID common.ShardID, _ func() []string,
		) (*collectSubQueue, error) {
			return &collectSubQueue{id: shardID}, nil
		},
		Collect: collect,
	}
	q, err := Open(context.Background(), opts, "test-group")
	require.NoError(t, err)
	t.Cleanup(func() { _ = q.Close() })
	return q
}

func TestQueue_CollectRegistersAndUnregisters(t *testing.T) {
	collected := make(map[common.ShardID]int)
	q := openCollectQueue(t, func(sq *collectSubQueue) { collected[sq.id]++ })

	_, err := q.GetOrCreateShard(0)
	require.NoError(t, err)
	_, err = q.GetOrCreateShard(1)
	require.NoError(t, err)
	obsservice.MetricsCollector.Collect()
	require.Equal(t, map[common.ShardID]int{0: 1, 1: 1}, collected)

	require.NoError(t, q.Close())
	require.NoError(t, q.Close(), "closing twice is a no-op")
	obsservice.MetricsCollector.Collect()
	require.Equal(t, map[common.ShardID]int{0: 1, 1: 1}, collected, "collection must stop after Close")
}

func TestQueue_CloseStopsConcurrentCollect(t *testing.T) {
	var afterClose atomic.Int64
	q := openCollectQueue(t, func(sq *collectSubQueue) {
		if sq.closed.Load() {
			afterClose.Add(1)
		}
	})
	_, err := q.GetOrCreateShard(0)
	require.NoError(t, err)

	var rounds atomic.Int64
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
				obsservice.MetricsCollector.Collect()
				rounds.Add(1)
			}
		}
	}()
	require.Eventually(t, func() bool { return rounds.Load() > 0 }, 5*time.Second, time.Millisecond)
	require.NoError(t, q.Close())
	close(stop)
	<-done
	require.Zero(t, afterClose.Load(), "a collection ran against a closed sub-queue")
}
