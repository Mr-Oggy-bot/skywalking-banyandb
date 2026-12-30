// Licensed to Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Apache Software Foundation (ASF) licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package interval_change_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	schemav1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/schema/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/banyand/backup/lifecycle"
	"github.com/apache/skywalking-banyandb/pkg/test/flags"
)

const (
	resourceName = "sw"
	// ruleName is the index rule that orders traces by time.
	ruleName = "by_time"
	// bucketDays is the interval after the change; it is one day before.
	bucketDays = 3
	// migratedBucketDays is the interval of the warm stage after its change; it is three days before.
	migratedBucketDays = 6
	rowsPerDay         = 10
)

// row is one written row. Its name is unique in a group and is also its entity, so each row is a series of its own.
type row struct {
	at   time.Time
	name string
}

// engine creates, writes and counts the rows of one data model.
type engine struct {
	create  func(ctx context.Context, group string)
	write   func(ctx context.Context, group string, rows []row) error
	count   func(ctx context.Context, group string, tr *modelv1.TimeRange, stages ...string) (int, error)
	catalog commonv1.Catalog
}

var _ = Describe("Segment interval change", func() {
	// The bucket is over, so the background rotation, which creates segments near the current time, does not touch it.
	// Buckets are counted in local days from 1970-01-01.
	now := time.Now()
	days := int(time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC).Unix() / 86400)
	bucketStart := time.Date(1970, 1, 1+days-days%bucketDays-bucketDays, 0, 0, 0, 0, time.Local)
	dayRows := func(prefix string, day int) []row {
		rows := make([]row, rowsPerDay)
		for i := range rows {
			rows[i] = row{at: bucketStart.AddDate(0, 0, day).Add(6*time.Hour + time.Duration(i)*time.Second), name: fmt.Sprintf("%s-%d-%d", prefix, day, i)}
		}
		return rows
	}

	// existing lists the days of the new 3-day bucket that already have a 1-day segment when the interval changes.
	verify := func(e engine, existing ...int) {
		ctx := context.Background()
		groups := databasev1.NewGroupRegistryServiceClient(connection)
		group := &commonv1.Group{
			Metadata: &commonv1.Metadata{Name: fmt.Sprintf("interval-%d", time.Now().UnixNano())},
			Catalog:  e.catalog,
			ResourceOpts: &commonv1.ResourceOpts{
				ShardNum:        1,
				SegmentInterval: &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: 1},
				Ttl:             &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: 30},
			},
		}
		name := group.Metadata.Name
		_, err := groups.Create(ctx, &databasev1.GroupRegistryServiceCreateRequest{Group: group})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func() {
			_, _ = groups.Delete(ctx, &databasev1.GroupRegistryServiceDeleteRequest{Group: name})
		})
		e.create(ctx, name)

		want := make([]int, bucketDays)
		expectRows := func(when string) {
			Eventually(func(g Gomega) {
				got := make([]int, bucketDays)
				for day := range got {
					begin := bucketStart.AddDate(0, 0, day)
					var countErr error
					got[day], countErr = e.count(ctx, name, &modelv1.TimeRange{
						Begin: timestamppb.New(begin), End: timestamppb.New(begin.AddDate(0, 0, 1).Add(-time.Millisecond)),
					})
					g.Expect(countErr).NotTo(HaveOccurred())
				}
				g.Expect(got).To(Equal(want), "rows returned for each day of the bucket %s", when)
			}, flags.EventuallyTimeout, 500*time.Millisecond).Should(Succeed())
		}
		write := func(rows []row) {
			// A liaison can refuse rows while it still catches up with a new group.
			Eventually(func() error { return e.write(ctx, name, rows) }, flags.EventuallyTimeout).Should(Succeed())
		}

		By("Writing with 1-day segments")
		for _, day := range existing {
			write(dayRows("before", day))
			want[day] += rowsPerDay
		}
		expectRows("before the change")

		By("Changing the interval to 3 days on every node")
		group.ResourceOpts.SegmentInterval.Num = bucketDays
		updateGroup(ctx, group)

		By("Writing one batch with rows of every day of the bucket")
		var batch []row
		for day := bucketDays - 1; day >= 0; day-- {
			batch = append(batch, dayRows("after", day)...)
			want[day] += rowsPerDay
		}
		write(batch)
		expectRows("after the change")
	}

	for modelName, newEngine := range map[string]func() engine{"measure": measureEngine, "stream": streamEngine, "trace": traceEngine} {
		It("keeps "+modelName+" rows in their own time range when every earlier day has a segment", func() {
			verify(newEngine(), 0, 1)
		})
		It("keeps "+modelName+" rows in their own time range when the first day has no segment", func() {
			verify(newEngine(), 1)
		})
		It("finds migrated "+modelName+" rows when an old target segment ends inside their source segment", func() {
			verifyMigration(newEngine(), 3)
		})
		It("finds migrated "+modelName+" rows when their source segment starts after an old target segment", func() {
			verifyMigration(newEngine(), 5)
		})
	}
})

// updateGroup changes a group and waits until every node uses the change.
func updateGroup(ctx context.Context, group *commonv1.Group) {
	updated, err := databasev1.NewGroupRegistryServiceClient(connection).Update(ctx, &databasev1.GroupRegistryServiceUpdateRequest{Group: group})
	Expect(err).NotTo(HaveOccurred())
	applied, err := schemav1.NewSchemaBarrierServiceClient(connection).AwaitRevisionApplied(ctx, &schemav1.AwaitRevisionAppliedRequest{
		MinRevision: updated.GetModRevision(), Timeout: durationpb.New(flags.EventuallyTimeout),
	})
	Expect(err).NotTo(HaveOccurred())
	Expect(applied.GetApplied()).To(BeTrue(), "nodes that did not apply the change: %v", applied.GetLaggards())
}

// migrate moves the expired segments of the hot node to the warm node.
func migrate() {
	GinkgoT().Setenv("POD_NAME", "localhost")
	dir := GinkgoT().TempDir()
	cmd := lifecycle.NewCommand()
	cmd.SetArgs(append([]string{"--progress-file", filepath.Join(dir, "progress.json"), "--report-dir", filepath.Join(dir, "report")}, lifecycleArgs...))
	Expect(cmd.Execute()).To(Succeed())
}

// verifyMigration moves 2-day hot segments to a warm stage whose interval goes from 3 to 6 days. The first half of the
// 6-day bucket already has a 3-day segment when a row of laterDay arrives. The rows and their indexes travel in separate
// messages, so the rows are found only if both reach one segment.
func verifyMigration(e engine, laterDay int) {
	ctx := context.Background()
	now := time.Now()
	// The whole bucket is older than the hot TTL, and all the grids meet at its start.
	bucket := int(time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC).Unix()/86400) - 10
	bucket -= bucket % migratedBucketDays
	at := func(day int) time.Time { return time.Date(1970, 1, 1+bucket+day, 6, 0, 0, 0, time.Local) }
	group := &commonv1.Group{
		Metadata: &commonv1.Metadata{Name: fmt.Sprintf("migration-%d", now.UnixNano())},
		Catalog:  e.catalog,
		ResourceOpts: &commonv1.ResourceOpts{
			ShardNum:        1,
			SegmentInterval: &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: 2},
			Ttl:             &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: 4},
			Stages: []*commonv1.LifecycleStage{{
				Name: "warm", ShardNum: 1, NodeSelector: "type=warm",
				SegmentInterval: &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: 3},
				Ttl:             &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: 60},
			}},
		},
	}
	name := group.Metadata.Name
	groups := databasev1.NewGroupRegistryServiceClient(connection)
	_, err := groups.Create(ctx, &databasev1.GroupRegistryServiceCreateRequest{Group: group})
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(func() {
		_, _ = groups.Delete(ctx, &databasev1.GroupRegistryServiceDeleteRequest{Group: name})
	})
	e.create(ctx, name)
	bucketRange := &modelv1.TimeRange{Begin: timestamppb.New(at(0)), End: timestamppb.New(at(migratedBucketDays - 1))}
	expectRows := func(stage string, want int) {
		Eventually(func() (int, error) { return e.count(ctx, name, bucketRange, stage) }, flags.EventuallyTimeout, 500*time.Millisecond).
			Should(Equal(want), "rows of the bucket in the %s stage", stage)
	}
	move := func(r row, total int) {
		Eventually(func() error { return e.write(ctx, name, []row{r}) }, flags.EventuallyTimeout).Should(Succeed())
		expectRows("hot", 1)
		migrate() //nolint:contextcheck // the lifecycle command makes its own context
		expectRows("warm", total)
	}

	By("Migrating the first day of the bucket into a 3-day segment")
	move(row{at: at(0), name: "first"}, 1)
	By("Migrating a later day after the warm interval changed to 6 days")
	group.ResourceOpts.Stages[0].SegmentInterval.Num = migratedBucketDays
	updateGroup(ctx, group)
	move(row{at: at(laterDay), name: "later"}, 2)
}

func str(v string) *modelv1.TagValue {
	return &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: v}}}
}

// receiveAll reads the responses of a write stream and fails on the first row that was not accepted.
func receiveAll[R interface{ GetStatus() string }](recv func() (R, error)) error {
	for {
		resp, err := recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if resp.GetStatus() != modelv1.Status_STATUS_SUCCEED.String() {
			return fmt.Errorf("a row was refused: %s", resp.GetStatus())
		}
	}
}

func measureEngine() engine {
	client := measurev1.NewMeasureServiceClient(connection)
	return engine{
		catalog: commonv1.Catalog_CATALOG_MEASURE,
		create: func(ctx context.Context, group string) {
			_, err := databasev1.NewMeasureRegistryServiceClient(connection).Create(ctx, &databasev1.MeasureRegistryServiceCreateRequest{Measure: &databasev1.Measure{
				Metadata:    &commonv1.Metadata{Group: group, Name: resourceName},
				Entity:      &databasev1.Entity{TagNames: []string{"name"}},
				TagFamilies: []*databasev1.TagFamilySpec{{Name: "default", Tags: []*databasev1.TagSpec{{Name: "name", Type: databasev1.TagType_TAG_TYPE_STRING}}}},
				Fields: []*databasev1.FieldSpec{{
					Name: "value", FieldType: databasev1.FieldType_FIELD_TYPE_INT,
					EncodingMethod:    databasev1.EncodingMethod_ENCODING_METHOD_GORILLA,
					CompressionMethod: databasev1.CompressionMethod_COMPRESSION_METHOD_ZSTD,
				}},
			}})
			Expect(err).NotTo(HaveOccurred())
		},
		write: func(ctx context.Context, group string, rows []row) error {
			writer, err := client.Write(ctx)
			if err != nil {
				return err
			}
			for i, r := range rows {
				if err = writer.Send(&measurev1.WriteRequest{
					Metadata:  &commonv1.Metadata{Group: group, Name: resourceName},
					MessageId: uint64(i + 1),
					DataPoint: &measurev1.DataPointValue{
						Timestamp:   timestamppb.New(r.at),
						TagFamilies: []*modelv1.TagFamilyForWrite{{Tags: []*modelv1.TagValue{str(r.name)}}},
						Fields:      []*modelv1.FieldValue{{Value: &modelv1.FieldValue_Int{Int: &modelv1.Int{Value: 1}}}},
					},
				}); err != nil {
					return err
				}
			}
			if err = writer.CloseSend(); err != nil {
				return err
			}
			return receiveAll(writer.Recv)
		},
		count: func(ctx context.Context, group string, tr *modelv1.TimeRange, stages ...string) (int, error) {
			resp, err := client.Query(ctx, &measurev1.QueryRequest{
				Groups: []string{group}, Name: resourceName, TimeRange: tr, Limit: 1000, Stages: stages,
				TagProjection:   &modelv1.TagProjection{TagFamilies: []*modelv1.TagProjection_TagFamily{{Name: "default", Tags: []string{"name"}}}},
				FieldProjection: &measurev1.QueryRequest_FieldProjection{Names: []string{"value"}},
			})
			return len(resp.GetDataPoints()), err
		},
	}
}

func streamEngine() engine {
	client := streamv1.NewStreamServiceClient(connection)
	return engine{
		catalog: commonv1.Catalog_CATALOG_STREAM,
		create: func(ctx context.Context, group string) {
			_, err := databasev1.NewStreamRegistryServiceClient(connection).Create(ctx, &databasev1.StreamRegistryServiceCreateRequest{Stream: &databasev1.Stream{
				Metadata: &commonv1.Metadata{Group: group, Name: resourceName},
				Entity:   &databasev1.Entity{TagNames: []string{"name"}},
				TagFamilies: []*databasev1.TagFamilySpec{{Name: "default", Tags: []*databasev1.TagSpec{
					{Name: "name", Type: databasev1.TagType_TAG_TYPE_STRING}, {Name: "id", Type: databasev1.TagType_TAG_TYPE_STRING},
				}}},
			}})
			Expect(err).NotTo(HaveOccurred())
		},
		write: func(ctx context.Context, group string, rows []row) error {
			writer, err := client.Write(ctx)
			if err != nil {
				return err
			}
			for i, r := range rows {
				if err = writer.Send(&streamv1.WriteRequest{
					Metadata:  &commonv1.Metadata{Group: group, Name: resourceName},
					MessageId: uint64(i + 1),
					Element: &streamv1.ElementValue{
						ElementId:   r.name,
						Timestamp:   timestamppb.New(r.at),
						TagFamilies: []*modelv1.TagFamilyForWrite{{Tags: []*modelv1.TagValue{str(r.name), str(r.name)}}},
					},
				}); err != nil {
					return err
				}
			}
			if err = writer.CloseSend(); err != nil {
				return err
			}
			return receiveAll(writer.Recv)
		},
		count: func(ctx context.Context, group string, tr *modelv1.TimeRange, stages ...string) (int, error) {
			resp, err := client.Query(ctx, &streamv1.QueryRequest{
				Groups: []string{group}, Name: resourceName, TimeRange: tr, Limit: 1000, Stages: stages,
				Projection: &modelv1.TagProjection{TagFamilies: []*modelv1.TagProjection_TagFamily{{Name: "default", Tags: []string{"name", "id"}}}},
			})
			return len(resp.GetElements()), err
		},
	}
}

func traceEngine() engine {
	client := tracev1.NewTraceServiceClient(connection)
	return engine{
		catalog: commonv1.Catalog_CATALOG_TRACE,
		create: func(ctx context.Context, group string) {
			_, err := databasev1.NewIndexRuleRegistryServiceClient(connection).Create(ctx, &databasev1.IndexRuleRegistryServiceCreateRequest{IndexRule: &databasev1.IndexRule{
				Metadata: &commonv1.Metadata{Group: group, Name: ruleName},
				Tags:     []string{"timestamp"},
				Type:     databasev1.IndexRule_TYPE_TREE,
			}})
			Expect(err).NotTo(HaveOccurred())
			_, err = databasev1.NewTraceRegistryServiceClient(connection).Create(ctx, &databasev1.TraceRegistryServiceCreateRequest{Trace: &databasev1.Trace{
				Metadata: &commonv1.Metadata{Group: group, Name: resourceName},
				Tags: []*databasev1.TraceTagSpec{
					{Name: "trace_id", Type: databasev1.TagType_TAG_TYPE_STRING},
					{Name: "span_id", Type: databasev1.TagType_TAG_TYPE_STRING},
					{Name: "timestamp", Type: databasev1.TagType_TAG_TYPE_TIMESTAMP},
				},
				TraceIdTagName: "trace_id", SpanIdTagName: "span_id", TimestampTagName: "timestamp",
			}})
			Expect(err).NotTo(HaveOccurred())
			_, err = databasev1.NewIndexRuleBindingRegistryServiceClient(connection).Create(ctx, &databasev1.IndexRuleBindingRegistryServiceCreateRequest{
				IndexRuleBinding: &databasev1.IndexRuleBinding{
					Metadata: &commonv1.Metadata{Group: group, Name: ruleName},
					Rules:    []string{ruleName},
					Subject:  &databasev1.Subject{Catalog: commonv1.Catalog_CATALOG_TRACE, Name: resourceName},
					BeginAt:  timestamppb.New(time.Now().AddDate(-1, 0, 0)),
					ExpireAt: timestamppb.New(time.Now().AddDate(1, 0, 0)),
				},
			})
			Expect(err).NotTo(HaveOccurred())
			// The barrier makes sure that the first row is written with the index rule.
			_, err = schemav1.NewSchemaBarrierServiceClient(connection).AwaitSchemaApplied(ctx, &schemav1.AwaitSchemaAppliedRequest{
				Keys: []*schemav1.SchemaKey{
					{Kind: "trace", Group: group, Name: resourceName}, {Kind: "index_rule", Group: group, Name: ruleName}, {Kind: "index_rule_binding", Group: group, Name: ruleName},
				},
				Timeout: durationpb.New(flags.EventuallyTimeout),
			})
			Expect(err).NotTo(HaveOccurred())
		},
		write: func(ctx context.Context, group string, rows []row) error {
			writer, err := client.Write(ctx)
			if err != nil {
				return err
			}
			for i, r := range rows {
				if err = writer.Send(&tracev1.WriteRequest{
					Metadata: &commonv1.Metadata{Group: group, Name: resourceName},
					Version:  uint64(i + 1),
					Span:     []byte(r.name),
					Tags:     []*modelv1.TagValue{str(r.name), str(r.name), {Value: &modelv1.TagValue_Timestamp{Timestamp: timestamppb.New(r.at)}}},
				}); err != nil {
					return err
				}
			}
			if err = writer.CloseSend(); err != nil {
				return err
			}
			return receiveAll(writer.Recv)
		},
		count: func(ctx context.Context, group string, tr *modelv1.TimeRange, stages ...string) (int, error) {
			resp, err := client.Query(ctx, &tracev1.QueryRequest{
				Groups: []string{group}, Name: resourceName, TimeRange: tr, Limit: 1000, Stages: stages, TagProjection: []string{"trace_id"},
				OrderBy: &modelv1.QueryOrder{IndexRuleName: ruleName, Sort: modelv1.Sort_SORT_ASC},
			})
			return len(resp.GetTraces()), err
		},
	}
}
