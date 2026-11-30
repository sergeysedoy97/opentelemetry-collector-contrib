// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package elasticsearchtsdsexporter

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/klauspost/compress/gzip"
	"github.com/sergeysedoy97/opentelemetry-collector-contrib/exporter/elasticsearchtsdsexporter/internal/metadata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/config/configoptional"
	"go.opentelemetry.io/collector/config/configstorage"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/exporter"
	"go.opentelemetry.io/collector/exporter/exporterhelper"
	"go.opentelemetry.io/collector/exporter/exporterhelper/xexporterhelper"
	"go.opentelemetry.io/collector/exporter/exportertest"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/open-telemetry/opentelemetry-collector-contrib/extension/storage/storagetest"
)

// func parseNDJSON(t *testing.T, raw string) []map[string]any {
// 	var results []map[string]any
// 	for line := range strings.SplitSeq(raw, "\n") {
// 		if line == "" {
// 			continue
// 		}
// 		var parsed map[string]any
// 		require.NoError(t, json.Unmarshal([]byte(line), &parsed), line)
// 		results = append(results, parsed)
// 	}
// 	return results
// }

func setupTestExporter(t *testing.T, handler http.HandlerFunc) exporter.Metrics {
	t.Helper()

	srv := httptest.NewServer(handler)
	set := exportertest.NewNopSettings(metadata.Type)
	cfg := createDefaultConfig().(*Config)
	cfg.Endpoint = srv.URL

	storageExt := storagetest.NewInMemoryStorageExtension("file_storage")
	cfg.InitialInterval = 0
	cfg.MaxElapsedTime = 0
	cfg.QueueBatchConfig.Get().StorageID = configoptional.Some(configstorage.ID(storageExt.ID))
	cfg.QueueBatchConfig.Get().Batch.Get().FlushTimeout = 0
	cfg.QueueBatchConfig.Get().Batch.Get().MinSize = 0

	exp, err := NewFactory().CreateMetrics(t.Context(), set, cfg)
	require.NoError(t, err)

	require.NoError(t, exp.Start(t.Context(), storagetest.NewStorageHost().WithExtension(storageExt.ID, storageExt)))

	t.Cleanup(func() {
		require.NoError(t, exp.Shutdown(t.Context()))
		srv.Close()
	})

	return exp
}

func TestPusher_GaugeMetrics(t *testing.T) {
	var capturedPayload string
	var wg sync.WaitGroup
	var capturedError error
	wg.Add(1)

	exp := setupTestExporter(t, func(w http.ResponseWriter, r *http.Request) {
		defer wg.Done()
		defer r.Body.Close()
		g, e := gzip.NewReader(r.Body)
		if e != nil {
			capturedError = e
			return
		}
		defer g.Close()
		b, e := io.ReadAll(g)
		if e != nil {
			capturedError = e
			return
		}
		capturedPayload = string(b)
		w.WriteHeader(http.StatusOK)
	})

	md := pmetric.NewMetrics()
	rm := md.ResourceMetrics().AppendEmpty()
	sm := rm.ScopeMetrics().AppendEmpty()

	mDouble := sm.Metrics().AppendEmpty()
	mDouble.SetName("double")
	mDouble.SetEmptyGauge()
	dpDouble := mDouble.Gauge().DataPoints().AppendEmpty()
	dpDouble.SetTimestamp(pcommon.Timestamp(1700000000000000000))
	dpDouble.SetDoubleValue(1)

	mInt := sm.Metrics().AppendEmpty()
	mInt.SetName("int")
	mInt.SetEmptyGauge()
	dpInt := mInt.Gauge().DataPoints().AppendEmpty()
	dpInt.SetTimestamp(pcommon.Timestamp(1700000000000000000))
	dpInt.SetIntValue(1)

	require.NoError(t, exp.ConsumeMetrics(t.Context(), md))

	wg.Wait()

	require.NoError(t, capturedError)

	assert.Equal(t, "{\"create\":{\"_index\":\"metrics-otelcol.v1-garbage\",\"dynamic_templates\":{\"metrics.double\":\"gauge_double\",\"metrics.int\":\"gauge_long\"}}}\n{\"@timestamp\":1700000000000,\"data_stream\":{\"type\":\"metrics\",\"dataset\":\"otelcol.v1\",\"namespace\":\"garbage\"},\"attributes\":{},\"resource\":{\"attributes\":{}},\"scope\":{\"attributes\":{},\"name\":\"\",\"version\":\"\"},\"metrics\":{\"double\":1.0,\"int\":1},\"_metric_names_hash\":\"9347a6685c7d8590\"}\n", capturedPayload)
}

func TestPusher_SumMetrics(t *testing.T) {
	var capturedPayload string
	var wg sync.WaitGroup
	var capturedError error
	wg.Add(1)

	exp := setupTestExporter(t, func(w http.ResponseWriter, r *http.Request) {
		defer wg.Done()
		defer r.Body.Close()
		g, e := gzip.NewReader(r.Body)
		if e != nil {
			capturedError = e
			return
		}
		defer g.Close()
		b, e := io.ReadAll(g)
		if e != nil {
			capturedError = e
			return
		}
		capturedPayload = string(b)
		w.WriteHeader(http.StatusOK)
	})

	md := pmetric.NewMetrics()
	rm := md.ResourceMetrics().AppendEmpty()
	sm := rm.ScopeMetrics().AppendEmpty()

	mDouble := sm.Metrics().AppendEmpty()
	mDouble.SetName("double")
	sumDouble := mDouble.SetEmptySum()
	sumDouble.SetAggregationTemporality(pmetric.AggregationTemporalityDelta)
	dpDouble := sumDouble.DataPoints().AppendEmpty()
	dpDouble.SetTimestamp(pcommon.Timestamp(1700000000000000000))
	dpDouble.SetDoubleValue(1)

	mInt := sm.Metrics().AppendEmpty()
	mInt.SetName("int")
	sumInt := mInt.SetEmptySum()
	sumInt.SetAggregationTemporality(pmetric.AggregationTemporalityDelta)
	dpInt := sumInt.DataPoints().AppendEmpty()
	dpInt.SetTimestamp(pcommon.Timestamp(1700000000000000000))
	dpInt.SetIntValue(1)

	require.NoError(t, exp.ConsumeMetrics(t.Context(), md))

	wg.Wait()

	require.NoError(t, capturedError)

	assert.Equal(t, "{\"create\":{\"_index\":\"metrics-otelcol.v1-garbage\",\"dynamic_templates\":{\"metrics.double\":\"gauge_double\",\"metrics.int\":\"gauge_long\"}}}\n{\"@timestamp\":1700000000000,\"data_stream\":{\"type\":\"metrics\",\"dataset\":\"otelcol.v1\",\"namespace\":\"garbage\"},\"attributes\":{},\"resource\":{\"attributes\":{}},\"scope\":{\"attributes\":{},\"name\":\"\",\"version\":\"\"},\"metrics\":{\"double\":1.0,\"int\":1},\"_metric_names_hash\":\"9347a6685c7d8590\"}\n", capturedPayload)
}

func TestPusher_HistogramMetrics(t *testing.T) {
	var capturedPayload string
	var wg sync.WaitGroup
	var capturedError error
	wg.Add(1)

	exp := setupTestExporter(t, func(w http.ResponseWriter, r *http.Request) {
		defer wg.Done()
		defer r.Body.Close()
		g, e := gzip.NewReader(r.Body)
		if e != nil {
			capturedError = e
			return
		}
		defer g.Close()
		b, e := io.ReadAll(g)
		if e != nil {
			capturedError = e
			return
		}
		capturedPayload = string(b)
		w.WriteHeader(http.StatusOK)
	})

	md := pmetric.NewMetrics()
	rm := md.ResourceMetrics().AppendEmpty()
	sm := rm.ScopeMetrics().AppendEmpty()

	mHis := sm.Metrics().AppendEmpty()
	mHis.SetName("histogram")
	his := mHis.SetEmptyHistogram()
	his.SetAggregationTemporality(pmetric.AggregationTemporalityDelta)
	dpDis := his.DataPoints().AppendEmpty()
	dpDis.SetTimestamp(pcommon.Timestamp(1700000000000000000))
	dpDis.ExplicitBounds().FromRaw([]float64{1, 2, 3})
	dpDis.BucketCounts().FromRaw([]uint64{1, 0, 1, 10}) // 4 buckets for 3 bounds

	require.NoError(t, exp.ConsumeMetrics(t.Context(), md))

	wg.Wait()

	require.NoError(t, capturedError)

	assert.Equal(t, "{\"create\":{\"_index\":\"metrics-otelcol.v1-garbage\",\"dynamic_templates\":{\"metrics.histogram\":\"histogram\"}}}\n{\"@timestamp\":1700000000000,\"data_stream\":{\"type\":\"metrics\",\"dataset\":\"otelcol.v1\",\"namespace\":\"garbage\"},\"attributes\":{},\"resource\":{\"attributes\":{}},\"scope\":{\"attributes\":{},\"name\":\"\",\"version\":\"\"},\"metrics\":{\"histogram\":{\"values\":[1.0,3.0],\"counts\":[1,1]}},\"_metric_names_hash\":\"1b2c60c8eb9775c6\"}\n", capturedPayload)
}

func TestPusher_ExponentialHistogramMetrics(t *testing.T) {
	var capturedPayload string
	var wg sync.WaitGroup
	var capturedError error
	wg.Add(1)

	exp := setupTestExporter(t, func(w http.ResponseWriter, r *http.Request) {
		defer wg.Done()
		defer r.Body.Close()
		g, e := gzip.NewReader(r.Body)
		if e != nil {
			capturedError = e
			return
		}
		defer g.Close()
		b, e := io.ReadAll(g)
		if e != nil {
			capturedError = e
			return
		}
		capturedPayload = string(b)
		w.WriteHeader(http.StatusOK)
	})

	md := pmetric.NewMetrics()
	rm := md.ResourceMetrics().AppendEmpty()
	sm := rm.ScopeMetrics().AppendEmpty()

	mExpHis := sm.Metrics().AppendEmpty()
	mExpHis.SetName("exponential_histogram")
	expHis := mExpHis.SetEmptyExponentialHistogram()
	expHis.SetAggregationTemporality(pmetric.AggregationTemporalityDelta)
	dpExpHis := expHis.DataPoints().AppendEmpty()
	dpExpHis.SetTimestamp(pcommon.Timestamp(1700000000000000000))
	dpExpHis.SetScale(1)
	dpExpHis.SetMin(1)
	dpExpHis.SetMax(1)
	dpExpHis.SetZeroThreshold(1)
	dpExpHis.SetZeroCount(1)
	dpExpHis.Positive().SetOffset(1)
	dpExpHis.Positive().BucketCounts().FromRaw([]uint64{1, 0, 1})
	dpExpHis.Negative().SetOffset(1)
	dpExpHis.Negative().BucketCounts().FromRaw([]uint64{1, 0, 1})

	require.NoError(t, exp.ConsumeMetrics(t.Context(), md))

	wg.Wait()

	require.NoError(t, capturedError)

	assert.Equal(t, "{\"create\":{\"_index\":\"metrics-otelcol.v1-garbage\",\"dynamic_templates\":{\"metrics.exponential_histogram\":\"exponential_histogram\"}}}\n{\"@timestamp\":1700000000000,\"data_stream\":{\"type\":\"metrics\",\"dataset\":\"otelcol.v1\",\"namespace\":\"garbage\"},\"attributes\":{},\"resource\":{\"attributes\":{}},\"scope\":{\"attributes\":{},\"name\":\"\",\"version\":\"\"},\"metrics\":{\"exponential_histogram\":{\"scale\":1,\"min\":1.0,\"max\":1.0,\"zero\":{\"threshold\":1.0,\"count\":1},\"positive\":{\"indices\":[1,3],\"counts\":[1,1]},\"negative\":{\"indices\":[1,3],\"counts\":[1,1]}}},\"_metric_names_hash\":\"56746b849da7c877\"}\n", capturedPayload)
}

func TestPusher_RequestRetry(t *testing.T) {
	var capturedPayload string
	var wg sync.WaitGroup
	var capturedError error
	var retry bool
	wg.Add(2)

	exp := setupTestExporter(t, func(w http.ResponseWriter, r *http.Request) {
		defer wg.Done()
		defer r.Body.Close()
		if !retry {
			w.WriteHeader(http.StatusTooManyRequests)
			retry = true
			return
		}
		g, e := gzip.NewReader(r.Body)
		if e != nil {
			capturedError = e
			return
		}
		defer g.Close()
		b, e := io.ReadAll(g)
		if e != nil {
			capturedError = e
			return
		}
		capturedPayload = string(b)
		w.WriteHeader(http.StatusOK)
	})

	md := pmetric.NewMetrics()
	rm := md.ResourceMetrics().AppendEmpty()
	sm := rm.ScopeMetrics().AppendEmpty()

	mInt := sm.Metrics().AppendEmpty()
	mInt.SetName("int")
	mInt.SetEmptyGauge()
	dpInt := mInt.Gauge().DataPoints().AppendEmpty()
	dpInt.SetTimestamp(pcommon.Timestamp(1700000000000000000))
	dpInt.SetIntValue(1)

	require.NoError(t, exp.ConsumeMetrics(t.Context(), md))

	wg.Wait()

	require.NoError(t, capturedError)

	assert.Equal(t, "{\"create\":{\"_index\":\"metrics-otelcol.v1-garbage\",\"dynamic_templates\":{\"metrics.int\":\"gauge_long\"}}}\n{\"@timestamp\":1700000000000,\"data_stream\":{\"type\":\"metrics\",\"dataset\":\"otelcol.v1\",\"namespace\":\"garbage\"},\"attributes\":{},\"resource\":{\"attributes\":{}},\"scope\":{\"attributes\":{},\"name\":\"\",\"version\":\"\"},\"metrics\":{\"int\":1},\"_metric_names_hash\":\"60f24396f77057c3\"}\n", capturedPayload)
}

func TestPusher_DocumentRetry(t *testing.T) {
	var capturedPayload string
	var wg sync.WaitGroup
	var capturedError error
	var retry bool
	wg.Add(2)

	exp := setupTestExporter(t, func(w http.ResponseWriter, r *http.Request) {
		defer wg.Done()
		defer r.Body.Close()
		if !retry {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"items":[{"create":{"status":429}}]}`))
			retry = true
			return
		}
		g, e := gzip.NewReader(r.Body)
		if e != nil {
			capturedError = e
			return
		}
		defer g.Close()
		b, e := io.ReadAll(g)
		if e != nil {
			capturedError = e
			return
		}
		capturedPayload = string(b)
		w.WriteHeader(http.StatusOK)
	})

	md := pmetric.NewMetrics()
	rm := md.ResourceMetrics().AppendEmpty()
	sm := rm.ScopeMetrics().AppendEmpty()

	mInt := sm.Metrics().AppendEmpty()
	mInt.SetName("int")
	mInt.SetEmptyGauge()
	dpInt := mInt.Gauge().DataPoints().AppendEmpty()
	dpInt.SetTimestamp(pcommon.Timestamp(1700000000000000000))
	dpInt.SetIntValue(1)

	require.NoError(t, exp.ConsumeMetrics(t.Context(), md))

	wg.Wait()

	require.NoError(t, capturedError)

	assert.Equal(t, "{\"create\":{\"_index\":\"metrics-otelcol.v1-garbage\",\"dynamic_templates\":{\"metrics.int\":\"gauge_long\"}}}\n{\"@timestamp\":1700000000000,\"data_stream\":{\"type\":\"metrics\",\"dataset\":\"otelcol.v1\",\"namespace\":\"garbage\"},\"attributes\":{},\"resource\":{\"attributes\":{}},\"scope\":{\"attributes\":{},\"name\":\"\",\"version\":\"\"},\"metrics\":{\"int\":1},\"_metric_names_hash\":\"60f24396f77057c3\"}\n", capturedPayload)
}

func TestExporter_DataStreamPrecedenceAndAttributes(t *testing.T) {
	var capturedPayload string
	var capturedError error
	var wg sync.WaitGroup
	wg.Add(1)

	exp := setupTestExporter(t, func(w http.ResponseWriter, r *http.Request) {
		defer wg.Done()
		defer r.Body.Close()
		g, e := gzip.NewReader(r.Body)
		if e != nil {
			capturedError = e
			return
		}
		defer g.Close()
		b, e := io.ReadAll(g)
		if e != nil {
			capturedError = e
			return
		}
		capturedPayload = string(b)
		w.WriteHeader(http.StatusOK)
	})

	md := pmetric.NewMetrics()
	rm := md.ResourceMetrics().AppendEmpty()
	rm.Resource().Attributes().PutStr(dataStreamDataset, "res_ds")
	rm.Resource().Attributes().PutStr(dataStreamNamespace, "res_ns")
	rm.Resource().Attributes().PutStr("service.name", "svc")

	sm := rm.ScopeMetrics().AppendEmpty()
	sm.Scope().SetName("my.scope")
	sm.Scope().SetVersion("1.0.0")
	sm.Scope().Attributes().PutStr(dataStreamDataset, "scope_ds")
	sm.Scope().Attributes().PutStr("scope.k", "scope.v")

	m := sm.Metrics().AppendEmpty()
	m.SetName("cpu")
	dp := m.SetEmptyGauge().DataPoints().AppendEmpty()
	dp.SetTimestamp(pcommon.Timestamp(1700000000000000000))
	dp.SetIntValue(7)
	// Datapoint overrides dataset; namespace falls back to resource.
	dp.Attributes().PutStr(dataStreamDataset, "dp_ds")
	dp.Attributes().PutStr("host", "h1")

	require.NoError(t, exp.ConsumeMetrics(t.Context(), md))
	wg.Wait()
	require.NoError(t, capturedError)

	assert.Contains(t, capturedPayload, `"_index":"metrics-dp_ds-res_ns"`)
	assert.Contains(t, capturedPayload, `"dataset":"dp_ds","namespace":"res_ns"`)
	assert.Contains(t, capturedPayload, `"attributes":{"host":"h1"}`)
	assert.Contains(t, capturedPayload, `"resource":{"attributes":{"service.name":"svc"}}`)
	assert.Contains(t, capturedPayload, `"scope":{"attributes":{"scope.k":"scope.v"},"name":"my.scope","version":"1.0.0"}`)
}

func TestExporter_TemporalityEmptyAndDuplicateFiltering(t *testing.T) {
	set := exportertest.NewNopSettings(metadata.Type)
	cfg := createDefaultConfig().(*Config)
	exp, err := NewExporter(cfg, set)
	require.NoError(t, err)
	defer func() { require.NoError(t, exp.Shutdown(t.Context())) }()

	t.Run("cumulative monotonic sum only produces permanent empty error", func(t *testing.T) {
		md := pmetric.NewMetrics()
		m := md.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty().Metrics().AppendEmpty()
		m.SetName("cum_sum")
		s := m.SetEmptySum()
		s.SetIsMonotonic(true)
		s.SetAggregationTemporality(pmetric.AggregationTemporalityCumulative)
		s.DataPoints().AppendEmpty().SetIntValue(10)

		_, err := exp.requestConverter(t.Context(), md)
		require.Error(t, err)
		assert.True(t, consumererror.IsPermanent(err))
	})

	t.Run("empty datapoint only produces permanent empty error", func(t *testing.T) {
		md := pmetric.NewMetrics()
		m := md.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty().Metrics().AppendEmpty()
		m.SetName("empty_gauge")
		m.SetEmptyGauge().DataPoints().AppendEmpty()

		_, err := exp.requestConverter(t.Context(), md)
		require.Error(t, err)
		assert.True(t, consumererror.IsPermanent(err))
	})

	t.Run("duplicate metric names in same group are deduplicated", func(t *testing.T) {
		md := pmetric.NewMetrics()
		sm := md.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty()
		for _, val := range []int64{10, 20} {
			m := sm.Metrics().AppendEmpty()
			m.SetName("dup_metric")
			dp := m.SetEmptyGauge().DataPoints().AppendEmpty()
			dp.SetTimestamp(pcommon.Timestamp(1700000000000000000))
			dp.SetIntValue(val)
		}

		req, err := exp.requestConverter(t.Context(), md)
		require.NoError(t, err)
		ebr := req.(*elasticsearchBulkRequests)
		defer ebr.releaseBuf()

		gr, err := gzip.NewReader(bytes.NewReader(ebr.buf))
		require.NoError(t, err)
		defer gr.Close()
		raw, err := io.ReadAll(gr)
		require.NoError(t, err)
		assert.Contains(t, string(raw), `"dup_metric":10}`)
		assert.NotContains(t, string(raw), `"dup_metric":20`)
	})
}

func TestExporter_RequestConsumeStatusCodes(t *testing.T) {
	tests := []struct {
		name          string
		status        int
		body          string
		wantErr       bool
		wantPermanent bool
	}{
		{
			name:   "200 all created",
			status: http.StatusOK,
			body:   `{"items":[{"create":{"status":201}}]}`,
		},
		{
			name:   "200 version conflict is ignored",
			status: http.StatusOK,
			body:   `{"items":[{"create":{"status":409,"error":{"type":"version_conflict_engine_exception","reason":"exists"}}}]}`,
		},
		{
			name:          "200 with 429 item triggers retryable error",
			status:        http.StatusOK,
			body:          `{"items":[{"create":{"status":429,"error":{"type":"es_rejected_execution_exception","reason":"queue full"}}}]}`,
			wantErr:       true,
			wantPermanent: false,
		},
		{
			name:          "400 bad request is permanent",
			status:        http.StatusBadRequest,
			body:          `{"status":400,"error":{"type":"illegal_argument_exception","reason":"bad mapping"}}`,
			wantErr:       true,
			wantPermanent: true,
		},
		{
			name:          "413 entity too large is permanent",
			status:        http.StatusRequestEntityTooLarge,
			wantErr:       true,
			wantPermanent: true,
		},
		{
			name:          "503 service unavailable is retryable",
			status:        http.StatusServiceUnavailable,
			wantErr:       true,
			wantPermanent: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				defer r.Body.Close()
				_, _ = io.Copy(io.Discard, r.Body)
				w.WriteHeader(tc.status)
				if tc.body != "" {
					_, _ = w.Write([]byte(tc.body))
				}
			}))
			defer srv.Close()

			set := exportertest.NewNopSettings(metadata.Type)
			cfg := createDefaultConfig().(*Config)
			cfg.Endpoint = srv.URL
			exp, err := NewExporter(cfg, set)
			require.NoError(t, err)
			require.NoError(t, exp.Start(t.Context(), componenttest.NewNopHost()))
			defer func() { require.NoError(t, exp.Shutdown(t.Context())) }()

			err = exp.requestConsume(t.Context(), &elasticsearchBulkRequests{buf: []byte("dummy"), cnt: 1})
			if !tc.wantErr {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Equal(t, tc.wantPermanent, consumererror.IsPermanent(err))
		})
	}
}

type testHandler struct{}

func (testHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()
	_, _ = io.Copy(io.Discard, r.Body)
	w.WriteHeader(http.StatusOK)
}

type dummyRequest struct{}

func (dummyRequest) ItemsCount() int { return 1 }
func (dummyRequest) BytesSize() int  { return 1 }
func (dummyRequest) MergeSplit(context.Context, int, exporterhelper.RequestSizerType, xexporterhelper.Request) ([]xexporterhelper.Request, error) {
	return nil, nil
}
func (d dummyRequest) OnError(error) xexporterhelper.Request { return d }

func TestElasticsearchBulkRequests_MergeSplit(t *testing.T) {
	t.Run("nil wreq returns self", func(t *testing.T) {
		req := &elasticsearchBulkRequests{buf: []byte("foo"), cnt: 1}

		res, err := req.MergeSplit(t.Context(), 10, exporterhelper.RequestSizerTypeBytes, nil)
		require.NoError(t, err)
		require.Len(t, res, 1)
		assert.Equal(t, req, res[0])
	})

	t.Run("wrong request type returns ErrUnsupported", func(t *testing.T) {
		req := &elasticsearchBulkRequests{buf: []byte("foo"), cnt: 1}
		_, err := req.MergeSplit(t.Context(), 10, exporterhelper.RequestSizerTypeBytes, dummyRequest{})
		require.ErrorIs(t, err, errors.ErrUnsupported)
	})

	t.Run("merge successful when combined size <= maxSize", func(t *testing.T) {
		req1 := &elasticsearchBulkRequests{buf: []byte("foo"), cnt: 1}
		req2 := &elasticsearchBulkRequests{buf: []byte("bar"), cnt: 1}

		res, err := req1.MergeSplit(t.Context(), 6, exporterhelper.RequestSizerTypeBytes, req2)
		require.NoError(t, err)
		require.Len(t, res, 1)
		assert.Equal(t, req1, res[0])
		assert.Equal(t, []byte("foobar"), req1.buf)
		assert.Equal(t, 2, req1.ItemsCount())
		assert.Equal(t, 6, req1.BytesSize())
		req1.releaseBuf()
	})

	t.Run("split required when combined size > maxSize", func(t *testing.T) {
		req1 := &elasticsearchBulkRequests{buf: []byte("foo"), cnt: 1}
		req2 := &elasticsearchBulkRequests{buf: []byte("bar"), cnt: 1}

		res, err := req1.MergeSplit(t.Context(), 5, exporterhelper.RequestSizerTypeBytes, req2)
		require.NoError(t, err)
		require.Len(t, res, 2)
		assert.Equal(t, req1, res[0])
		assert.Equal(t, req2, res[1])
	})

	t.Run("non-bytes sizer does not merge", func(t *testing.T) {
		req1 := &elasticsearchBulkRequests{buf: []byte("foo"), cnt: 1}
		req2 := &elasticsearchBulkRequests{buf: []byte("bar"), cnt: 1}

		res, err := req1.MergeSplit(t.Context(), 100, exporterhelper.RequestSizerTypeItems, req2)
		require.NoError(t, err)
		require.Len(t, res, 2)
	})

	t.Run("merged gzip members decompress cleanly", func(t *testing.T) {
		compress := func(s string) *elasticsearchBulkRequests {
			var b bytes.Buffer
			gz, err := gzip.NewWriterLevel(&b, gzip.BestSpeed)
			require.NoError(t, err)
			_, err = gz.Write([]byte(s))
			require.NoError(t, err)
			require.NoError(t, gz.Close())
			return &elasticsearchBulkRequests{buf: b.Bytes(), cnt: 1}
		}

		req1 := compress("line1\n")
		req2 := compress("line2\n")
		res, err := req1.MergeSplit(t.Context(), 1024, exporterhelper.RequestSizerTypeBytes, req2)
		require.NoError(t, err)
		require.Len(t, res, 1)

		merged := res[0].(*elasticsearchBulkRequests)
		gr, err := gzip.NewReader(bytes.NewReader(merged.buf))
		require.NoError(t, err)
		defer gr.Close()
		out, err := io.ReadAll(gr)
		require.NoError(t, err)
		assert.Equal(t, "line1\nline2\n", string(out))
		merged.releaseBuf()
	})
}

func TestEncoding(t *testing.T) {
	enc := Encoding{}

	t.Run("round trip", func(t *testing.T) {
		orig := &elasticsearchBulkRequests{buf: []byte("payload"), cnt: 3}
		raw, err := enc.Marshal(t.Context(), orig)
		require.NoError(t, err)
		assert.Equal(t, []byte("payload"), raw)

		_, req, err := enc.Unmarshal(raw)
		require.NoError(t, err)
		got := req.(*elasticsearchBulkRequests)
		assert.Equal(t, []byte("payload"), got.buf)
		assert.Equal(t, 1, got.ItemsCount())
	})

	t.Run("errors on invalid inputs", func(t *testing.T) {
		_, err := enc.Marshal(t.Context(), nil)
		require.Error(t, err)

		_, err = enc.Marshal(t.Context(), dummyRequest{})
		require.ErrorIs(t, err, errors.ErrUnsupported)

		_, err = enc.Marshal(t.Context(), &elasticsearchBulkRequests{})
		require.Error(t, err)

		_, _, err = enc.Unmarshal(nil)
		require.Error(t, err)
	})
}

func TestHashMap_OrderIndependent(t *testing.T) {
	m1 := pcommon.NewMap()
	m1.PutStr("a", "1")
	m1.PutInt("b", 2)
	m1.PutDouble("c", 3.5)
	m1.PutBool("d", true)

	m2 := pcommon.NewMap()
	m2.PutBool("d", true)
	m2.PutDouble("c", 3.5)
	m2.PutInt("b", 2)
	m2.PutStr("a", "1")

	assert.Equal(t, hashMap(m1), hashMap(m2))
	assert.NotEqual(t, uint64(0), hashMap(m1))
	assert.Equal(t, uint64(0), hashMap(pcommon.NewMap()))
}

func TestSelector(t *testing.T) {
	t.Run("empty selector returns empty string", func(t *testing.T) {
		sel := newSelector("/_bulk")
		assert.Empty(t, sel.next("/_bulk"))
	})

	t.Run("round robin and custom path", func(t *testing.T) {
		sel := newSelector("/_bulk")
		sel.setupRR([]string{"http://a:9200/", "http://b:9200"})

		assert.Equal(t, "http://a:9200/_bulk", sel.next("/_bulk"))
		assert.Equal(t, "http://b:9200/_bulk", sel.next("/_bulk"))
		assert.Equal(t, "http://a:9200/_health", sel.next("/_health"))
	})

	t.Run("weighted round robin via SetupConf", func(t *testing.T) {
		sel := newSelector("/_bulk")
		conf := `
# comment line
http://node1:9200/ | 3
http://node2:9200 | 1
`
		require.NoError(t, sel.setupConf(conf))
		counts := map[string]int{}
		for range 8 {
			counts[sel.next("/_bulk")]++
		}
		assert.Equal(t, 6, counts["http://node1:9200/_bulk"])
		assert.Equal(t, 2, counts["http://node2:9200/_bulk"])
	})

	t.Run("SetupConf validation errors", func(t *testing.T) {
		sel := newSelector("/_bulk")
		badInputs := []string{
			"",
			"# only comments\n\n",
			"http://node1:9200",
			"not-a-url|50",
			"|50",
			"http://node1:9200|101",
			"http://node1:9200|0",
			"http://node1:9200|abc",
		}
		for _, in := range badInputs {
			assert.Error(t, sel.setupConf(in), "input=%q", in)
		}
	})
}

func TestSafeUint64ToInt64(t *testing.T) {
	assert.Equal(t, int64(42), safeUint64ToInt64(42))
	assert.Equal(t, int64(math.MaxInt64), safeUint64ToInt64(math.MaxUint64))
}
