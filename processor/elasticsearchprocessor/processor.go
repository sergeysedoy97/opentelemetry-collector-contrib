// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package elasticsearchprocessor // import "github.com/sergeysedoy97/opentelemetry-collector-contrib/processor/elasticsearchprocessor"

import (
	"context"
	"math"
	"strconv"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.uber.org/zap"

	"github.com/open-telemetry/opentelemetry-collector-contrib/pkg/expohisto/mapping"
	"github.com/open-telemetry/opentelemetry-collector-contrib/pkg/expohisto/mapping/exponent"
	"github.com/open-telemetry/opentelemetry-collector-contrib/pkg/expohisto/mapping/logarithm"
)

const (
	minExpoScale = -10
	maxExpoScale = 20
)

// scaleMappings caches stateless expohisto mappings for all standard OTel scales [-10, 20].
var scaleMappings = func() [maxExpoScale - minExpoScale + 1]mapping.Mapping {
	var m [maxExpoScale - minExpoScale + 1]mapping.Mapping
	for s := int32(minExpoScale); s <= maxExpoScale; s++ {
		var (
			mp  mapping.Mapping
			err error
		)
		if s > 0 {
			mp, err = logarithm.NewMapping(s)
		} else {
			mp, err = exponent.NewMapping(s)
		}
		if err != nil {
			panic(err)
		}
		m[s-minExpoScale] = mp
	}
	return m
}()

func getMapping(scale int32) (mapping.Mapping, error) {
	if scale >= minExpoScale && scale <= maxExpoScale {
		return scaleMappings[scale-minExpoScale], nil
	}
	if scale > 0 {
		return logarithm.NewMapping(scale)
	}
	return exponent.NewMapping(scale)
}

type pendingStr struct {
	idx   int
	start int
	end   int
}

type lazyGauge struct {
	dps      pmetric.NumberDataPointSlice
	sm       pmetric.ScopeMetrics
	src      pmetric.Metric
	suffix   string
	capacity int
	created  bool
}

func (g *lazyGauge) dataPoints() pmetric.NumberDataPointSlice {
	if !g.created {
		g.dps = appendGaugeMetric(g.sm, g.src, g.suffix, g.capacity)
		g.created = true
	}
	return g.dps
}

type elasticsearchProcessor struct {
	logger *zap.Logger
	config *Config
}

func newProcessor(config *Config, logger *zap.Logger) *elasticsearchProcessor {
	return &elasticsearchProcessor{
		logger: logger,
		config: config,
	}
}

func (p *elasticsearchProcessor) processMetrics(_ context.Context, md pmetric.Metrics) (pmetric.Metrics, error) {
	rms := md.ResourceMetrics()
	for i := range rms.Len() {
		sms := rms.At(i).ScopeMetrics()
		for j := range sms.Len() {
			p.processScopeMetrics(sms.At(j))
		}
	}
	return md, nil
}

func (p *elasticsearchProcessor) processScopeMetrics(sm pmetric.ScopeMetrics) {
	metrics := sm.Metrics()
	origLen := metrics.Len()

	extra := 0
	for i := range origLen {
		switch metrics.At(i).Type() {
		case pmetric.MetricTypeHistogram, pmetric.MetricTypeExponentialHistogram, pmetric.MetricTypeSummary:
			extra++
		}
	}
	if extra == 0 {
		return
	}

	metrics.EnsureCapacity(origLen + extra)
	for i := range origLen {
		metric := metrics.At(i)
		switch metric.Type() {
		case pmetric.MetricTypeHistogram:
			p.processHistogram(metric, sm)
		case pmetric.MetricTypeExponentialHistogram:
			p.processExponentialHistogram(metric, sm)
		case pmetric.MetricTypeSummary:
			p.processSummary(metric, sm)
		}
	}
}

func (p *elasticsearchProcessor) processSummary(metric pmetric.Metric, sm pmetric.ScopeMetrics) {
	srcDPs := metric.Summary().DataPoints()
	dpCount := srcDPs.Len()

	totalNewDPs := 0
	for i := range dpCount {
		dp := srcDPs.At(i)
		if dp.Flags().NoRecordedValue() {
			continue
		}
		totalNewDPs += dp.QuantileValues().Len()
	}
	if totalNewDPs == 0 {
		return
	}

	dstDPs := appendGaugeMetric(sm, metric, p.config.SummaryMetricSuffix, totalNewDPs)
	attrKey := p.config.SummaryMetricAttribute

	var (
		rawBuf       [256]byte
		stackPending [16]pendingStr
	)
	buf := rawBuf[:0]
	pending := stackPending[:0]

	for i := range dpCount {
		srcDP := srcDPs.At(i)
		if srcDP.Flags().NoRecordedValue() {
			continue
		}
		attrs := srcDP.Attributes()
		startTS := srcDP.StartTimestamp()
		ts := srcDP.Timestamp()
		quantiles := srcDP.QuantileValues()

		for j := range quantiles.Len() {
			qv := quantiles.At(j)
			dpIdx := dstDPs.Len()

			newDP := appendNumberDataPoint(dstDPs, attrs, startTS, ts)
			newDP.SetDoubleValue(qv.Value())
			buf, pending = putFloatAttr(newDP, dpIdx, attrKey, qv.Quantile(), buf, pending)
		}
	}

	flushPendingAttrs(dstDPs, attrKey, buf, pending)
}

func (p *elasticsearchProcessor) processHistogram(metric pmetric.Metric, sm pmetric.ScopeMetrics) {
	srcDPs := metric.Histogram().DataPoints()
	dpCount := srcDPs.Len()

	totalNewDPs := 0
	for i := range dpCount {
		dp := srcDPs.At(i)
		if dp.Flags().NoRecordedValue() {
			continue
		}
		bc := dp.BucketCounts()
		eb := dp.ExplicitBounds()
		if bc.Len() == 0 {
			continue
		}
		if bc.Len() != eb.Len()+1 {
			p.logger.Debug("skipping histogram data point with mismatched bucket counts and explicit bounds",
				zap.String("metric", metric.Name()),
				zap.Int("bucket_counts", bc.Len()),
				zap.Int("explicit_bounds", eb.Len()),
			)
			continue
		}
		// NOTE: To emit full Prometheus-compatible cumulative buckets (including +Inf),
		// use `if countNonZeroBuckets(bc) > 0 { totalNewDPs += bc.Len() }` here and remove
		// the `if count == 0 { continue }` guard in the emission loop below.
		totalNewDPs += countNonZeroBuckets(bc)
	}
	if totalNewDPs == 0 {
		return
	}

	dstDPs := appendGaugeMetric(sm, metric, p.config.HistogramMetricSuffix, totalNewDPs)
	attrKey := p.config.HistogramMetricAttribute

	var (
		stackBounds        [32]string
		prevExplicitBounds pcommon.Float64Slice
		hasPrevBounds      bool
	)
	cachedBounds := stackBounds[:0]

	for i := range dpCount {
		srcDP := srcDPs.At(i)
		if srcDP.Flags().NoRecordedValue() {
			continue
		}
		bc := srcDP.BucketCounts()
		eb := srcDP.ExplicitBounds()
		if bc.Len() == 0 || bc.Len() != eb.Len()+1 {
			continue
		}

		if !hasPrevBounds || !float64SliceEqual(prevExplicitBounds, eb) {
			cachedBounds = formatFloat64Slice(eb, cachedBounds[:0])
			prevExplicitBounds = eb
			hasPrevBounds = true
		}

		attrs := srcDP.Attributes()
		startTS := srcDP.StartTimestamp()
		ts := srcDP.Timestamp()
		boundsLen := eb.Len()

		bucketSum := uint64(0)
		for j := range bc.Len() {
			count := bc.At(j)
			if count == 0 {
				continue
			}
			bucketSum = saturatingAddUint64(bucketSum, count)

			boundLabel := "+Inf"
			if j < boundsLen {
				boundLabel = cachedBounds[j]
			}

			newDP := appendNumberDataPoint(dstDPs, attrs, startTS, ts)
			newDP.SetIntValue(clampUint64ToInt64(bucketSum))
			newDP.Attributes().PutStr(attrKey, boundLabel)
		}
	}
}

func (p *elasticsearchProcessor) processExponentialHistogram(metric pmetric.Metric, sm pmetric.ScopeMetrics) {
	srcDPs := metric.ExponentialHistogram().DataPoints()
	dpCount := srcDPs.Len()

	totalNewDPs := 0
	for i := range dpCount {
		dp := srcDPs.At(i)
		if dp.Flags().NoRecordedValue() {
			continue
		}
		if _, err := getMapping(dp.Scale()); err != nil {
			p.logger.Debug("skipping exponential histogram data point with invalid scale",
				zap.String("metric", metric.Name()),
				zap.Int32("scale", dp.Scale()),
				zap.Error(err),
			)
			continue
		}
		if dp.ZeroCount() > 0 {
			totalNewDPs++
		}
		totalNewDPs += countNonZeroBuckets(dp.Positive().BucketCounts())
		totalNewDPs += countNonZeroBuckets(dp.Negative().BucketCounts())
	}
	if totalNewDPs == 0 {
		return
	}

	gauge := lazyGauge{
		sm:       sm,
		src:      metric,
		suffix:   p.config.ExponentialHistogramMetricSuffix,
		capacity: totalNewDPs,
	}
	attrKey := p.config.ExponentialHistogramMetricAttribute

	var (
		rawBuf       [512]byte
		stackPending [64]pendingStr
	)
	buf := rawBuf[:0]
	pending := stackPending[:0]

	for i := range dpCount {
		srcDP := srcDPs.At(i)
		if srcDP.Flags().NoRecordedValue() {
			continue
		}
		m, err := getMapping(srcDP.Scale())
		if err != nil {
			continue
		}

		attrs := srcDP.Attributes()
		startTS := srcDP.StartTimestamp()
		ts := srcDP.Timestamp()

		if zeroCount := srcDP.ZeroCount(); zeroCount > 0 {
			newDP := appendNumberDataPoint(gauge.dataPoints(), attrs, startTS, ts)
			newDP.SetIntValue(clampUint64ToInt64(zeroCount))
			newDP.Attributes().PutStr(attrKey, "0")
		}

		skippedBuckets := 0
		for _, side := range [2]struct {
			buckets pmetric.ExponentialHistogramDataPointBuckets
			negate  bool
		}{
			{buckets: srcDP.Positive(), negate: false},
			{buckets: srcDP.Negative(), negate: true},
		} {
			offset := int64(side.buckets.Offset())
			counts := side.buckets.BucketCounts()

			var (
				prevIdx int64
				prevUB  float64
				hasPrev bool
			)

			for j := range counts.Len() {
				count := counts.At(j)
				if count == 0 {
					continue
				}

				idx := offset + int64(j)
				if idx < math.MinInt32 || idx > math.MaxInt32-1 {
					skippedBuckets++
					hasPrev = false
					continue
				}

				var lowerMag float64
				if hasPrev && idx == prevIdx+1 {
					lowerMag = prevUB
				} else {
					lowerMag, err = m.LowerBoundary(int32(idx))
					if err != nil {
						skippedBuckets++
						hasPrev = false
						continue
					}
				}

				upperMag, err := m.LowerBoundary(int32(idx + 1))
				if err != nil {
					skippedBuckets++
					hasPrev = false
					continue
				}

				prevIdx = idx
				prevUB = upperMag
				hasPrev = true

				midpoint := lowerMag + (upperMag-lowerMag)/2
				if side.negate {
					midpoint = -midpoint
				}

				dstDPs := gauge.dataPoints()
				dpIdx := dstDPs.Len()
				newDP := appendNumberDataPoint(dstDPs, attrs, startTS, ts)
				newDP.SetIntValue(clampUint64ToInt64(count))
				buf, pending = putFloatAttr(newDP, dpIdx, attrKey, midpoint, buf, pending)
			}
		}

		if skippedBuckets > 0 {
			p.logger.Debug("skipped exponential histogram buckets with out-of-range boundaries",
				zap.String("metric", metric.Name()),
				zap.Int32("scale", srcDP.Scale()),
				zap.Int("skipped_buckets", skippedBuckets),
			)
		}
	}

	if gauge.created {
		flushPendingAttrs(gauge.dps, attrKey, buf, pending)
	}
}

func appendGaugeMetric(sm pmetric.ScopeMetrics, src pmetric.Metric, suffix string, dpCapacity int) pmetric.NumberDataPointSlice {
	newMetric := sm.Metrics().AppendEmpty()
	if suffix == "" {
		newMetric.SetName(src.Name())
	} else {
		newMetric.SetName(src.Name() + suffix)
	}
	newMetric.SetDescription(src.Description())
	newMetric.SetUnit(src.Unit())
	if src.Metadata().Len() > 0 {
		src.Metadata().CopyTo(newMetric.Metadata())
	}

	dps := newMetric.SetEmptyGauge().DataPoints()
	dps.EnsureCapacity(dpCapacity)
	return dps
}

func appendNumberDataPoint(
	dstDPs pmetric.NumberDataPointSlice,
	srcAttrs pcommon.Map,
	startTS, ts pcommon.Timestamp,
) pmetric.NumberDataPoint {
	newDP := dstDPs.AppendEmpty()
	newDP.SetStartTimestamp(startTS)
	newDP.SetTimestamp(ts)

	oldLen := srcAttrs.Len()
	attrs := newDP.Attributes()
	attrs.EnsureCapacity(oldLen + 1)
	if oldLen > 0 {
		srcAttrs.CopyTo(attrs)
	}
	return newDP
}

func putFloatAttr(
	dp pmetric.NumberDataPoint,
	dpIdx int,
	attrKey string,
	v float64,
	buf []byte,
	pending []pendingStr,
) ([]byte, []pendingStr) {
	if s, ok := commonFloatStr(v); ok {
		dp.Attributes().PutStr(attrKey, s)
		return buf, pending
	}
	start := len(buf)
	buf = strconv.AppendFloat(buf, v, 'g', -1, 64)
	pending = append(pending, pendingStr{idx: dpIdx, start: start, end: len(buf)})
	return buf, pending
}

func flushPendingAttrs(dps pmetric.NumberDataPointSlice, attrKey string, buf []byte, pending []pendingStr) {
	if len(pending) == 0 {
		return
	}
	packed := string(buf)
	for _, item := range pending {
		dps.At(item.idx).Attributes().PutStr(attrKey, packed[item.start:item.end])
	}
}

func countNonZeroBuckets(counts pcommon.UInt64Slice) int {
	n := 0
	for i := range counts.Len() {
		if counts.At(i) != 0 {
			n++
		}
	}
	return n
}

// float64SliceEqual compares two pcommon.Float64Slices in-place without calling AsRaw(),
// which clones and heap-allocates a new []float64 slice in pdata.
func float64SliceEqual(a, b pcommon.Float64Slice) bool {
	if a.Len() != b.Len() {
		return false
	}
	for i := range a.Len() {
		if a.At(i) != b.At(i) {
			return false
		}
	}
	return true
}

func formatFloat64Slice(vals pcommon.Float64Slice, dst []string) []string {
	n := vals.Len()
	if cap(dst) < n {
		dst = make([]string, n)
	} else {
		dst = dst[:n]
	}

	var (
		rawBuf       [256]byte
		stackPending [32]pendingStr
	)
	buf := rawBuf[:0]
	pending := stackPending[:0]

	for i := range n {
		v := vals.At(i)
		if s, ok := commonFloatStr(v); ok {
			dst[i] = s
			continue
		}
		start := len(buf)
		buf = strconv.AppendFloat(buf, v, 'g', -1, 64)
		pending = append(pending, pendingStr{idx: i, start: start, end: len(buf)})
	}

	if len(pending) > 0 {
		packed := string(buf)
		for _, item := range pending {
			dst[item.idx] = packed[item.start:item.end]
		}
	}
	return dst
}

// commonFloatStr returns compile-time string literals for standard OTel/Prometheus
// explicit bounds, quantiles, and small midpoints, avoiding heap allocations.
func commonFloatStr(v float64) (string, bool) {
	switch v {
	case 0:
		if math.Signbit(v) {
			return "-0", true
		}
		return "0", true
	case 0.005:
		return "0.005", true
	case 0.01:
		return "0.01", true
	case 0.025:
		return "0.025", true
	case 0.05:
		return "0.05", true
	case 0.075:
		return "0.075", true
	case 0.1:
		return "0.1", true
	case 0.25:
		return "0.25", true
	case 0.5:
		return "0.5", true
	case 0.75:
		return "0.75", true
	case 0.9:
		return "0.9", true
	case 0.95:
		return "0.95", true
	case 0.99:
		return "0.99", true
	case 0.999:
		return "0.999", true
	case 1:
		return "1", true
	case 1.5:
		return "1.5", true
	case -1.5:
		return "-1.5", true
	case 2.5:
		return "2.5", true
	case -2.5:
		return "-2.5", true
	case 5:
		return "5", true
	case 7.5:
		return "7.5", true
	case 10:
		return "10", true
	case 25:
		return "25", true
	case 50:
		return "50", true
	case 75:
		return "75", true
	case 100:
		return "100", true
	case 250:
		return "250", true
	case 500:
		return "500", true
	case 750:
		return "750", true
	case 1000:
		return "1000", true
	case 2500:
		return "2500", true
	case 5000:
		return "5000", true
	case 7500:
		return "7500", true
	case 10000:
		return "10000", true
	default:
		return "", false
	}
}

func saturatingAddUint64(a, b uint64) uint64 {
	if a > math.MaxUint64-b {
		return math.MaxUint64
	}
	return a + b
}

func clampUint64ToInt64(v uint64) int64 {
	if v > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(v)
}
