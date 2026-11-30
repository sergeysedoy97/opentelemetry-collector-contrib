// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package elasticsearchtsdsexporter // import "github.com/sergeysedoy97/opentelemetry-collector-contrib/exporter/elasticsearchtsdsexporter"

import (
	"bytes"
	"context"
	"errors"
	"io"
	"maps"
	"math"
	"math/bits"
	"math/rand/v2"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/bytedance/sonic"
	"github.com/cespare/xxhash/v2"
	"github.com/klauspost/compress/gzip"
	"github.com/sergeysedoy97/opentelemetry-collector-contrib/exporter/elasticsearchtsdsexporter/internal/metadata"
	"github.com/sergeysedoy97/opentelemetry-collector-contrib/extension/oneconfextension"
	"gitlab.rip/golang/platform-tech-services/one_configuration"
	"gitlab.rip/platform/go-starter/v3/oneconf"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/exporter"
	"go.opentelemetry.io/collector/exporter/exporterhelper"
	"go.opentelemetry.io/collector/exporter/exporterhelper/xexporterhelper"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	semconv "go.opentelemetry.io/otel/semconv/v1.40.0"
	"go.uber.org/zap"
)

const (
	// dataStreamDataset is the OTel attribute key used to override the Elasticsearch data stream dataset.
	dataStreamDataset = "data_stream.dataset"
	// dataStreamNamespace is the OTel attribute key used to override the Elasticsearch data stream namespace.
	dataStreamNamespace = "data_stream.namespace"

	defaultDataset   = "otelcol.v1"
	defaultNamespace = "garbage"

	oneConfProperty = "internal.elasticsearchexporter"
	maxWeight       = 100

	// Pool and cache bounds prevent rare oversized bursts from permanently inflating memory.
	initialBufCap            = 32 * 1024
	initialSeriesCap         = 8
	chunkBufSize             = 8192
	maxPooledBufCap          = 512 * 1024
	maxPooledBatchSize       = 4 * 1024 * 1024
	maxPooledBulkItems       = 4096
	maxResponseBytes         = 16 * 1024 * 1024
	maxPooledDPGMapLen       = 4096
	maxPooledSeenMapLen      = 1024
	maxPooledMetricSlice     = 2048
	maxPooledSeriesSlice     = 256
	maxCachedDataStreams     = 4096
	maxCachedDocErrors       = 256
	maxCachedStatusCodes     = 64
	maxConsecutiveEmptyReads = 100

	// smallDedupLimit switches attribute and metric-name deduplication from a stack array to rs.seenMap.
	smallDedupLimit = 16

	// SplitMix64 mixing constants for order-independent and structured hashing.
	primeGolden64 = 0x9e3779b97f4a7c15
	primeMix1     = 0xbf58476d1ce4e5b9
	primeMix2     = 0x94d049bb133111eb

	errTypeVersionConflict = "version_conflict_engine_exception"

	jsonKeySep    = "\":"
	jsonKeyStrSep = "\":\""
	hexDigits     = "0123456789abcdef"

	// Elasticsearch TSDS dynamic template type identifiers.
	dynTemplateGaugeDouble  = "gauge_double"
	dynTemplateGaugeLong    = "gauge_long"
	dynTemplateHistogram    = "histogram"
	dynTemplateExpHistogram = "exponential_histogram"

	// Precomputed JSON fragments for zero-reflection Elasticsearch TSDS _bulk NDJSON output.
	// Each DataPointGroup emits two newline-delimited JSON lines:
	//   Line 1 (action): {"create":{"_index":"metrics-<dataset>-<namespace>","dynamic_templates":{"metrics.<name>":"<type>",...}}}
	//   Line 2 (source): {"@timestamp":<ms>,"data_stream":{"type":"metrics","dataset":"...","namespace":"..."},"attributes":{...},"resource":{"attributes":{...}},"scope":{"attributes":{...},"name":"...","version":"..."},"metrics":{...},"_metric_names_hash":"<hex>"}
	jsonActionIndexPrefix   = "{\"create\":{\"_index\":\"metrics-"
	jsonDynamicTemplates    = "\",\"dynamic_templates\":{"
	jsonMetricFieldPrefix   = "\"metrics."
	jsonTimestampPrefix     = "}}}\n{\"@timestamp\":"
	jsonDataStreamDataset   = ",\"data_stream\":{\"type\":\"metrics\",\"dataset\":\""
	jsonDataStreamNamespace = "\",\"namespace\":\""
	jsonAttributes          = "\"},\"attributes\":{"
	jsonResourceAttributes  = "},\"resource\":{\"attributes\":{"
	jsonScopeAttributes     = "}},\"scope\":{\"attributes\":{"
	jsonScopeName           = "},\"name\":\""
	jsonScopeVersion        = "\",\"version\":\""
	jsonMetrics             = "\"},\"metrics\":{"
	jsonMetricNamesHash     = ",\"_metric_names_hash\":\""
	jsonDocSuffix           = "}\n"
	jsonHistValues          = "{\"values\":["
	jsonHistCounts          = "],\"counts\":["
	jsonHistSuffix          = "]}"
	jsonExpHistScale        = "{\"scale\":"
	jsonExpHistSum          = ",\"sum\":"
	jsonExpHistMin          = ",\"min\":"
	jsonExpHistMax          = ",\"max\":"
	jsonExpHistZeroThresh   = ",\"zero\":{\"threshold\":"
	jsonExpHistZeroCount    = ",\"count\":"
	jsonExpHistPositive     = ",\"positive\":{\"indices\":["
	jsonExpHistNegative     = ",\"negative\":{\"indices\":["
)

// Size classes for gzip bulk payload buffers. Keeping small requestConverter buffers separate
// from larger MergeSplit buffers prevents MergeSplit from pulling undersized slices and reallocating.
var (
	batchBufClasses = [...]int{
		initialBufCap,      // 32 KiB
		128 * 1024,         // 128 KiB
		512 * 1024,         // 512 KiB
		maxPooledBatchSize, // 4 MiB
	}
	batchBufPools [len(batchBufClasses)]sync.Pool
)

func init() {
	for i, classCap := range batchBufClasses {
		batchBufPools[i] = sync.Pool{New: func() any {
			b := make([]byte, 0, classCap)
			return &b
		}}
	}
}

func getBatchBuf(minCap int) *[]byte {
	for i, classCap := range batchBufClasses {
		if minCap <= classCap {
			bp := batchBufPools[i].Get().(*[]byte)
			if cap(*bp) < minCap {
				*bp = make([]byte, 0, classCap)
			}
			return bp
		}
	}
	b := make([]byte, 0, minCap)
	return &b
}

func putBatchBuf(bp *[]byte) {
	if bp == nil {
		return
	}
	c := cap(*bp)
	if c > maxPooledBatchSize {
		return
	}
	for i := len(batchBufClasses) - 1; i >= 0; i-- {
		if c >= batchBufClasses[i] {
			*bp = (*bp)[:0]
			batchBufPools[i].Put(bp)
			return
		}
	}
}

var (
	respBufPool = &sync.Pool{New: func() any {
		return bytes.NewBuffer(make([]byte, 0, initialBufCap))
	}}
	gzipPool = &sync.Pool{New: func() any {
		z, _ := gzip.NewWriterLevel(io.Discard, gzip.BestSpeed)
		return z
	}}
	requestStatePool = &sync.Pool{New: func() any {
		return &requestState{
			dph2idx:           make(map[dataPointHash]int, 64),
			seenMap:           make(map[string]struct{}, 64),
			dpgs:              make([]dataPointGroup, 0, 64),
			sortedMetricSlice: make([]string, 0, 64),
			dsCounters:        make([]dsBatchCounter, 0, 8),
		}
	}}
	bulkItemsPool = &sync.Pool{New: func() any {
		return &bulkItems{
			Items: make([]bulkItem, 0, 256),
		}
	}}
	bodyCloserPool = &sync.Pool{New: func() any {
		return &pooledBodyCloser{Reader: bytes.NewReader(nil)}
	}}

	headerContentType     = []string{"application/x-ndjson"}
	headerContentEncoding = []string{"gzip"}

	bulkRespPrefix      = []byte(`{"items":[`)
	bulkRespCreatedItem = []byte(`{"create":{"status":201}}`)
	bulkRespSuffix      = []byte(`]}`)

	errBulkRetry = errors.New("elasticsearch bulk request contains retryable item errors")

	attrNum    = attribute.String("type", "number")
	attrHis    = attribute.String("type", "histogram")
	attrExpHis = attribute.String("type", "exponential_histogram")

	attrEmpty = semconv.ErrorTypeKey.String("datapoint_empty")
	attrDup   = semconv.ErrorTypeKey.String("datapoint_duplicate")
	attrRetry = semconv.ErrorTypeKey.String("document_retry")

	attrOK         = semconv.HTTPResponseStatusCodeKey.Int(http.StatusOK)
	attrCreated    = semconv.HTTPResponseStatusCodeKey.Int(http.StatusCreated)
	attrBadRequest = semconv.HTTPResponseStatusCodeKey.Int(http.StatusBadRequest)
)

func getRespBuf() *bytes.Buffer {
	b := respBufPool.Get().(*bytes.Buffer)
	b.Reset()
	return b
}

func putRespBuf(b *bytes.Buffer) {
	if b != nil && b.Cap() <= maxPooledBufCap {
		respBufPool.Put(b)
	}
}

// sliceWriter appends compressed bytes directly into a pooled slice without a bytes.Buffer wrapper.
type sliceWriter struct {
	buf []byte
}

func (sw *sliceWriter) Write(p []byte) (int, error) {
	sw.buf = append(sw.buf, p...)
	return len(p), nil
}

// chunkWriter coalesces small NDJSON token writes into an inline 8 KiB buffer before flushing
// to dst (the pooled gzip.Writer). Once a write error occurs, subsequent writes become no-ops
// and the sticky error is returned by Flush.
type chunkWriter struct {
	dst io.Writer
	err error
	n   int
	buf [chunkBufSize]byte
}

func (cw *chunkWriter) Reset(dst io.Writer) {
	cw.dst = dst
	cw.err = nil
	cw.n = 0
}

func (cw *chunkWriter) Flush() error {
	if cw.err != nil {
		return cw.err
	}
	if cw.n == 0 {
		return nil
	}
	n, err := cw.dst.Write(cw.buf[:cw.n])
	if n < cw.n && err == nil {
		err = io.ErrShortWrite
	}
	cw.n = 0
	cw.err = err
	return err
}

func (cw *chunkWriter) writeByte(c byte) {
	if cw.err != nil {
		return
	}
	if cw.n == len(cw.buf) && cw.Flush() != nil {
		return
	}
	cw.buf[cw.n] = c
	cw.n++
}

func (cw *chunkWriter) WriteByte(c byte) error {
	cw.writeByte(c)
	return cw.err
}

func (cw *chunkWriter) WriteString(s string) {
	if cw.err != nil {
		return
	}
	for s != "" {
		if cw.n == len(cw.buf) && cw.Flush() != nil {
			return
		}
		copied := copy(cw.buf[cw.n:], s)
		cw.n += copied
		s = s[copied:]
	}
}

func (cw *chunkWriter) Write(p []byte) {
	if cw.err != nil {
		return
	}
	for len(p) > 0 {
		if cw.n == len(cw.buf) && cw.Flush() != nil {
			return
		}
		copied := copy(cw.buf[cw.n:], p)
		cw.n += copied
		p = p[copied:]
	}
}

// pooledBodyCloser adapts a *bytes.Reader to io.ReadCloser without allocating via io.NopCloser
// and tracks whether net/http has finished reading and closed the request body.
type pooledBodyCloser struct {
	*bytes.Reader
	closed atomic.Bool
}

func (p *pooledBodyCloser) Close() error {
	p.closed.Store(true)
	return nil
}

// cowCache is a bounded, lock-free-read copy-on-write map for hot telemetry option lookups.
type cowCache[K comparable, V any] struct {
	ptr        atomic.Pointer[map[K]V]
	maxEntries int
	mu         sync.Mutex
}

func (c *cowCache[K, V]) init(initialCap, maxEntries int) {
	c.maxEntries = maxEntries
	m := make(map[K]V, initialCap)
	c.ptr.Store(&m)
}

func (c *cowCache[K, V]) get(k K) (V, bool) {
	if m := c.ptr.Load(); m != nil {
		v, ok := (*m)[k]
		return v, ok
	}
	var zero V
	return zero, false
}

func (c *cowCache[K, V]) getOrStore(lookupKey K, build func() (K, V)) V {
	c.mu.Lock()
	defer c.mu.Unlock()

	cur := c.ptr.Load()
	if cur != nil {
		if v, ok := (*cur)[lookupKey]; ok {
			return v
		}
	}

	storeKey, val := build()
	var next map[K]V
	if cur == nil || len(*cur) >= c.maxEntries {
		next = make(map[K]V, min(64, c.maxEntries))
	} else {
		next = make(map[K]V, len(*cur)+1)
		maps.Copy(next, *cur)
	}
	next[storeKey] = val
	c.ptr.Store(&next)
	return val
}

// selectorState holds an immutable snapshot of endpoints, pre-parsed URLs, and their round-robin schedule.
type selectorState struct {
	urls           []string
	fullURLs       []string
	parsedFullURLs []*url.URL
	seq            []int
	seqLen         int
}

// selector performs lock-free round-robin and smooth weighted round-robin endpoint selection.
type selector struct {
	state       atomic.Pointer[selectorState]
	unsubscribe oneconf.UnsubscribeFunc
	path        string
	index       atomic.Uint64
	mutex       sync.Mutex
}

// newSelector initializes a Selector precomputing full URLs for the default path.
func newSelector(path string) *selector {
	return &selector{path: path}
}

func (cs *selector) nextTarget() (*selectorState, int) {
	state := cs.state.Load()
	if state == nil || state.seqLen == 0 {
		return nil, 0
	}
	idx := state.seq[(cs.index.Add(1)-1)%uint64(state.seqLen)]
	return state, idx
}

// next returns the next target endpoint URL string with path appended.
func (cs *selector) next(path string) string {
	state, idx := cs.nextTarget()
	if state == nil {
		return ""
	}
	if path == cs.path {
		return state.fullURLs[idx]
	}
	return state.urls[idx] + path
}

// nextParsed returns the pre-parsed *url.URL template for the default bulk path.
// Callers passing the URL to http.Client.Do MUST shallow-copy the value (*u) to avoid
// concurrent mutation by RoundTripper middlewares.
func (cs *selector) nextParsed() *url.URL {
	state, idx := cs.nextTarget()
	if state == nil {
		return nil
	}
	return state.parsedFullURLs[idx]
}

// setupConf parses newline-delimited "url|weight" entries and atomically updates the routing table.
func (cs *selector) setupConf(v string) error {
	if v == "" {
		return errors.New("value cannot be empty")
	}

	var (
		sumWeight int
		weights   []int
		urls      []string
	)
	for s := range strings.SplitSeq(v, "\n") {
		line := strings.TrimSpace(s)
		if line == "" || line[0] == '#' {
			continue
		}
		strURL, strWeight, found := strings.Cut(line, "|")
		if !found {
			return errors.New("endpoint weight must be defined")
		}
		trimmedURL := strings.TrimRight(strings.TrimSpace(strURL), "/")
		u, err := url.Parse(trimmedURL)
		if err != nil {
			return err
		}
		if u.Scheme == "" || u.Host == "" {
			return errors.New("endpoint URL must include scheme and host")
		}
		parsedWeight, err := strconv.ParseUint(strings.TrimSpace(strWeight), 10, 16)
		if err != nil {
			return err
		}
		if parsedWeight > maxWeight {
			return errors.New("endpoint weight must be between 0 and 100")
		}
		weight := int(parsedWeight)
		sumWeight += weight
		weights = append(weights, weight)
		urls = append(urls, trimmedURL)
	}

	count := len(weights)
	if count == 0 {
		return errors.New("endpoints count is zero")
	}
	if sumWeight == 0 {
		return errors.New("endpoints weight sum cannot be zero")
	}

	rand.Shuffle(count, func(i, j int) {
		weights[i], weights[j] = weights[j], weights[i]
		urls[i], urls[j] = urls[j], urls[i]
	})

	if sumWeight == maxWeight*count {
		cs.setupRR(urls)
	} else {
		cs.setupWRR(urls, weights, sumWeight)
	}
	return nil
}

// setupWRR builds a smooth weighted round-robin schedule from urls and their weights
// so traffic is evenly interleaved rather than bursty. It does not mutate the caller's slices.
func (cs *selector) setupWRR(urls []string, weights []int, sumWeight int) {
	cs.mutex.Lock()
	defer cs.mutex.Unlock()

	n := min(len(urls), len(weights))
	if n == 0 {
		return
	}

	actualSum := 0
	for _, w := range weights[:n] {
		if w > 0 {
			actualSum += w
		}
	}
	if actualSum == 0 {
		return
	}

	targetLen := actualSum
	if sumWeight > 0 && sumWeight < actualSum {
		targetLen = sumWeight
	}

	current := make([]int, n)
	seq := make([]int, 0, targetLen)
	for range targetLen {
		bestIdx := -1
		for i, w := range weights[:n] {
			if w <= 0 {
				continue
			}
			current[i] += w
			if bestIdx == -1 || current[i] > current[bestIdx] {
				bestIdx = i
			}
		}
		current[bestIdx] -= actualSum
		seq = append(seq, bestIdx)
	}

	cs.storeSchedule(urls[:n], seq)
}

// setupRR builds an equal-weight round-robin schedule from urls.
func (cs *selector) setupRR(urls []string) {
	cs.mutex.Lock()
	defer cs.mutex.Unlock()

	seq := make([]int, len(urls))
	for i := range seq {
		seq[i] = i
	}
	cs.storeSchedule(urls, seq)
}

func (cs *selector) storeSchedule(urls []string, seq []int) {
	trimURLs := make([]string, len(urls))
	fullURLs := make([]string, len(urls))
	parsedURLs := make([]*url.URL, len(urls))

	for i, raw := range urls {
		trimmed := strings.TrimRight(raw, "/")
		full := trimmed + cs.path
		parsed, _ := url.Parse(full)

		trimURLs[i] = trimmed
		fullURLs[i] = full
		parsedURLs[i] = parsed
	}

	cs.state.Store(&selectorState{
		urls:           trimURLs,
		fullURLs:       fullURLs,
		parsedFullURLs: parsedURLs,
		seq:            seq,
		seqLen:         len(seq),
	})
	cs.index.Store(0)
}

// setUnsub registers the dynamic configuration unsubscribe callback under cs.mutex.
func (cs *selector) setUnsub(fn oneconf.UnsubscribeFunc) {
	cs.mutex.Lock()
	defer cs.mutex.Unlock()
	if cs.unsubscribe != nil {
		cs.unsubscribe()
	}
	cs.unsubscribe = fn
}

// unsub detaches any active dynamic configuration listener.
func (cs *selector) unsub() {
	cs.mutex.Lock()
	defer cs.mutex.Unlock()
	if cs.unsubscribe != nil {
		cs.unsubscribe()
		cs.unsubscribe = nil
	}
}

// elasticsearchBulkRequests wraps gzip-compressed NDJSON bulk payload bytes and document count
// for batching via xexporterhelper. Multiple requests can be concatenated directly because
// RFC 1952 permits concatenated gzip members. size is tracked separately so BytesSize stays
// accurate even after releaseBuf returns the underlying byte slice to the pool.
type elasticsearchBulkRequests struct {
	poolBuf *[]byte
	buf     []byte
	size    int
	cnt     int
}

// ItemsCount returns the number of Elasticsearch bulk documents in this request.
func (ebr *elasticsearchBulkRequests) ItemsCount() int {
	return ebr.cnt
}

// BytesSize returns the gzip-compressed NDJSON byte length of the bulk payload.
func (ebr *elasticsearchBulkRequests) BytesSize() int {
	return ebr.size
}

// OnError returns the request unchanged for retry handling.
func (ebr *elasticsearchBulkRequests) OnError(error) xexporterhelper.Request {
	return ebr
}

// MergeSplit concatenates wreq into ebr when using byte-based sizing and the combined payload
// fits within maxSize, reusing size-tiered pooled buffers to avoid reallocations.
func (ebr *elasticsearchBulkRequests) MergeSplit(
	_ context.Context,
	maxSize int,
	sizerType exporterhelper.RequestSizerType,
	wreq xexporterhelper.Request,
) ([]xexporterhelper.Request, error) {
	if wreq == nil {
		return []xexporterhelper.Request{ebr}, nil
	}

	ebrExtra, ok := wreq.(*elasticsearchBulkRequests)
	if !ok {
		return nil, errors.ErrUnsupported
	}
	if ebr == ebrExtra {
		return []xexporterhelper.Request{ebr}, nil
	}

	combined := len(ebr.buf) + len(ebrExtra.buf)
	if sizerType != exporterhelper.RequestSizerTypeBytes || combined > maxSize {
		return []xexporterhelper.Request{ebr, ebrExtra}, nil
	}

	ebr.appendPayload(ebrExtra.buf, combined, maxSize)
	ebr.size = combined
	ebr.cnt += ebrExtra.cnt
	ebrExtra.releaseBuf()
	return []xexporterhelper.Request{ebr}, nil
}

func (ebr *elasticsearchBulkRequests) appendPayload(extra []byte, combined, maxSize int) {
	if ebr.poolBuf != nil && cap(ebr.buf) >= combined {
		ebr.buf = append(ebr.buf, extra...)
		*ebr.poolBuf = ebr.buf
		return
	}

	targetCap := combined
	if targetCap < maxSize {
		targetCap = min(maxSize, max(combined*2, initialBufCap))
	}

	if targetCap <= maxPooledBatchSize {
		bp := getBatchBuf(targetCap)
		nb := (*bp)[:0]
		nb = append(nb, ebr.buf...)
		nb = append(nb, extra...)
		ebr.releaseBuf()
		*bp = nb
		ebr.buf = nb
		ebr.poolBuf = bp
		return
	}

	nb := make([]byte, 0, targetCap)
	nb = append(nb, ebr.buf...)
	nb = append(nb, extra...)
	ebr.releaseBuf()
	ebr.buf = nb
}

func (ebr *elasticsearchBulkRequests) releaseBuf() {
	if ebr.poolBuf == nil {
		ebr.buf = nil
		return
	}
	bp := ebr.poolBuf
	ebr.poolBuf = nil
	*bp = ebr.buf
	ebr.buf = nil
	putBatchBuf(bp)
}

// releaseOrDetach recycles the backing buffer when safeToPool is true; otherwise it detaches
// slice references so an in-flight net/http transport writeLoop cannot race with pool reuse.
func (ebr *elasticsearchBulkRequests) releaseOrDetach(safeToPool bool) {
	if safeToPool {
		ebr.releaseBuf()
		return
	}
	ebr.poolBuf = nil
	ebr.buf = nil
}

// Encoding implements xexporterhelper.QueueBatchEncoding for persistent queue serialization.
type Encoding struct{}

// Unmarshal reconstructs an ElasticsearchBulkRequests from raw serialized bytes.
func (Encoding) Unmarshal(buf []byte) (context.Context, xexporterhelper.Request, error) {
	if buf == nil {
		return context.Background(), nil, errors.New("unmarshal: buf cannot be nil")
	}
	return context.Background(), &elasticsearchBulkRequests{
		buf:  buf,
		size: len(buf),
		cnt:  1,
	}, nil
}

// Marshal returns the raw byte slice representing wreq for persistent queue storage.
func (Encoding) Marshal(_ context.Context, wreq xexporterhelper.Request) ([]byte, error) {
	if wreq == nil {
		return nil, errors.New("marshal: wreq cannot be nil")
	}
	ebr, ok := wreq.(*elasticsearchBulkRequests)
	if !ok {
		return nil, errors.ErrUnsupported
	}
	if ebr.buf == nil {
		return nil, errors.New("marshal: buf cannot be nil")
	}
	return ebr.buf, nil
}

// bulkError represents an individual item or top-level error returned by the Elasticsearch _bulk API.
type bulkError struct {
	Error struct {
		Reason string `json:"reason"`
		Type   string `json:"type"`
	} `json:"error"`
	Status int `json:"status"`
}

// bulkItem represents a single create operation result in an Elasticsearch _bulk response.
type bulkItem struct {
	Create bulkError `json:"create"`
}

// bulkItems models the filtered JSON response from Elasticsearch's _bulk API.
type bulkItems struct {
	Items []bulkItem `json:"items"`
}

// dataStream identifies the target Elasticsearch metrics data stream (metrics-<dataset>-<namespace>).
type dataStream struct {
	dataset   string
	namespace string
}

// Update overrides dataset and/or namespace from non-empty string attributes in m.
func (ds dataStream) Update(m pcommon.Map) dataStream {
	if v, ok := m.Get(dataStreamDataset); ok && v.Type() == pcommon.ValueTypeStr {
		if s := v.Str(); s != "" {
			ds.dataset = s
		}
	}
	if v, ok := m.Get(dataStreamNamespace); ok && v.Type() == pcommon.ValueTypeStr {
		if s := v.Str(); s != "" {
			ds.namespace = s
		}
	}
	return ds
}

// dataPointHash uniquely keys a TSDS document within a batch by resource, scope,
// datapoint attributes, and millisecond timestamp.
type dataPointHash struct {
	resourceHash uint64
	scopeHash    uint64
	dpHash       uint64
	ts           uint64
}

// dsMetrics holds pre-allocated OTel metric AddOptions scoped to a specific DataStream.
type dsMetrics struct {
	dpNumEmpty   [1]metric.AddOption
	dpNumDup     [1]metric.AddOption
	dpNum        [1]metric.AddOption
	dpHisDup     [1]metric.AddOption
	dpHis        [1]metric.AddOption
	dpExpHisDup  [1]metric.AddOption
	dpExpHis     [1]metric.AddOption
	docsReceived [1]metric.AddOption
}

type dsBatchCounter struct {
	dsm       *dsMetrics
	numEmpty  int64
	numDup    int64
	num       int64
	hisDup    int64
	his       int64
	expHisDup int64
	expHis    int64
	docs      int64
}

type docErrKey struct {
	errType string
	status  int
}

type namedNDP struct {
	dp        pmetric.NumberDataPoint
	name      string
	duplicate bool
}

type namedHDP struct {
	dp        pmetric.HistogramDataPoint
	name      string
	duplicate bool
}

type namedEHDP struct {
	dp        pmetric.ExponentialHistogramDataPoint
	name      string
	duplicate bool
}

// dataPointGroup aggregates all metric series sharing identical resource, scope, datapoint attributes,
// and millisecond timestamp so they can be merged into a single Elasticsearch TSDS document.
//
// All pdata handles reference the caller's incoming pmetric.Metrics buffer and MUST be cleared in
// Reset so pooled RequestState arenas never pin request memory.
type dataPointGroup struct {
	resourceMap  pcommon.Map
	scopeMap     pcommon.Map
	dpMap        pcommon.Map
	metrics      *dsMetrics
	dataStream   dataStream
	scopeName    string
	scopeVersion string
	ndps         []namedNDP
	hdps         []namedHDP
	ehdps        []namedEHDP
	ts           uint64
}

// Reset clears all pdata references while preserving backing slice capacity up to maxPooledSeriesSlice.
func (dpg *dataPointGroup) Reset() {
	dpg.ndps = resetSeriesSlice(dpg.ndps)
	dpg.hdps = resetSeriesSlice(dpg.hdps)
	dpg.ehdps = resetSeriesSlice(dpg.ehdps)

	dpg.resourceMap = pcommon.Map{}
	dpg.scopeMap = pcommon.Map{}
	dpg.dpMap = pcommon.Map{}
	dpg.metrics = nil
	dpg.dataStream = dataStream{}
	dpg.scopeName = ""
	dpg.scopeVersion = ""
	dpg.ts = 0
}

// nameDeduplicator deduplicates attribute keys or metric names using a stack array for small sets
// and a pooled map on RequestState when cardinality exceeds smallDedupLimit.
type nameDeduplicator struct {
	seenMap map[string]struct{}
	small   [smallDedupLimit]string
	count   int
}

func (d *nameDeduplicator) init(rs *requestState, maxItems int) {
	if maxItems > smallDedupLimit {
		clear(rs.seenMap)
		d.seenMap = rs.seenMap
	}
}

func (d *nameDeduplicator) seen(name string) bool {
	if d.seenMap != nil {
		if _, exists := d.seenMap[name]; exists {
			return true
		}
		d.seenMap[name] = struct{}{}
		return false
	}
	for i := range d.count {
		if d.small[i] == name {
			return true
		}
	}
	d.small[d.count] = name
	d.count++
	return false
}

// requestState holds per-request scratch buffers, arena storage, maps, and hasher reused via sync.Pool.
type requestState struct {
	dph2idx           map[dataPointHash]int
	seenMap           map[string]struct{}
	dpgs              []dataPointGroup
	sortedMetricSlice []string
	dsCounters        []dsBatchCounter
	sw                sliceWriter
	cw                chunkWriter
	digest            xxhash.Digest
	stash             [64]byte
}

// reset clears maps, arena slots, and slices while retaining allocated capacity up to configured caps.
func (rs *requestState) reset() {
	for i := range rs.dpgs {
		rs.dpgs[i].Reset()
	}
	if cap(rs.dpgs) > maxPooledDPGMapLen {
		rs.dpgs = make([]dataPointGroup, 0, 64)
	} else {
		rs.dpgs = rs.dpgs[:0]
	}

	if len(rs.dph2idx) > maxPooledDPGMapLen {
		rs.dph2idx = make(map[dataPointHash]int, 64)
	} else {
		clear(rs.dph2idx)
	}

	if len(rs.seenMap) > maxPooledSeenMapLen {
		rs.seenMap = make(map[string]struct{}, 64)
	} else {
		clear(rs.seenMap)
	}

	clear(rs.sortedMetricSlice)
	if cap(rs.sortedMetricSlice) > maxPooledMetricSlice {
		rs.sortedMetricSlice = make([]string, 0, 64)
	} else {
		rs.sortedMetricSlice = rs.sortedMetricSlice[:0]
	}

	clear(rs.dsCounters)
	rs.dsCounters = rs.dsCounters[:0]

	rs.cw.Reset(io.Discard)
	rs.sw.buf = nil
}

func (rs *requestState) getDSCounter(dsm *dsMetrics) *dsBatchCounter {
	for i := range rs.dsCounters {
		if rs.dsCounters[i].dsm == dsm {
			return &rs.dsCounters[i]
		}
	}
	rs.dsCounters = append(rs.dsCounters, dsBatchCounter{dsm: dsm})
	return &rs.dsCounters[len(rs.dsCounters)-1]
}

// writeFloat formats asDouble into w, ensuring a decimal point is always present so Elasticsearch
// dynamic templates map whole-number floats as double rather than long. Non-finite values become 0.0.
func (rs *requestState) writeFloat(w *chunkWriter, asDouble float64) {
	if math.IsInf(asDouble, 0) || math.IsNaN(asDouble) {
		w.WriteString("0.0")
		return
	}

	head := strconv.AppendFloat(rs.stash[:0], asDouble, 'g', -1, 64)
	eAt := len(head)
	for i, c := range head {
		if c == '.' {
			w.Write(head)
			return
		}
		if c == 'e' {
			eAt = i
			break
		}
	}

	n := len(head)
	head = head[:n+2]
	copy(head[eAt+2:], head[eAt:n])
	head[eAt] = '.'
	head[eAt+1] = '0'
	w.Write(head)
}

// writeMap serializes m as comma-separated JSON string key-value pairs, omitting data_stream
// routing keys. Duplicate keys keep the first entry; non-primitive values become empty strings.
func (rs *requestState) writeMap(w *chunkWriter, m pcommon.Map) {
	n := m.Len()
	if n == 0 {
		return
	}

	var dedup nameDeduplicator
	dedup.init(rs, n)

	isFirst := true
	for k, v := range m.All() {
		if k == dataStreamDataset || k == dataStreamNamespace {
			continue
		}
		if n > 1 && dedup.seen(k) {
			continue
		}

		if !isFirst {
			w.writeByte(',')
		}
		w.writeByte('"')
		writeJSONEscapedString(w, k)
		w.WriteString(jsonKeyStrSep)

		switch v.Type() {
		case pcommon.ValueTypeStr:
			writeJSONEscapedString(w, v.Str())
		case pcommon.ValueTypeInt:
			w.Write(strconv.AppendInt(rs.stash[:0], v.Int(), 10))
		case pcommon.ValueTypeDouble:
			w.Write(strconv.AppendFloat(rs.stash[:0], v.Double(), 'g', -1, 64))
		case pcommon.ValueTypeBool:
			w.Write(strconv.AppendBool(rs.stash[:0], v.Bool()))
		}

		w.writeByte('"')
		isFirst = false
	}
}

func (rs *requestState) computeMetricNamesHash() uint64 {
	if len(rs.sortedMetricSlice) == 1 {
		return xxhash.Sum64String(rs.sortedMetricSlice[0])
	}
	slices.Sort(rs.sortedMetricSlice)
	rs.digest.Reset()
	for _, name := range rs.sortedMetricSlice {
		_, _ = rs.digest.WriteString(name)
	}
	return rs.digest.Sum64()
}

// scopeIngestContext bundles per-ScopeMetrics metadata and lazy telemetry state during Phase 1 grouping.
type scopeIngestContext struct {
	resourceMap  pcommon.Map
	scopeMap     pcommon.Map
	scopeDSM     *dsMetrics
	scopeDS      dataStream
	scopeName    string
	scopeVersion string
	resourceHash uint64
	scopeHash    uint64
}

// ElasticsearchExporter converts OTel metrics into Elasticsearch TSDS _bulk NDJSON documents
// and ships gzip-compressed batches over HTTP.
type ElasticsearchExporter struct {
	config            *Config
	tb                *metadata.TelemetryBuilder
	sel               *selector
	client            *http.Client
	host              component.Host
	optDocsCreated    [1]metric.AddOption
	optLatencyOK      [1]metric.RecordOption
	optLatencyRetry   [1]metric.RecordOption
	attr              attribute.KeyValue
	set               exporter.Settings
	url               string
	dsMetrics         cowCache[dataStream, *dsMetrics]
	docErrOpts        cowCache[docErrKey, []metric.AddOption]
	statusLatencyOpts cowCache[int, []metric.RecordOption]
}

// NewExporter initializes an ElasticsearchExporter with precomputed bulk URI and telemetry options.
func NewExporter(config *Config, set exporter.Settings) (*ElasticsearchExporter, error) {
	tb, err := metadata.NewTelemetryBuilder(set.TelemetrySettings)
	if err != nil {
		return nil, err
	}

	query := make(url.Values, 3)
	query.Set("filter_path", "items.create.status,items.create.error.reason,items.create.error.type")
	query.Set("require_data_stream", "true")
	if config.Pipeline != "" {
		query.Set("pipeline", config.Pipeline)
	}

	u := url.URL{
		Path:     "/_bulk",
		RawQuery: query.Encode(),
	}
	uri := u.RequestURI()

	sel := newSelector(uri)
	sel.setupRR([]string{config.Endpoint})

	attr := attribute.String("exporter", set.ID.String())
	exp := &ElasticsearchExporter{
		config: config,
		tb:     tb,
		sel:    sel,
		attr:   attr,
		set:    set,
		url:    uri,
		optDocsCreated: [1]metric.AddOption{
			metric.WithAttributeSet(attribute.NewSet(attr, attrCreated)),
		},
		optLatencyOK: [1]metric.RecordOption{
			metric.WithAttributeSet(attribute.NewSet(attr, attrOK)),
		},
		optLatencyRetry: [1]metric.RecordOption{
			metric.WithAttributeSet(attribute.NewSet(attr, attrOK, attrRetry)),
		},
	}
	exp.dsMetrics.init(64, maxCachedDataStreams)
	exp.docErrOpts.init(16, maxCachedDocErrors)
	exp.statusLatencyOpts.init(8, maxCachedStatusCodes)

	return exp, nil
}

// Start initializes the HTTP client and subscribes to dynamic endpoint updates if oneconfextension is present.
func (exp *ElasticsearchExporter) Start(ctx context.Context, host component.Host) error {
	client, err := exp.config.ToClient(ctx, host.GetExtensions(), exp.set.TelemetrySettings)
	if err != nil {
		return err
	}

	exp.initDynamicEndpoints(host)
	exp.host = host
	exp.client = client
	return nil
}

func (exp *ElasticsearchExporter) initDynamicEndpoints(host component.Host) {
	ext := oneconfextension.Get(host)
	if ext == nil {
		return
	}
	conf := ext.GetConf()
	if conf == nil {
		return
	}
	initial, ok := conf.GetString(oneConfProperty)
	if !ok {
		return
	}
	if err := exp.sel.setupConf(initial); err != nil {
		exp.set.Logger.Error("setupConf", zap.Error(err))
		return
	}
	exp.sel.setUnsub(conf.SubscribeString(oneConfProperty, func(_ one_configuration.Key, _, cur *string) {
		if cur == nil {
			return
		}
		if err := exp.sel.setupConf(*cur); err != nil {
			exp.set.Logger.Error("setupConf", zap.Error(err))
		}
	}))
}

// Shutdown stops telemetry instrumentation and detaches dynamic configuration subscriptions.
func (exp *ElasticsearchExporter) Shutdown(context.Context) error {
	if exp.tb != nil {
		exp.tb.Shutdown()
	}
	if exp.sel != nil {
		exp.sel.unsub()
	}
	return nil
}

func (exp *ElasticsearchExporter) getDSMetrics(ds dataStream) *dsMetrics {
	if dsm, ok := exp.dsMetrics.get(ds); ok {
		return dsm
	}
	return exp.dsMetrics.getOrStore(ds, func() (dataStream, *dsMetrics) {
		cloned := dataStream{
			dataset:   strings.Clone(ds.dataset),
			namespace: strings.Clone(ds.namespace),
		}
		return cloned, exp.buildDSMetrics(cloned)
	})
}

func (exp *ElasticsearchExporter) buildDSMetrics(ds dataStream) *dsMetrics {
	attrDS := attribute.String("dataset", ds.dataset)
	attrNS := attribute.String("namespace", ds.namespace)

	return &dsMetrics{
		dpNumEmpty:   [1]metric.AddOption{metric.WithAttributeSet(attribute.NewSet(exp.attr, attrDS, attrNS, attrNum, attrEmpty))},
		dpNumDup:     [1]metric.AddOption{metric.WithAttributeSet(attribute.NewSet(exp.attr, attrDS, attrNS, attrNum, attrDup))},
		dpNum:        [1]metric.AddOption{metric.WithAttributeSet(attribute.NewSet(exp.attr, attrDS, attrNS, attrNum))},
		dpHisDup:     [1]metric.AddOption{metric.WithAttributeSet(attribute.NewSet(exp.attr, attrDS, attrNS, attrHis, attrDup))},
		dpHis:        [1]metric.AddOption{metric.WithAttributeSet(attribute.NewSet(exp.attr, attrDS, attrNS, attrHis))},
		dpExpHisDup:  [1]metric.AddOption{metric.WithAttributeSet(attribute.NewSet(exp.attr, attrDS, attrNS, attrExpHis, attrDup))},
		dpExpHis:     [1]metric.AddOption{metric.WithAttributeSet(attribute.NewSet(exp.attr, attrDS, attrNS, attrExpHis))},
		docsReceived: [1]metric.AddOption{metric.WithAttributeSet(attribute.NewSet(exp.attr, attrDS, attrNS))},
	}
}

func (exp *ElasticsearchExporter) getDocErrOpt(status int, errType string) []metric.AddOption {
	key := docErrKey{errType: errType, status: status}
	if opts, ok := exp.docErrOpts.get(key); ok {
		return opts
	}
	return exp.docErrOpts.getOrStore(key, func() (docErrKey, []metric.AddOption) {
		// Clone errType because sonic.ConfigFastest decodes strings zero-copy into pooled response buffers.
		clonedType := strings.Clone(errType)
		opts := []metric.AddOption{
			metric.WithAttributeSet(attribute.NewSet(
				exp.attr,
				semconv.HTTPResponseStatusCodeKey.Int(status),
				semconv.ErrorTypeKey.String(clonedType),
			)),
		}
		return docErrKey{errType: clonedType, status: status}, opts
	})
}

func (exp *ElasticsearchExporter) getStatusLatencyOpt(statusCode int) []metric.RecordOption {
	if opts, ok := exp.statusLatencyOpts.get(statusCode); ok {
		return opts
	}
	return exp.statusLatencyOpts.getOrStore(statusCode, func() (int, []metric.RecordOption) {
		opts := []metric.RecordOption{
			metric.WithAttributeSet(attribute.NewSet(exp.attr, semconv.HTTPResponseStatusCodeKey.Int(statusCode))),
		}
		return statusCode, opts
	})
}

func (exp *ElasticsearchExporter) resolveDSMetrics(sc *scopeIngestContext, dpMap pcommon.Map) (dataStream, *dsMetrics) {
	ds := sc.scopeDS
	if dpMap.Len() > 0 {
		ds = ds.Update(dpMap)
	}
	if ds == sc.scopeDS {
		if sc.scopeDSM == nil {
			sc.scopeDSM = exp.getDSMetrics(sc.scopeDS)
		}
		return ds, sc.scopeDSM
	}
	return ds, exp.getDSMetrics(ds)
}

func (exp *ElasticsearchExporter) getOrCreateDPG(
	rs *requestState,
	sc *scopeIngestContext,
	dpMap pcommon.Map,
	ts uint64,
) *dataPointGroup {
	dph := dataPointHash{
		resourceHash: sc.resourceHash,
		scopeHash:    sc.scopeHash,
		dpHash:       hashMap(dpMap),
		ts:           ts,
	}
	if idx, ok := rs.dph2idx[dph]; ok {
		return &rs.dpgs[idx]
	}

	ds, dsm := exp.resolveDSMetrics(sc, dpMap)
	idx := len(rs.dpgs)
	if idx < cap(rs.dpgs) {
		rs.dpgs = rs.dpgs[:idx+1]
	} else {
		rs.dpgs = append(rs.dpgs, dataPointGroup{})
	}

	dpg := &rs.dpgs[idx]
	dpg.resourceMap = sc.resourceMap
	dpg.scopeMap = sc.scopeMap
	dpg.dpMap = dpMap
	dpg.metrics = dsm
	dpg.dataStream = ds
	dpg.scopeName = sc.scopeName
	dpg.scopeVersion = sc.scopeVersion
	dpg.ts = ts
	rs.dph2idx[dph] = idx
	return dpg
}

func (exp *ElasticsearchExporter) logInvalidTemporality(metricName string, metricType pmetric.MetricType, sc *scopeIngestContext) {
	if ce := exp.set.Logger.Check(zap.DebugLevel, "Metric.Temporality"); ce != nil {
		ce.Write(
			zap.String("metric", metricName),
			zap.String("type", metricType.String()),
			zap.String("attributes", stringifyMaps(sc.resourceMap, sc.scopeMap)),
		)
	}
}

func (exp *ElasticsearchExporter) logEmptyDataPoint(metricName string, sc *scopeIngestContext, dpMap pcommon.Map) {
	if ce := exp.set.Logger.Check(zap.DebugLevel, "DataPoint.Empty"); ce != nil {
		ce.Write(
			zap.String("metric", metricName),
			zap.String("attributes", stringifyMaps(sc.resourceMap, sc.scopeMap, dpMap)),
		)
	}
}

func (exp *ElasticsearchExporter) logDuplicateDataPoint(metricName string, dpg *dataPointGroup) {
	if ce := exp.set.Logger.Check(zap.DebugLevel, "DataPoint.Duplicate"); ce != nil {
		ce.Write(
			zap.String("metric", metricName),
			zap.String("attributes", stringifyMaps(dpg.resourceMap, dpg.scopeMap, dpg.dpMap)),
		)
	}
}

func (exp *ElasticsearchExporter) flushDSCounters(ctx context.Context, counters []dsBatchCounter) {
	for i := range counters {
		c := &counters[i]
		dsm := c.dsm
		if c.numEmpty > 0 {
			exp.tb.ElasticsearchDatapointsReceived.Add(ctx, c.numEmpty, dsm.dpNumEmpty[:]...)
		}
		if c.numDup > 0 {
			exp.tb.ElasticsearchDatapointsReceived.Add(ctx, c.numDup, dsm.dpNumDup[:]...)
		}
		if c.num > 0 {
			exp.tb.ElasticsearchDatapointsReceived.Add(ctx, c.num, dsm.dpNum[:]...)
		}
		if c.hisDup > 0 {
			exp.tb.ElasticsearchDatapointsReceived.Add(ctx, c.hisDup, dsm.dpHisDup[:]...)
		}
		if c.his > 0 {
			exp.tb.ElasticsearchDatapointsReceived.Add(ctx, c.his, dsm.dpHis[:]...)
		}
		if c.expHisDup > 0 {
			exp.tb.ElasticsearchDatapointsReceived.Add(ctx, c.expHisDup, dsm.dpExpHisDup[:]...)
		}
		if c.expHis > 0 {
			exp.tb.ElasticsearchDatapointsReceived.Add(ctx, c.expHis, dsm.dpExpHis[:]...)
		}
		if c.docs > 0 {
			exp.tb.ElasticsearchDocsReceived.Add(ctx, c.docs, dsm.docsReceived[:]...)
		}
	}
}

// requestConverter groups metrics sharing identical resource/scope/datapoint attributes and millisecond
// timestamp into Elasticsearch TSDS documents (Phase 1) and streams them into a pooled gzip-compressed
// _bulk NDJSON payload (Phase 2).
func (exp *ElasticsearchExporter) requestConverter(ctx context.Context, md pmetric.Metrics) (xexporterhelper.Request, error) {
	bp := getBatchBuf(initialBufCap)
	z := gzipPool.Get().(*gzip.Writer)
	rs := requestStatePool.Get().(*requestState)

	rs.sw.buf = (*bp)[:0]
	z.Reset(&rs.sw)
	rs.cw.Reset(z)
	transferBuf := false

	defer func() {
		if !transferBuf {
			if cap(rs.sw.buf) <= maxPooledBatchSize {
				*bp = rs.sw.buf
			}
			putBatchBuf(bp)
		}

		rs.reset()
		requestStatePool.Put(rs)

		z.Reset(io.Discard)
		gzipPool.Put(z)
	}()

	exp.collectDataPointGroups(rs, md)

	docCount := len(rs.dpgs)
	if docCount == 0 {
		exp.flushDSCounters(ctx, rs.dsCounters)
		return nil, consumererror.NewPermanent(errors.New("empty request"))
	}

	for i := range rs.dpgs {
		exp.encodeDataPointGroup(rs, &rs.dpgs[i])
	}
	exp.flushDSCounters(ctx, rs.dsCounters)

	if err := rs.cw.Flush(); err != nil {
		return nil, err
	}
	if err := z.Close(); err != nil {
		return nil, err
	}

	out := rs.sw.buf
	rs.sw.buf = nil

	req := &elasticsearchBulkRequests{
		buf:  out,
		size: len(out),
		cnt:  docCount,
	}
	if cap(out) <= maxPooledBatchSize {
		*bp = out
		req.poolBuf = bp
	} else {
		putBatchBuf(bp)
	}
	transferBuf = true
	return req, nil
}

func (exp *ElasticsearchExporter) collectDataPointGroups(rs *requestState, md pmetric.Metrics) {
	baseDS := dataStream{dataset: defaultDataset, namespace: defaultNamespace}
	rms := md.ResourceMetrics()

	for i := range rms.Len() {
		rm := rms.At(i)
		resourceMap := rm.Resource().Attributes()
		resourceDS := baseDS
		var resourceHash uint64
		if resourceMap.Len() > 0 {
			resourceHash = hashMap(resourceMap)
			resourceDS = resourceDS.Update(resourceMap)
		}

		sms := rm.ScopeMetrics()
		for j := range sms.Len() {
			sm := sms.At(j)
			scope := sm.Scope()
			scopeMap := scope.Attributes()
			scopeDS := resourceDS
			if scopeMap.Len() > 0 {
				scopeDS = scopeDS.Update(scopeMap)
			}

			sc := scopeIngestContext{
				resourceMap:  resourceMap,
				scopeMap:     scopeMap,
				scopeDS:      scopeDS,
				scopeName:    scope.Name(),
				scopeVersion: scope.Version(),
				resourceHash: resourceHash,
				scopeHash:    hashScope(scope.Name(), scope.Version(), scopeMap),
			}

			ms := sm.Metrics()
			for k := range ms.Len() {
				exp.ingestMetric(rs, &sc, ms.At(k))
			}
		}
	}
}

func (exp *ElasticsearchExporter) ingestMetric(rs *requestState, sc *scopeIngestContext, m pmetric.Metric) {
	mt := m.Type()
	mn := m.Name()

	switch mt {
	case pmetric.MetricTypeGauge:
		exp.ingestNumberDataPoints(rs, sc, mn, m.Gauge().DataPoints())

	case pmetric.MetricTypeSum:
		sum := m.Sum()
		// Monotonic sums require delta temporality for Elasticsearch TSDS; non-monotonic sums behave as gauges.
		if sum.IsMonotonic() && sum.AggregationTemporality() != pmetric.AggregationTemporalityDelta {
			exp.logInvalidTemporality(mn, mt, sc)
			return
		}
		exp.ingestNumberDataPoints(rs, sc, mn, sum.DataPoints())

	case pmetric.MetricTypeHistogram:
		hist := m.Histogram()
		if hist.AggregationTemporality() != pmetric.AggregationTemporalityDelta {
			exp.logInvalidTemporality(mn, mt, sc)
			return
		}
		exp.ingestHistogramDataPoints(rs, sc, mn, hist.DataPoints())

	case pmetric.MetricTypeExponentialHistogram:
		expHist := m.ExponentialHistogram()
		if expHist.AggregationTemporality() != pmetric.AggregationTemporalityDelta {
			exp.logInvalidTemporality(mn, mt, sc)
			return
		}
		exp.ingestExpHistogramDataPoints(rs, sc, mn, expHist.DataPoints())
	}
}

func (exp *ElasticsearchExporter) ingestNumberDataPoints(
	rs *requestState,
	sc *scopeIngestContext,
	metricName string,
	ndps pmetric.NumberDataPointSlice,
) {
	for i := range ndps.Len() {
		ndp := ndps.At(i)
		dpMap := ndp.Attributes()
		if ndp.ValueType() == pmetric.NumberDataPointValueTypeEmpty {
			_, dsm := exp.resolveDSMetrics(sc, dpMap)
			rs.getDSCounter(dsm).numEmpty++
			exp.logEmptyDataPoint(metricName, sc, dpMap)
			continue
		}
		dpg := exp.getOrCreateDPG(rs, sc, dpMap, timestampMillis(ndp.Timestamp()))
		if dpg.ndps == nil {
			dpg.ndps = make([]namedNDP, 0, initialSeriesCap)
		}
		dpg.ndps = append(dpg.ndps, namedNDP{dp: ndp, name: metricName})
	}
}

func (exp *ElasticsearchExporter) ingestHistogramDataPoints(
	rs *requestState,
	sc *scopeIngestContext,
	metricName string,
	hdps pmetric.HistogramDataPointSlice,
) {
	for i := range hdps.Len() {
		hdp := hdps.At(i)
		dpg := exp.getOrCreateDPG(rs, sc, hdp.Attributes(), timestampMillis(hdp.Timestamp()))
		if dpg.hdps == nil {
			dpg.hdps = make([]namedHDP, 0, initialSeriesCap)
		}
		dpg.hdps = append(dpg.hdps, namedHDP{dp: hdp, name: metricName})
	}
}

func (exp *ElasticsearchExporter) ingestExpHistogramDataPoints(
	rs *requestState,
	sc *scopeIngestContext,
	metricName string,
	ehdps pmetric.ExponentialHistogramDataPointSlice,
) {
	for i := range ehdps.Len() {
		ehdp := ehdps.At(i)
		dpg := exp.getOrCreateDPG(rs, sc, ehdp.Attributes(), timestampMillis(ehdp.Timestamp()))
		if dpg.ehdps == nil {
			dpg.ehdps = make([]namedEHDP, 0, initialSeriesCap)
		}
		dpg.ehdps = append(dpg.ehdps, namedEHDP{dp: ehdp, name: metricName})
	}
}

func (exp *ElasticsearchExporter) encodeDataPointGroup(rs *requestState, dpg *dataPointGroup) {
	exp.writeActionLine(rs, dpg)
	writeSourceLine(rs, dpg)
}

func (exp *ElasticsearchExporter) writeActionLine(rs *requestState, dpg *dataPointGroup) {
	w := &rs.cw
	w.WriteString(jsonActionIndexPrefix)
	writeJSONEscapedString(w, dpg.dataStream.dataset)
	w.writeByte('-')
	writeJSONEscapedString(w, dpg.dataStream.namespace)
	w.WriteString(jsonDynamicTemplates)

	totalSeries := len(dpg.ndps) + len(dpg.hdps) + len(dpg.ehdps)
	checkDup := totalSeries > 1
	var dedup nameDeduplicator
	dedup.init(rs, totalSeries)
	isFirst := true
	counter := rs.getDSCounter(dpg.metrics)

	var numDup int64
	for i := range dpg.ndps {
		entry := &dpg.ndps[i]
		if checkDup && dedup.seen(entry.name) {
			numDup++
			entry.duplicate = true
			exp.logDuplicateDataPoint(entry.name, dpg)
			continue
		}
		templateType := dynTemplateGaugeDouble
		if entry.dp.ValueType() == pmetric.NumberDataPointValueTypeInt {
			templateType = dynTemplateGaugeLong
		}
		writeDynamicTemplateField(w, &isFirst, entry.name, templateType)
	}
	counter.numDup += numDup
	counter.num += int64(len(dpg.ndps)) - numDup

	var hisDup int64
	for i := range dpg.hdps {
		entry := &dpg.hdps[i]
		if checkDup && dedup.seen(entry.name) {
			hisDup++
			entry.duplicate = true
			exp.logDuplicateDataPoint(entry.name, dpg)
			continue
		}
		writeDynamicTemplateField(w, &isFirst, entry.name, dynTemplateHistogram)
	}
	counter.hisDup += hisDup
	counter.his += int64(len(dpg.hdps)) - hisDup

	var expHisDup int64
	for i := range dpg.ehdps {
		entry := &dpg.ehdps[i]
		if checkDup && dedup.seen(entry.name) {
			expHisDup++
			entry.duplicate = true
			exp.logDuplicateDataPoint(entry.name, dpg)
			continue
		}
		writeDynamicTemplateField(w, &isFirst, entry.name, dynTemplateExpHistogram)
	}
	counter.expHisDup += expHisDup
	counter.expHis += int64(len(dpg.ehdps)) - expHisDup
	counter.docs++
}

// requestConsume sends a batched gzip-compressed _bulk request to Elasticsearch and classifies
// HTTP and per-document errors into retryable or permanent failures.
func (exp *ElasticsearchExporter) requestConsume(ctx context.Context, wreq xexporterhelper.Request) error {
	start := time.Now()

	ebr, ok := wreq.(*elasticsearchBulkRequests)
	if !ok {
		return errors.ErrUnsupported
	}

	targetURL := exp.sel.nextParsed()
	if targetURL == nil {
		ebr.releaseBuf()
		return consumererror.NewPermanent(errors.New("no endpoint configured"))
	}
	// Shallow-copy url.URL onto the stack so RoundTripper middlewares cannot race on SelectorState.
	u := *targetURL

	bodyCloser := bodyCloserPool.Get().(*pooledBodyCloser)
	bodyCloser.closed.Store(false)
	bodyCloser.Reset(ebr.buf)
	recycleBody := false
	defer func() {
		if recycleBody || bodyCloser.closed.Load() {
			bodyCloser.Reset(nil)
			bodyCloserPool.Put(bodyCloser)
		}
	}()

	req := newBulkHTTPRequest(ctx, &u, bodyCloser, len(ebr.buf))
	resp, err := exp.client.Do(req)
	if err != nil {
		exp.set.Logger.Error("http.Do", zap.Error(err))
		exp.tb.ElasticsearchBulkRequestsLatency.Record(
			ctx,
			time.Since(start).Seconds(),
			metric.WithAttributeSet(attribute.NewSet(exp.attr, semconv.ErrorType(err))),
		)
		return err
	}

	bodyEOF := false
	defer func() {
		if !bodyEOF {
			_, _ = io.Copy(io.Discard, resp.Body)
		}
		_ = resp.Body.Close()
	}()

	switch resp.StatusCode {
	case http.StatusOK:
		recycleBody = true
		bodyEOF, err = exp.handleBulkOK(ctx, resp.Body, ebr, start)
		return err

	case http.StatusBadRequest:
		bodyEOF, err = exp.handleBulkBadRequest(ctx, resp, ebr, bodyCloser.closed.Load(), start)
		return err

	case http.StatusNotFound, http.StatusRequestEntityTooLarge, http.StatusUnprocessableEntity:
		ebr.releaseOrDetach(bodyCloser.closed.Load())
		err = consumererror.NewPermanent(errors.New(resp.Status))

	default:
		err = errors.New(resp.Status)
	}

	exp.set.Logger.Error("bulk.Error", zap.Int("status", resp.StatusCode))
	exp.tb.ElasticsearchBulkRequestsLatency.Record(ctx, time.Since(start).Seconds(), exp.getStatusLatencyOpt(resp.StatusCode)...)
	return err
}

func (exp *ElasticsearchExporter) handleBulkOK(
	ctx context.Context,
	respBody io.Reader,
	ebr *elasticsearchBulkRequests,
	start time.Time,
) (bool, error) {
	b := getRespBuf()
	defer putRespBuf(b)

	bodyEOF, readErr := readLimited(b, respBody, maxResponseBytes)
	if readErr != nil {
		exp.set.Logger.Error("http.ReadBody", zap.Int("status", http.StatusOK), zap.Error(readErr))
		exp.tb.ElasticsearchBulkRequestsLatency.Record(ctx, time.Since(start).Seconds(), exp.optLatencyRetry[:]...)
		return bodyEOF, readErr
	}

	var (
		processed int64
		itemErr   error
	)
	if b.Len() > 0 {
		if n, allCreated := countAllCreatedBulkItems(b.Bytes()); allCreated {
			processed = n
		} else {
			processed, itemErr = exp.decodeAndProcessBulkItems(ctx, b.Bytes())
		}
	}

	if processed > 0 {
		exp.tb.ElasticsearchDocsProcessed.Add(ctx, processed, exp.optDocsCreated[:]...)
	}

	if itemErr == nil {
		exp.tb.ElasticsearchBulkRequestsLatency.Record(ctx, time.Since(start).Seconds(), exp.optLatencyOK[:]...)
		ebr.releaseBuf()
	} else {
		exp.tb.ElasticsearchBulkRequestsLatency.Record(ctx, time.Since(start).Seconds(), exp.optLatencyRetry[:]...)
	}
	return bodyEOF, itemErr
}

func (exp *ElasticsearchExporter) decodeAndProcessBulkItems(ctx context.Context, raw []byte) (int64, error) {
	body := bulkItemsPool.Get().(*bulkItems)
	body.Items = body.Items[:0]

	var (
		processed int64
		err       error
	)
	// IMPORTANT: sonic.ConfigFastest decodes strings zero-copy into raw. Every decoded string
	// MUST be consumed or cloned via strings.Clone before the caller recycles raw's buffer.
	if decErr := sonic.ConfigFastest.Unmarshal(raw, body); decErr != nil {
		exp.set.Logger.Error("json.Decode", zap.Int("status", http.StatusOK), zap.Error(decErr))
		err = decErr
	} else {
		processed, err = exp.processBulkItems(ctx, body.Items)
	}

	if err != nil || int(processed) < len(body.Items) {
		clear(body.Items)
	}
	body.Items = body.Items[:0]
	if cap(body.Items) <= maxPooledBulkItems {
		bulkItemsPool.Put(body)
	}
	return processed, err
}

func (exp *ElasticsearchExporter) processBulkItems(ctx context.Context, items []bulkItem) (processed int64, retryErr error) {
	var (
		lastErrStatus int
		lastErrType   string
		lastErrCount  int64
	)
	flushDocErr := func() {
		if lastErrCount > 0 {
			exp.tb.ElasticsearchDocsProcessed.Add(ctx, lastErrCount, exp.getDocErrOpt(lastErrStatus, lastErrType)...)
			lastErrCount = 0
		}
	}

	for i := range items {
		item := &items[i]
		status := item.Create.Status
		if status == http.StatusCreated {
			processed++
			continue
		}

		errType := item.Create.Error.Type
		if lastErrCount > 0 && status == lastErrStatus && errType == lastErrType {
			lastErrCount++
		} else {
			flushDocErr()
			lastErrStatus = status
			lastErrType = errType
			lastErrCount = 1
		}

		// Ignore duplicate document writes caused by retries of partially succeeded batches.
		if errType == errTypeVersionConflict {
			continue
		}

		if retryErr == nil && isRetryableBulkItemStatus(status) {
			retryErr = errBulkRetry
		}

		exp.set.Logger.Error(
			"bulk.DocumentError",
			zap.Int("status", status),
			zap.String("type", errType),
			zap.String("reason", item.Create.Error.Reason),
		)
	}
	flushDocErr()
	return processed, retryErr
}

func (exp *ElasticsearchExporter) handleBulkBadRequest(
	ctx context.Context,
	resp *http.Response,
	ebr *elasticsearchBulkRequests,
	bodyClosed bool,
	start time.Time,
) (bool, error) {
	b := getRespBuf()
	bodyEOF, _ := readLimited(b, resp.Body, maxResponseBytes)

	var body bulkError
	if b.Len() > 0 {
		if decErr := sonic.ConfigFastest.Unmarshal(b.Bytes(), &body); decErr != nil {
			exp.set.Logger.Error("json.Decode", zap.Int("status", resp.StatusCode), zap.Error(decErr))
		}
	}

	errType := strings.Clone(body.Error.Type)
	logStatus := body.Status
	if logStatus == 0 {
		logStatus = resp.StatusCode
	}
	exp.set.Logger.Error(
		"bulk.Error",
		zap.Int("status", logStatus),
		zap.String("type", body.Error.Type),
		zap.String("reason", body.Error.Reason),
	)
	putRespBuf(b)

	exp.tb.ElasticsearchBulkRequestsLatency.Record(
		ctx,
		time.Since(start).Seconds(),
		metric.WithAttributeSet(attribute.NewSet(exp.attr, attrBadRequest, semconv.ErrorTypeKey.String(errType))),
	)

	ebr.releaseOrDetach(bodyClosed)
	return bodyEOF, consumererror.NewPermanent(errors.New(resp.Status))
}

func resetSeriesSlice[T any](s []T) []T {
	clear(s)
	if cap(s) > maxPooledSeriesSlice {
		return nil
	}
	return s[:0]
}

// countAllCreatedBulkItems performs a zero-allocation exact scan for filtered _bulk HTTP 200
// responses where every item succeeded with HTTP 201 Created:
//
//	{"items":[{"create":{"status":201}},...]}
//
// Any error item, non-201 status, or non-standard whitespace returns (0, false) so the caller
// falls back to full JSON unmarshaling.
func countAllCreatedBulkItems(raw []byte) (int64, bool) {
	data := bytes.TrimSpace(raw)
	if !bytes.HasPrefix(data, bulkRespPrefix) || !bytes.HasSuffix(data, bulkRespSuffix) {
		return 0, false
	}
	body := data[len(bulkRespPrefix) : len(data)-len(bulkRespSuffix)]
	if len(body) == 0 {
		return 0, true
	}

	var count int64
	for {
		if !bytes.HasPrefix(body, bulkRespCreatedItem) {
			return 0, false
		}
		count++
		body = body[len(bulkRespCreatedItem):]
		if len(body) == 0 {
			return count, true
		}
		if body[0] != ',' {
			return 0, false
		}
		body = body[1:]
	}
}

func isRetryableBulkItemStatus(status int) bool {
	return status == http.StatusUnauthorized ||
		status == http.StatusRequestTimeout ||
		status == http.StatusTooManyRequests ||
		status >= http.StatusInternalServerError
}

// writeJSONEscapedString writes s to w with valid JSON escaping for quotes, backslashes,
// control characters (0x00-0x1f, 0x7f), and invalid UTF-8 bytes without intermediate allocations.
func writeJSONEscapedString(w *chunkWriter, s string) {
	p := 0
	for i := 0; i < len(s); {
		c := s[i]
		if c < utf8.RuneSelf {
			if c >= 0x20 && c != '"' && c != '\\' && c != 0x7f {
				i++
				continue
			}
			if i > p {
				w.WriteString(s[p:i])
			}
			switch c {
			case '"':
				w.WriteString(`\"`)
			case '\\':
				w.WriteString(`\\`)
			case '\b':
				w.WriteString(`\b`)
			case '\f':
				w.WriteString(`\f`)
			case '\n':
				w.WriteString(`\n`)
			case '\r':
				w.WriteString(`\r`)
			case '\t':
				w.WriteString(`\t`)
			default:
				w.WriteString(`\u00`)
				w.writeByte(hexDigits[c>>4])
				w.writeByte(hexDigits[c&0x0f])
			}
			i++
			p = i
			continue
		}
		r, width := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && width == 1 {
			if i > p {
				w.WriteString(s[p:i])
			}
			w.WriteString(`\ufffd`)
			i++
			p = i
			continue
		}
		i += width
	}
	if p < len(s) {
		w.WriteString(s[p:])
	}
}

// readLimited reads up to limit bytes from r into b via AvailableBuffer without allocating
// an io.LimitReader wrapper. Payloads exceeding limit are truncated and return eof=false.
func readLimited(b *bytes.Buffer, r io.Reader, limit int64) (eof bool, err error) {
	emptyReads := 0
	for int64(b.Len()) < limit {
		rem := limit - int64(b.Len())
		if b.Available() < 512 && int64(b.Available()) < rem {
			b.Grow(int(min(rem, 4096)))
		}
		avail := b.AvailableBuffer()
		avail = avail[:cap(avail)]
		if int64(len(avail)) > rem {
			avail = avail[:rem]
		}
		n, readErr := r.Read(avail)
		if n > 0 {
			emptyReads = 0
			_, _ = b.Write(avail[:n])
		} else if readErr == nil {
			emptyReads++
			if emptyReads >= maxConsecutiveEmptyReads {
				return false, io.ErrNoProgress
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				return true, nil
			}
			return false, readErr
		}
	}
	return false, nil
}

func timestampMillis(ts pcommon.Timestamp) uint64 {
	return uint64(ts) / uint64(time.Millisecond)
}

func safeUint64ToInt64(v uint64) int64 {
	if v > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(v)
}

// stringifyMaps formats string attributes across maps for diagnostic debug log messages.
func stringifyMaps(attrMaps ...pcommon.Map) string {
	var approx int
	for _, m := range attrMaps {
		approx += m.Len() * 24
	}
	var sb strings.Builder
	sb.Grow(approx)
	for _, m := range attrMaps {
		for k, v := range m.All() {
			if v.Type() == pcommon.ValueTypeStr {
				if sb.Len() > 0 {
					sb.WriteByte(',')
				}
				sb.WriteString(k)
				sb.WriteByte(':')
				sb.WriteString(v.Str())
			}
		}
	}
	return sb.String()
}

func splitmix64(x uint64) uint64 {
	x += primeGolden64
	x = (x ^ (x >> 30)) * primeMix1
	x = (x ^ (x >> 27)) * primeMix2
	return x ^ (x >> 31)
}

// hashMap computes an order-independent 64-bit hash over all entries in m without allocating.
func hashMap(m pcommon.Map) uint64 {
	n := m.Len()
	if n == 0 {
		return 0
	}
	var sum, xor uint64
	for k, v := range m.All() {
		kh := xxhash.Sum64String(k)
		vh := hashValue(v)
		h := splitmix64(kh ^ splitmix64(vh^uint64(v.Type())*primeGolden64))
		sum += h
		xor ^= h
	}
	return splitmix64(sum) ^ bits.RotateLeft64(xor, 32) ^ uint64(n)
}

// hashScope computes a 64-bit hash combining instrumentation scope name, version, and attributes.
func hashScope(name, version string, m pcommon.Map) uint64 {
	if name == "" && version == "" && m.Len() == 0 {
		return 0
	}
	h := splitmix64(xxhash.Sum64String(name) ^ uint64(len(name)))
	h ^= splitmix64(xxhash.Sum64String(version) ^ uint64(len(version))*primeMix1)
	if m.Len() > 0 {
		h = splitmix64(h ^ hashMap(m))
	}
	return h
}

func hashValue(v pcommon.Value) uint64 {
	switch v.Type() {
	case pcommon.ValueTypeStr:
		return xxhash.Sum64String(v.Str())
	case pcommon.ValueTypeInt:
		return splitmix64(uint64(v.Int()))
	case pcommon.ValueTypeDouble:
		return splitmix64(math.Float64bits(v.Double()))
	case pcommon.ValueTypeBool:
		if v.Bool() {
			return primeGolden64
		}
		return 0
	case pcommon.ValueTypeBytes:
		return xxhash.Sum64(v.Bytes().AsRaw())
	case pcommon.ValueTypeMap:
		return hashMap(v.Map())
	case pcommon.ValueTypeSlice:
		return hashSlice(v.Slice())
	default:
		return 0
	}
}

func hashSlice(s pcommon.Slice) uint64 {
	n := s.Len()
	if n == 0 {
		return 0
	}
	h := uint64(n) * primeGolden64
	for i := range n {
		v := s.At(i)
		h = splitmix64(h ^ hashValue(v) ^ uint64(v.Type())*primeMix1)
	}
	return h
}

func writeDynamicTemplateField(w *chunkWriter, isFirst *bool, metricName, templateType string) {
	if !*isFirst {
		w.writeByte(',')
	}
	w.WriteString(jsonMetricFieldPrefix)
	writeJSONEscapedString(w, metricName)
	w.WriteString(jsonKeyStrSep)
	w.WriteString(templateType)
	w.writeByte('"')
	*isFirst = false
}

func writeSourceLine(rs *requestState, dpg *dataPointGroup) {
	w := &rs.cw
	w.WriteString(jsonTimestampPrefix)
	w.Write(strconv.AppendUint(rs.stash[:0], dpg.ts, 10))
	w.WriteString(jsonDataStreamDataset)
	writeJSONEscapedString(w, dpg.dataStream.dataset)
	w.WriteString(jsonDataStreamNamespace)
	writeJSONEscapedString(w, dpg.dataStream.namespace)
	w.WriteString(jsonAttributes)
	rs.writeMap(w, dpg.dpMap)
	w.WriteString(jsonResourceAttributes)
	rs.writeMap(w, dpg.resourceMap)
	w.WriteString(jsonScopeAttributes)
	rs.writeMap(w, dpg.scopeMap)
	w.WriteString(jsonScopeName)
	if dpg.scopeName != "" {
		writeJSONEscapedString(w, dpg.scopeName)
	}
	w.WriteString(jsonScopeVersion)
	if dpg.scopeVersion != "" {
		writeJSONEscapedString(w, dpg.scopeVersion)
	}
	w.WriteString(jsonMetrics)

	isFirstMetric := true
	rs.sortedMetricSlice = rs.sortedMetricSlice[:0]

	for i := range dpg.ndps {
		entry := &dpg.ndps[i]
		if entry.duplicate {
			continue
		}
		rs.sortedMetricSlice = append(rs.sortedMetricSlice, entry.name)
		writeMetricKey(w, &isFirstMetric, entry.name)
		writeNumberMetricValue(rs, w, entry.dp)
	}

	for i := range dpg.hdps {
		entry := &dpg.hdps[i]
		if entry.duplicate {
			continue
		}
		rs.sortedMetricSlice = append(rs.sortedMetricSlice, entry.name)
		writeMetricKey(w, &isFirstMetric, entry.name)
		writeHistogramMetricValue(rs, w, entry.dp)
	}

	for i := range dpg.ehdps {
		entry := &dpg.ehdps[i]
		if entry.duplicate {
			continue
		}
		rs.sortedMetricSlice = append(rs.sortedMetricSlice, entry.name)
		writeMetricKey(w, &isFirstMetric, entry.name)
		writeExpHistogramMetricValue(rs, w, entry.dp)
	}

	w.writeByte('}')

	namesHash := rs.computeMetricNamesHash()
	w.WriteString(jsonMetricNamesHash)
	w.Write(strconv.AppendUint(rs.stash[:0], namesHash, 16))
	w.writeByte('"')
	w.WriteString(jsonDocSuffix)
}

func writeMetricKey(w *chunkWriter, isFirst *bool, name string) {
	if !*isFirst {
		w.writeByte(',')
	}
	w.writeByte('"')
	writeJSONEscapedString(w, name)
	w.WriteString(jsonKeySep)
	*isFirst = false
}

func writeNumberMetricValue(rs *requestState, w *chunkWriter, dp pmetric.NumberDataPoint) {
	switch dp.ValueType() {
	case pmetric.NumberDataPointValueTypeInt:
		w.Write(strconv.AppendInt(rs.stash[:0], dp.IntValue(), 10))
	case pmetric.NumberDataPointValueTypeDouble:
		rs.writeFloat(w, dp.DoubleValue())
	}
}

func writeHistogramMetricValue(rs *requestState, w *chunkWriter, dp pmetric.HistogramDataPoint) {
	// Elasticsearch histogram fields require equal-length values and counts arrays;
	// the trailing +Inf bucket (len(BucketCounts) == len(ExplicitBounds)+1) is omitted.
	eb := dp.ExplicitBounds()
	bc := dp.BucketCounts()
	minLen := min(eb.Len(), bc.Len())

	w.WriteString(jsonHistValues)
	firstBucket := true
	for idx := range minLen {
		if bc.At(idx) == 0 {
			continue
		}
		if !firstBucket {
			w.writeByte(',')
		}
		rs.writeFloat(w, eb.At(idx))
		firstBucket = false
	}

	w.WriteString(jsonHistCounts)
	firstBucket = true
	for idx := range minLen {
		count := bc.At(idx)
		if count == 0 {
			continue
		}
		if !firstBucket {
			w.writeByte(',')
		}
		w.Write(strconv.AppendInt(rs.stash[:0], safeUint64ToInt64(count), 10))
		firstBucket = false
	}

	w.WriteString(jsonHistSuffix)
}

func writeExpHistogramMetricValue(rs *requestState, w *chunkWriter, dp pmetric.ExponentialHistogramDataPoint) {
	w.WriteString(jsonExpHistScale)
	w.Write(strconv.AppendInt(rs.stash[:0], int64(dp.Scale()), 10))

	if dp.HasSum() {
		if sum := dp.Sum(); !math.IsInf(sum, 0) && !math.IsNaN(sum) {
			w.WriteString(jsonExpHistSum)
			rs.writeFloat(w, sum)
		}
	}
	if dp.HasMin() {
		if minVal := dp.Min(); !math.IsInf(minVal, 0) && !math.IsNaN(minVal) {
			w.WriteString(jsonExpHistMin)
			rs.writeFloat(w, minVal)
		}
	}
	if dp.HasMax() {
		if maxVal := dp.Max(); !math.IsInf(maxVal, 0) && !math.IsNaN(maxVal) {
			w.WriteString(jsonExpHistMax)
			rs.writeFloat(w, maxVal)
		}
	}

	w.WriteString(jsonExpHistZeroThresh)
	rs.writeFloat(w, dp.ZeroThreshold())
	w.WriteString(jsonExpHistZeroCount)
	w.Write(strconv.AppendInt(rs.stash[:0], safeUint64ToInt64(dp.ZeroCount()), 10))
	w.writeByte('}')

	writeExpHistogramBuckets(w, rs, jsonExpHistPositive, dp.Positive())
	writeExpHistogramBuckets(w, rs, jsonExpHistNegative, dp.Negative())
	w.writeByte('}')
}

func writeExpHistogramBuckets(w *chunkWriter, rs *requestState, prefix string, buckets pmetric.ExponentialHistogramDataPointBuckets) {
	bc := buckets.BucketCounts()
	bcLen := bc.Len()
	if bcLen == 0 {
		return
	}

	offset := buckets.Offset()
	w.WriteString(prefix)

	firstBucket := true
	for idx := range bcLen {
		if bc.At(idx) == 0 {
			continue
		}
		if !firstBucket {
			w.writeByte(',')
		}
		w.Write(strconv.AppendInt(rs.stash[:0], int64(offset)+int64(idx), 10))
		firstBucket = false
	}

	w.WriteString(jsonHistCounts)
	firstBucket = true
	for idx := range bcLen {
		count := bc.At(idx)
		if count == 0 {
			continue
		}
		if !firstBucket {
			w.writeByte(',')
		}
		w.Write(strconv.AppendInt(rs.stash[:0], safeUint64ToInt64(count), 10))
		firstBucket = false
	}

	w.WriteString(jsonHistSuffix)
}

func newBulkHTTPRequest(ctx context.Context, target *url.URL, body io.ReadCloser, contentLen int) *http.Request {
	return (&http.Request{
		Method:     http.MethodPost,
		URL:        target,
		Proto:      "HTTP/1.1",
		ProtoMajor: 1,
		ProtoMinor: 1,
		Header: http.Header{
			"Content-Type":     headerContentType,
			"Content-Encoding": headerContentEncoding,
		},
		Body:          body,
		ContentLength: int64(contentLen),
		Host:          target.Host,
	}).WithContext(ctx)
}
