package prometheus

import (
	"bytes"
	"errors"
	"io"
	"math"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
)

// Histogram is an opt-in, dependency-free fixed-bucket histogram with no
// labels and no global registry. Callers create their own instance, record
// observations themselves, and write the Prometheus text exposition wherever
// they already expose metrics.
//
// Upper bounds are finite, sorted, and deduplicated at construction; an
// implicit +Inf bucket is always present. Observations use comparison
// "value <= bound", matching Prometheus' le semantics. NaN observations are
// ignored; +Inf, -Inf and values beyond the last finite bound fall into the
// +Inf bucket. Observe and exposition snapshots are serialized by a
// lightweight RWMutex so concurrent exports always observe a consistent
// count/bucket/sum snapshot; Observe performs no heap allocations.
type Histogram struct {
	mu           sync.RWMutex
	name         string
	help         string
	bounds       []float64
	bucketCounts []atomic.Uint64
	count        atomic.Uint64
	sumBits      atomic.Uint64
}

// NewHistogram validates name and upperBounds and returns a ready-to-use
// histogram. upperBounds is copied and sorted; non-finite or duplicate bounds
// are rejected. The returned error never wraps external state and is safe to
// surface at process startup.
func NewHistogram(name, help string, upperBounds []float64) (*Histogram, error) {
	if !validMetricName(name) {
		return nil, errors.New("prometheus: invalid histogram metric name")
	}
	bounds := make([]float64, len(upperBounds))
	copy(bounds, upperBounds)
	sort.Float64s(bounds)
	for i, b := range bounds {
		if math.IsNaN(b) || math.IsInf(b, 0) {
			return nil, errors.New("prometheus: histogram bucket bounds must be finite")
		}
		if i > 0 && b == bounds[i-1] {
			return nil, errors.New("prometheus: histogram bucket bounds must not repeat")
		}
	}
	return &Histogram{
		name:         name,
		help:         escapeHelp(help),
		bounds:       bounds,
		bucketCounts: make([]atomic.Uint64, len(bounds)+1),
	}, nil
}

// Observe records one value. NaN values are ignored. Observe allocates nothing
// and is safe for concurrent use.
func (h *Histogram) Observe(value float64) {
	if math.IsNaN(value) {
		return
	}
	lo, hi := 0, len(h.bounds)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if value <= h.bounds[mid] {
			hi = mid
		} else {
			lo = mid + 1
		}
	}
	h.mu.Lock()
	h.bucketCounts[lo].Add(1)
	h.count.Add(1)
	addFloat64(&h.sumBits, value)
	h.mu.Unlock()
}

// Text returns the deterministic Prometheus text exposition for the
// histogram, including HELP/TYPE lines, cumulative _bucket samples with le
// labels, _sum, and _count, ending in exactly one trailing newline.
func (h *Histogram) Text() string {
	var buf bytes.Buffer
	h.appendText(&buf)
	return buf.String()
}

// WriteText writes Text to w and propagates writer errors, including short
// writes.
func (h *Histogram) WriteText(w io.Writer) error {
	var buf bytes.Buffer
	h.appendText(&buf)
	n, err := w.Write(buf.Bytes())
	if err != nil {
		return err
	}
	if n != buf.Len() {
		return io.ErrShortWrite
	}
	return nil
}

// appendText 将直方图以 Prometheus 文本格式追加到 buf。
func (h *Histogram) appendText(buf *bytes.Buffer) {
	buf.WriteString("# HELP ")
	buf.WriteString(h.name)
	buf.WriteByte(' ')
	buf.WriteString(h.help)
	buf.WriteString("\n# TYPE ")
	buf.WriteString(h.name)
	buf.WriteString(" histogram\n")

	h.mu.RLock()
	defer h.mu.RUnlock()
	count := h.count.Load()
	var cumulative uint64
	for i, bound := range h.bounds {
		cumulative += h.bucketCounts[i].Load()
		buf.WriteString(h.name)
		buf.WriteString(`_bucket{le="`)
		buf.WriteString(strconv.FormatFloat(bound, 'g', -1, 64))
		buf.WriteString(`"} `)
		buf.WriteString(strconv.FormatUint(cumulative, 10))
		buf.WriteByte('\n')
	}
	buf.WriteString(h.name)
	buf.WriteString(`_bucket{le="+Inf"} `)
	buf.WriteString(strconv.FormatUint(count, 10))
	buf.WriteByte('\n')
	buf.WriteString(h.name)
	buf.WriteString("_sum ")
	buf.WriteString(strconv.FormatFloat(math.Float64frombits(h.sumBits.Load()), 'g', -1, 64))
	buf.WriteByte('\n')
	buf.WriteString(h.name)
	buf.WriteString("_count ")
	buf.WriteString(strconv.FormatUint(count, 10))
	buf.WriteByte('\n')
}

// addFloat64 对原子存储的 float64 位模式执行 CAS 累加。
func addFloat64(bits *atomic.Uint64, delta float64) {
	for {
		old := bits.Load()
		next := math.Float64frombits(old) + delta
		if bits.CompareAndSwap(old, math.Float64bits(next)) {
			return
		}
	}
}

// validMetricName 校验指标名是否符合 Prometheus 命名规则。
func validMetricName(name string) bool {
	if name == "" {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c == '_' || c == ':' {
			continue
		}
		if i > 0 && c >= '0' && c <= '9' {
			continue
		}
		return false
	}
	return true
}

// escapeHelp 转义 HELP 文本中的反斜杠与换行。
func escapeHelp(s string) string {
	needsEscape := false
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' || s[i] == '\n' {
			needsEscape = true
			break
		}
	}
	if !needsEscape {
		return s
	}
	var buf bytes.Buffer
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '\\':
			buf.WriteString(`\\`)
		case '\n':
			buf.WriteString(`\n`)
		default:
			buf.WriteByte(s[i])
		}
	}
	return buf.String()
}
