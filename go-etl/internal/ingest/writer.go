package ingest

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"math"
	"time"

	"go-etl/internal/metrics"
	"go-etl/internal/pipeline"
	"go-etl/internal/sink"
)

type Entity string

const (
	EntityWorks  Entity = "works"
	EntityTopics Entity = "topics"
)

const TopicsMarkerEntity = "topics_nonempty"

// Portion is one buffer handed from a worker to the single writer. Ownership of
// Works/Topics transfers with the portion: the writer always returns it to the
// pool, even when it drops the portion after an error.
type Portion struct {
	Entity    Entity
	ObjectKey string
	Attempt   int
	Works     *sink.WorksBatch
	Topics    *sink.TopicsBatch
	EOF       bool
	Err       error
}

// CheckpointLedger is the part of pipeline.CheckpointStore the writer needs.
type CheckpointLedger interface {
	MarkDone(ctx context.Context, entity, objectKey string) error
	Has(ctx context.Context, entity, objectKey string) (bool, error)
}

// WriterOptions configures the single writer goroutine.
type WriterOptions struct {
	Sink            sink.BatchSink
	Checkpoints     CheckpointLedger
	KnownIDs        func(workID uint64)
	Metrics         *metrics.JobMetrics
	Pool            *sink.WorksBatchPool
	WorksBatchSize  int
	TopicsBatchSize int
	Logger          *slog.Logger
	FinalTimeout    time.Duration
	TopicsMarkerKey string
}

type fileProgress struct {
	entity  Entity
	key     string
	pending int64
	eof     bool
	done    bool
}

type rowVersion struct {
	id      uint64
	updated int64
}

type pendingRow struct {
	hash    uint64
	waiters []string
}

type Writer struct {
	opts WriterOptions

	works      *sink.WorksBatch
	topics     *sink.TopicsBatch
	workFiles  []string
	workKeys   []rowVersion
	topicFiles []string

	files     map[string]*fileProgress
	pending   map[rowVersion]*pendingRow
	confirmed map[rowVersion]uint64

	result Result
	err    error

	writeCtx    context.Context
	writeCancel context.CancelFunc
	doneCh      chan struct{}
	onError     func()

	topicsMarkerDone bool
}

var ErrFinalizeTimeout = errors.New("ingest: finalization deadline exceeded")

func NewWriter(opts WriterOptions) (*Writer, error) {
	if opts.Sink == nil {
		return nil, errors.New("ingest: writer needs a sink")
	}
	if opts.WorksBatchSize <= 0 {
		opts.WorksBatchSize = sink.DefaultBatchCap
	}
	if opts.TopicsBatchSize <= 0 {
		opts.TopicsBatchSize = 5_000
	}
	if opts.Pool == nil {
		opts.Pool = sink.NewWorksBatchPool(opts.WorksBatchSize, sink.DefaultMaxPooledCap)
	}
	if opts.FinalTimeout <= 0 {
		opts.FinalTimeout = 60 * time.Second
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	return &Writer{
		opts:      opts,
		works:     opts.Pool.Get(),
		topics:    sink.NewTopicsBatch(opts.TopicsBatchSize),
		files:     make(map[string]*fileProgress, 64),
		pending:   make(map[rowVersion]*pendingRow, 1<<20),
		confirmed: make(map[rowVersion]uint64, 1<<20),
		result:    Result{},
	}, nil
}

func (w *Writer) Result() Result { return w.result }

// Run consumes portions until the coordinator closes the channel. A cancelled
// runCtx starts a 60-second completion context: the writer keeps draining,
// finishes the current insert, flushes the remainder and settles only fully
// read files.
func (w *Writer) Run(runCtx context.Context, portions <-chan Portion) (Result, error) {
	w.doneCh = make(chan struct{})
	w.writeCtx, w.writeCancel = context.WithCancel(context.WithoutCancel(runCtx))
	defer func() {
		close(w.doneCh)
		w.writeCancel()
	}()
	go w.watchCancellation(runCtx)

	for p := range portions {
		if w.err != nil {
			w.release(p)
			continue
		}
		if err := w.handle(p); err != nil {
			w.setError(err)
		}
	}
	if w.err != nil {
		w.discardAccumulators()
		w.result.FilesDone, w.result.FilesSkipped = w.fileCounts()
		return w.result, w.classifyFinalError(w.err)
	}
	if err := w.flushWorks(); err != nil {
		w.setError(err)
		w.discardAccumulators()
		w.result.FilesDone, w.result.FilesSkipped = w.fileCounts()
		return w.result, w.classifyFinalError(err)
	}
	if err := w.flushTopics(); err != nil {
		w.setError(err)
		w.discardAccumulators()
		w.result.FilesDone, w.result.FilesSkipped = w.fileCounts()
		return w.result, w.classifyFinalError(err)
	}
	if err := w.settleCheckpoints(); err != nil {
		w.err = err
	}
	w.result.FilesDone, w.result.FilesSkipped = w.fileCounts()
	return w.result, w.classifyFinalError(w.err)
}

func (w *Writer) watchCancellation(runCtx context.Context) {
	select {
	case <-runCtx.Done():
		timer := time.NewTimer(w.opts.FinalTimeout)
		defer timer.Stop()
		select {
		case <-timer.C:
			w.writeCancel()
		case <-w.doneCh:
		}
	case <-w.doneCh:
	}
}

func (w *Writer) classifyFinalError(err error) error {
	if err == nil {
		return nil
	}
	if w.writeCtx.Err() != nil {
		return fmt.Errorf("%w: %v", ErrFinalizeTimeout, err)
	}
	return err
}

func (w *Writer) setError(err error) {
	if err == nil || w.err != nil {
		return
	}
	w.err = err
	if w.onError != nil {
		w.onError()
	}
}

func (w *Writer) release(p Portion) {
	if p.Works != nil {
		w.opts.Pool.Put(p.Works)
	}
	// Topics are garbage-collected; nothing to return.
}

func (w *Writer) discardAccumulators() {
	if w.works != nil {
		w.opts.Pool.Put(w.works)
		w.works = nil
	}
	w.topics = nil
	w.workFiles = nil
	w.workKeys = nil
	w.topicFiles = nil
}

func (w *Writer) handle(p Portion) error {
	if p.Err != nil {
		return p.Err
	}
	file := w.file(p.Entity, p.ObjectKey)
	if p.EOF {
		file.eof = true
		if file.pending == 0 && !file.done {
			if err := w.mark(file, w.writeCtx); err != nil {
				return err
			}
		}
		return nil
	}
	switch p.Entity {
	case EntityWorks:
		if p.Works == nil {
			return nil
		}
		err := w.appendWorks(file, p)
		w.opts.Pool.Put(p.Works)
		return err
	case EntityTopics:
		if p.Topics == nil {
			return nil
		}
		err := w.appendTopics(file, p)
		p.Topics = nil
		return err
	default:
		return fmt.Errorf("ingest: unknown portion entity %q", p.Entity)
	}
}

func (w *Writer) file(entity Entity, key string) *fileProgress {
	k := string(entity) + "|" + key
	if f, ok := w.files[k]; ok {
		return f
	}
	f := &fileProgress{entity: entity, key: key}
	w.files[k] = f
	return f
}

func (w *Writer) appendWorks(file *fileProgress, p Portion) error {
	b := p.Works
	fileKey := progressKey(file)
	for i := 0; i < b.Len(); i++ {
		rv := rowVersion{id: b.WorkIDs[i], updated: b.UpdatedDates[i].UnixMicro()}
		hash := fingerprintWorksRow(b, i)
		if prev, ok := w.confirmed[rv]; ok {
			if prev != hash {
				return conflictError(rv, b.UpdatedDates[i])
			}
			w.result.DedupDropped++
			continue
		}
		if prev, ok := w.pending[rv]; ok {
			if prev.hash != hash {
				return conflictError(rv, b.UpdatedDates[i])
			}
			w.result.DedupDropped++
			prev.waiters = append(prev.waiters, fileKey)
			file.pending++
			continue
		}
		w.pending[rv] = &pendingRow{hash: hash}
		file.pending++
		w.copyWorksRow(b, i)
		w.workFiles = append(w.workFiles, fileKey)
		w.workKeys = append(w.workKeys, rv)
		if w.works.Len() >= w.opts.WorksBatchSize {
			if err := w.flushWorks(); err != nil {
				return err
			}
		}
	}
	return nil
}

func progressKey(f *fileProgress) string {
	return string(f.entity) + "|" + f.key
}

func conflictError(rv rowVersion, updated time.Time) error {
	return fmt.Errorf("%w: work_id %d at %s has conflicting content",
		errCorpusConflict, rv.id, updated.UTC().Format(time.RFC3339Nano))
}

func (w *Writer) appendTopics(file *fileProgress, p Portion) error {
	b := p.Topics
	for i := 0; i < b.Len(); i++ {
		file.pending++
		w.topics.TopicIDs = append(w.topics.TopicIDs, b.TopicIDs[i])
		w.topics.DisplayNames = append(w.topics.DisplayNames, b.DisplayNames[i])
		w.topics.Descriptions = append(w.topics.Descriptions, b.Descriptions[i])
		w.topics.SubfieldIDs = append(w.topics.SubfieldIDs, b.SubfieldIDs[i])
		w.topics.SubfieldNames = append(w.topics.SubfieldNames, b.SubfieldNames[i])
		w.topics.FieldIDs = append(w.topics.FieldIDs, b.FieldIDs[i])
		w.topics.FieldNames = append(w.topics.FieldNames, b.FieldNames[i])
		w.topics.DomainIDs = append(w.topics.DomainIDs, b.DomainIDs[i])
		w.topics.DomainNames = append(w.topics.DomainNames, b.DomainNames[i])
		w.topics.WorksCounts = append(w.topics.WorksCounts, b.WorksCounts[i])
		w.topics.CitedByCounts = append(w.topics.CitedByCounts, b.CitedByCounts[i])
		w.topics.UpdatedDates = append(w.topics.UpdatedDates, b.UpdatedDates[i])
		w.topicFiles = append(w.topicFiles, string(file.entity)+"|"+file.key)
		if w.topics.Len() >= w.opts.TopicsBatchSize {
			if err := w.flushTopics(); err != nil {
				return err
			}
		}
	}
	return nil
}

func (w *Writer) flushWorks() error {
	if w.works == nil || w.works.Len() == 0 {
		return nil
	}
	ctx := w.writeCtx
	n := w.works.Len()
	approxBytes := w.works.ApproxBytes()
	start := time.Now()
	if err := w.opts.Sink.WriteWorksBatch(ctx, w.works); err != nil {
		return err
	}
	w.recordBatch(start, n, approxBytes)
	w.result.Written += uint64(n)
	w.result.WorksWritten += uint64(n)
	for i, rv := range w.workKeys {
		w.settleRow(w.workFiles[i])
		p, ok := w.pending[rv]
		if !ok {
			continue
		}
		for _, fileKey := range p.waiters {
			w.settleRow(fileKey)
		}
		w.confirmed[rv] = p.hash
		delete(w.pending, rv)
	}
	for _, id := range w.works.WorkIDs {
		if w.opts.KnownIDs != nil {
			w.opts.KnownIDs(id)
		}
	}
	w.works.Reset()
	w.workFiles = w.workFiles[:0]
	w.workKeys = w.workKeys[:0]
	return w.settleCheckpoints()
}

func (w *Writer) flushTopics() error {
	if w.topics == nil || w.topics.Len() == 0 {
		return nil
	}
	ctx := w.writeCtx
	n := w.topics.Len()
	approxBytes := w.topics.ApproxBytes()
	start := time.Now()
	if err := w.opts.Sink.WriteTopicsBatch(ctx, w.topics); err != nil {
		return err
	}
	w.recordBatch(start, n, approxBytes)
	w.result.Written += uint64(n)
	w.result.TopicsWritten += uint64(n)
	if !w.topicsMarkerDone && w.opts.TopicsMarkerKey != "" {
		if err := w.ensureTopicsMarker(ctx); err != nil {
			return err
		}
		w.topicsMarkerDone = true
	}
	for _, fileKey := range w.topicFiles {
		w.settleRow(fileKey)
	}
	w.topics.Reset()
	w.topicFiles = w.topicFiles[:0]
	return w.settleCheckpoints()
}

func (w *Writer) recordBatch(start time.Time, rows int, bytes int64) {
	w.result.BatchesWritten++
	if w.opts.Metrics != nil {
		w.opts.Metrics.RecordBatchDuration(time.Since(start))
		w.opts.Metrics.AddWritten(uint64(rows), uint64(max(bytes, 0)))
	}
}

func (w *Writer) settleRow(fileKey string) {
	f, ok := w.files[fileKey]
	if !ok {
		return
	}
	if f.pending > 0 {
		f.pending--
	}
}

// settleCheckpoints marks every file that reached EOF and has no unacknowledged
// rows. A failed checkpoint write is re-read from the ledger; if the mark cannot
// be confirmed, the job fails.
func (w *Writer) settleCheckpoints() error {
	for _, f := range w.files {
		if f.done || !f.eof || f.pending != 0 {
			continue
		}
		if err := w.mark(f, w.writeCtx); err != nil {
			return err
		}
	}
	return nil
}

func (w *Writer) ensureTopicsMarker(ctx context.Context) error {
	if w.opts.Checkpoints == nil {
		return nil
	}
	ok, err := w.opts.Checkpoints.Has(ctx, TopicsMarkerEntity, w.opts.TopicsMarkerKey)
	if err != nil {
		return fmt.Errorf("ingest: read topics marker: %w", err)
	}
	if ok {
		return nil
	}
	if err := w.opts.Checkpoints.MarkDone(ctx, TopicsMarkerEntity, w.opts.TopicsMarkerKey); err != nil {
		ok, herr := w.opts.Checkpoints.Has(ctx, TopicsMarkerEntity, w.opts.TopicsMarkerKey)
		if herr != nil || !ok {
			return fmt.Errorf("ingest: topics marker was not confirmed: %w", err)
		}
	}
	return nil
}

func (w *Writer) mark(f *fileProgress, ctx context.Context) error {
	if w.opts.Checkpoints == nil {
		f.done = true
		return nil
	}
	if err := w.opts.Checkpoints.MarkDone(ctx, string(f.entity), f.key); err != nil {
		ok, herr := w.opts.Checkpoints.Has(ctx, string(f.entity), f.key)
		if herr != nil || !ok {
			return fmt.Errorf("ingest: checkpoint %s/%s was not confirmed: %w", f.entity, f.key, err)
		}
	}
	f.done = true
	return nil
}

func (w *Writer) fileCounts() (done, skipped int) {
	for _, f := range w.files {
		if f.done {
			done++
		} else if f.eof {
			skipped++
		}
	}
	return done, skipped
}

func (w *Writer) copyWorksRow(b *sink.WorksBatch, i int) {
	w.works.WorkIDs = append(w.works.WorkIDs, b.WorkIDs[i])
	w.works.UpdatedDates = append(w.works.UpdatedDates, b.UpdatedDates[i])
	w.works.WorkTypes = append(w.works.WorkTypes, b.WorkTypes[i])
	w.works.PrimaryFieldIDs = append(w.works.PrimaryFieldIDs, b.PrimaryFieldIDs[i])
	w.works.IsRetracted = append(w.works.IsRetracted, b.IsRetracted[i])
	w.works.PubYears = append(w.works.PubYears, b.PubYears[i])
	if b.PubDates[i] != nil {
		w.works.PubDates = append(w.works.PubDates, w.works.AllocPubDate(*b.PubDates[i]))
	} else {
		w.works.PubDates = append(w.works.PubDates, nil)
	}
	w.works.PrimaryTopicIDs = append(w.works.PrimaryTopicIDs, b.PrimaryTopicIDs[i])
	w.works.TopicIDs = append(w.works.TopicIDs, append([]uint32(nil), b.TopicIDs[i]...))
	w.works.TopicScores = append(w.works.TopicScores, append([]float32(nil), b.TopicScores[i]...))
	w.works.PrimarySourceIDs = append(w.works.PrimarySourceIDs, b.PrimarySourceIDs[i])
	w.works.PrimarySourceTypes = append(w.works.PrimarySourceTypes, b.PrimarySourceTypes[i])
	if b.FWCIs[i] != nil {
		w.works.FWCIs = append(w.works.FWCIs, w.works.AllocFWCI(*b.FWCIs[i]))
	} else {
		w.works.FWCIs = append(w.works.FWCIs, nil)
	}
	w.works.GeographyLoaded = append(w.works.GeographyLoaded, b.GeographyLoaded[i])
	w.works.CountryCodes = append(w.works.CountryCodes, append([]string(nil), b.CountryCodes[i]...))
	w.works.InstitutionIDs = append(w.works.InstitutionIDs, append([]uint64(nil), b.InstitutionIDs[i]...))
	w.works.InstitutionNames = append(w.works.InstitutionNames, append([]string(nil), b.InstitutionNames[i]...))
}

var errCorpusConflict = fmt.Errorf("%w: conflicting versions of one work", pipeline.ErrCorpusIncomplete)

func fingerprintWorksRow(b *sink.WorksBatch, i int) uint64 {
	h := fnv.New64a()
	var buf [8]byte
	put := func(v uint64) {
		binary.LittleEndian.PutUint64(buf[:], v)
		_, _ = h.Write(buf[:])
	}
	putStr := func(s string) {
		put(uint64(len(s)))
		_, _ = h.Write([]byte(s))
	}
	put(b.WorkIDs[i])
	put(uint64(b.UpdatedDates[i].UnixMicro()))
	putStr(b.WorkTypes[i])
	put(uint64(b.PrimaryFieldIDs[i]))
	put(uint64(b.IsRetracted[i]))
	put(uint64(b.PubYears[i]))
	if b.PubDates[i] != nil {
		put(uint64(b.PubDates[i].Unix()))
	} else {
		put(0)
	}
	put(uint64(b.PrimaryTopicIDs[i]))
	put(uint64(len(b.TopicIDs[i])))
	for j, id := range b.TopicIDs[i] {
		put(uint64(id))
		var s uint32
		if j < len(b.TopicScores[i]) {
			s = math.Float32bits(b.TopicScores[i][j])
		}
		put(uint64(s))
	}
	put(b.PrimarySourceIDs[i])
	putStr(b.PrimarySourceTypes[i])
	if b.FWCIs[i] != nil {
		put(uint64(math.Float32bits(*b.FWCIs[i])))
		put(1)
	} else {
		put(0)
	}
	put(uint64(b.GeographyLoaded[i]))
	put(uint64(len(b.CountryCodes[i])))
	for _, code := range b.CountryCodes[i] {
		putStr(code)
	}
	put(uint64(len(b.InstitutionIDs[i])))
	for _, id := range b.InstitutionIDs[i] {
		put(id)
	}
	put(uint64(len(b.InstitutionNames[i])))
	for _, name := range b.InstitutionNames[i] {
		putStr(name)
	}
	put(0)
	return h.Sum64()
}
