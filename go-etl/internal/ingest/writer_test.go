package ingest

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"go-etl/internal/pipeline"
	"go-etl/internal/sink"
)

type memLedger struct {
	mu   sync.Mutex
	done map[string]bool
}

func newMemLedger() *memLedger { return &memLedger{done: map[string]bool{}} }

func (l *memLedger) MarkDone(_ context.Context, entity, key string) error {
	l.mu.Lock()
	l.done[entity+"|"+key] = true
	l.mu.Unlock()
	return nil
}

func (l *memLedger) Has(_ context.Context, entity, key string) (bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.done[entity+"|"+key], nil
}

func (l *memLedger) count() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.done)
}

type recordingSink struct {
	mu     sync.Mutex
	works  [][]uint64
	failOn int
	calls  int
	topics int
}

func (s *recordingSink) WriteWorksBatch(_ context.Context, b *sink.WorksBatch) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if s.failOn > 0 && s.calls == s.failOn {
		return errors.New("insert failed")
	}
	ids := append([]uint64(nil), b.WorkIDs...)
	s.works = append(s.works, ids)
	return nil
}

func (s *recordingSink) WriteTopicsBatch(_ context.Context, b *sink.TopicsBatch) error {
	s.mu.Lock()
	s.topics += b.Len()
	s.mu.Unlock()
	return nil
}

func (s *recordingSink) WriteInstitutionsBatch(context.Context, *sink.InstitutionsBatch) error {
	return nil
}

func (s *recordingSink) Close() error { return nil }

func worksPortion(key string, updated time.Time, typ string, ids ...uint64) Portion {
	b := sink.NewWorksBatch(len(ids))
	for _, id := range ids {
		b.WorkIDs = append(b.WorkIDs, id)
		b.UpdatedDates = append(b.UpdatedDates, updated)
		b.WorkTypes = append(b.WorkTypes, typ)
		b.PrimaryFieldIDs = append(b.PrimaryFieldIDs, 17)
		b.IsRetracted = append(b.IsRetracted, 0)
		b.PubYears = append(b.PubYears, 2024)
		b.PubDates = append(b.PubDates, nil)
		b.PrimaryTopicIDs = append(b.PrimaryTopicIDs, 1)
		b.TopicIDs = append(b.TopicIDs, []uint32{1})
		b.TopicScores = append(b.TopicScores, []float32{0.5})
		b.PrimarySourceIDs = append(b.PrimarySourceIDs, 0)
		b.PrimarySourceTypes = append(b.PrimarySourceTypes, "")
		b.FWCIs = append(b.FWCIs, nil)
		b.GeographyLoaded = append(b.GeographyLoaded, 1)
		b.CountryCodes = append(b.CountryCodes, []string{"US"})
		b.InstitutionIDs = append(b.InstitutionIDs, []uint64{42})
		b.InstitutionNames = append(b.InstitutionNames, []string{"MIT"})
	}
	return Portion{Entity: EntityWorks, ObjectKey: key, Attempt: 1, Works: b}
}

func eofPortion(key string) Portion {
	return Portion{Entity: EntityWorks, ObjectKey: key, Attempt: 1, EOF: true}
}

type orderedLedger struct {
	mu    sync.Mutex
	done  map[string]bool
	order []string
}

func newOrderedLedger() *orderedLedger {
	return &orderedLedger{done: map[string]bool{}}
}

func (l *orderedLedger) MarkDone(_ context.Context, entity, key string) error {
	l.mu.Lock()
	l.order = append(l.order, entity+"|"+key)
	l.done[entity+"|"+key] = true
	l.mu.Unlock()
	return nil
}

func (l *orderedLedger) Has(_ context.Context, entity, key string) (bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.done[entity+"|"+key], nil
}

func topicsPortion(key string, ids ...uint32) Portion {
	b := sink.NewTopicsBatch(len(ids))
	for _, id := range ids {
		b.TopicIDs = append(b.TopicIDs, id)
		b.DisplayNames = append(b.DisplayNames, "topic")
		b.Descriptions = append(b.Descriptions, "")
		b.SubfieldIDs = append(b.SubfieldIDs, 1)
		b.SubfieldNames = append(b.SubfieldNames, "subfield")
		b.FieldIDs = append(b.FieldIDs, 17)
		b.FieldNames = append(b.FieldNames, "CS")
		b.DomainIDs = append(b.DomainIDs, 1)
		b.DomainNames = append(b.DomainNames, "domain")
		b.WorksCounts = append(b.WorksCounts, 1)
		b.CitedByCounts = append(b.CitedByCounts, 1)
		b.UpdatedDates = append(b.UpdatedDates, time.Now())
	}
	return Portion{Entity: EntityTopics, ObjectKey: key, Attempt: 1, Topics: b}
}

func TestWriterConfirmsTopicsMarkerBeforeFileCheckpoints(t *testing.T) {
	t.Parallel()

	ledger := newOrderedLedger()
	w, err := NewWriter(WriterOptions{
		Sink: &recordingSink{}, Checkpoints: ledger,
		TopicsBatchSize: 10, TopicsMarkerKey: "release-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	ch := make(chan Portion, 4)
	ch <- topicsPortion("topics-file", 1, 2)
	ch <- Portion{Entity: EntityTopics, ObjectKey: "topics-file", Attempt: 1, EOF: true}
	close(ch)

	res, err := w.Run(t.Context(), ch)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if res.TopicsWritten != 2 {
		t.Fatalf("topics written = %d, want 2", res.TopicsWritten)
	}
	if len(ledger.order) < 2 {
		t.Fatalf("ledger order = %v", ledger.order)
	}
	if ledger.order[0] != "topics_nonempty|release-1" {
		t.Fatalf("first ledger write = %q, want the topics marker", ledger.order[0])
	}
	if ledger.order[len(ledger.order)-1] != "topics|topics-file" {
		t.Fatalf("last ledger write = %q, want the file checkpoint", ledger.order[len(ledger.order)-1])
	}
}

func TestWriterDoesNotMarkEmptyTopics(t *testing.T) {
	t.Parallel()

	ledger := newOrderedLedger()
	w, err := NewWriter(WriterOptions{
		Sink: &recordingSink{}, Checkpoints: ledger,
		TopicsBatchSize: 10, TopicsMarkerKey: "release-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	ch := make(chan Portion, 2)
	ch <- Portion{Entity: EntityTopics, ObjectKey: "topics-file", Attempt: 1, EOF: true}
	close(ch)

	if _, err := w.Run(t.Context(), ch); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(ledger.order) != 1 || ledger.order[0] != "topics|topics-file" {
		t.Fatalf("ledger order = %v, want only the filtered-file checkpoint", ledger.order)
	}
}

type blockingSink struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (s *blockingSink) WriteWorksBatch(ctx context.Context, _ *sink.WorksBatch) error {
	s.once.Do(func() { close(s.entered) })
	select {
	case <-s.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *blockingSink) WriteTopicsBatch(context.Context, *sink.TopicsBatch) error { return nil }
func (s *blockingSink) WriteInstitutionsBatch(context.Context, *sink.InstitutionsBatch) error {
	return nil
}
func (s *blockingSink) Close() error { return nil }

func TestWriterStopLetsBlockedInsertFinish(t *testing.T) {
	t.Parallel()

	sink := &blockingSink{entered: make(chan struct{}), release: make(chan struct{})}
	ledger := newMemLedger()
	w, err := NewWriter(WriterOptions{
		Sink: sink, Checkpoints: ledger, WorksBatchSize: 10,
		FinalTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	ch := make(chan Portion, 4)
	now := time.Date(2026, 10, 14, 0, 0, 0, 0, time.UTC)
	ch <- worksPortion("file-a", now, "article", 1)
	ch <- eofPortion("file-a")
	ch <- worksPortion("file-b", now, "article", 2)
	close(ch)

	type outcome struct {
		res Result
		err error
	}
	done := make(chan outcome, 1)
	go func() {
		res, err := w.Run(ctx, ch)
		done <- outcome{res: res, err: err}
	}()

	<-sink.entered
	cancel()
	select {
	case out := <-done:
		t.Fatalf("writer returned before the INSERT was released: %v", out.err)
	case <-time.After(100 * time.Millisecond):
	}
	close(sink.release)
	out := <-done
	if out.err != nil {
		t.Fatalf("Run: %v", out.err)
	}
	if out.res.Written != 2 {
		t.Fatalf("written = %d, want 2", out.res.Written)
	}
	if ok, _ := ledger.Has(t.Context(), "works", "file-a"); !ok {
		t.Fatal("fully read file-a must be checkpointed")
	}
	if ok, _ := ledger.Has(t.Context(), "works", "file-b"); ok {
		t.Fatal("file-b has no EOF and must not be checkpointed")
	}
}

func TestWriterFinalizeTimeoutFails(t *testing.T) {
	t.Parallel()

	sink := &blockingSink{entered: make(chan struct{}), release: make(chan struct{})}
	w, err := NewWriter(WriterOptions{
		Sink: sink, Checkpoints: newMemLedger(), WorksBatchSize: 10,
		FinalTimeout: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	ch := make(chan Portion, 3)
	now := time.Date(2026, 10, 14, 0, 0, 0, 0, time.UTC)
	ch <- worksPortion("file-a", now, "article", 1)
	ch <- eofPortion("file-a")
	close(ch)

	done := make(chan error, 1)
	go func() {
		_, err := w.Run(ctx, ch)
		done <- err
	}()
	<-sink.entered
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, ErrFinalizeTimeout) {
			t.Fatalf("err = %v, want ErrFinalizeTimeout", err)
		}
		if errors.Is(err, context.Canceled) {
			t.Fatalf("timeout must not be reported as a plain cancellation: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("writer did not stop after the finalization timeout")
	}
}

func TestWriterDuplicateWaitsForOriginalInsert(t *testing.T) {
	t.Parallel()

	snk := &recordingSink{}
	ledger := newMemLedger()
	w, err := NewWriter(WriterOptions{Sink: snk, Checkpoints: ledger, WorksBatchSize: 10})
	if err != nil {
		t.Fatal(err)
	}
	ch := make(chan Portion, 8)
	now := time.Date(2026, 10, 14, 0, 0, 0, 0, time.UTC)
	ch <- worksPortion("file-a", now, "article", 7)
	ch <- worksPortion("file-b", now, "article", 7)
	ch <- eofPortion("file-a")
	ch <- eofPortion("file-b")
	close(ch)

	res, err := w.Run(t.Context(), ch)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if res.Written != 1 || res.DedupDropped != 1 {
		t.Fatalf("res = %+v, want written=1 dedup=1", res)
	}
	for _, file := range []string{"file-a", "file-b"} {
		if ok, _ := ledger.Has(t.Context(), "works", file); !ok {
			t.Fatalf("%s must be checkpointed after the shared INSERT", file)
		}
	}
}

func TestWriterDuplicateCheckpointsStayClosedOnInsertFailure(t *testing.T) {
	t.Parallel()

	snk := &recordingSink{failOn: 1}
	ledger := newMemLedger()
	w, err := NewWriter(WriterOptions{Sink: snk, Checkpoints: ledger, WorksBatchSize: 10})
	if err != nil {
		t.Fatal(err)
	}
	ch := make(chan Portion, 8)
	now := time.Date(2026, 10, 14, 0, 0, 0, 0, time.UTC)
	ch <- worksPortion("file-a", now, "article", 7)
	ch <- worksPortion("file-b", now, "article", 7)
	ch <- eofPortion("file-a")
	ch <- eofPortion("file-b")
	close(ch)

	if _, err := w.Run(t.Context(), ch); err == nil {
		t.Fatal("Run must fail when the shared INSERT fails")
	}
	if ledger.count() != 0 {
		t.Fatalf("checkpoints = %d, want none after a failed INSERT", ledger.count())
	}
}

func TestWriterDuplicateInsideOneFile(t *testing.T) {
	t.Parallel()

	ledger := newMemLedger()
	w, err := NewWriter(WriterOptions{Sink: &recordingSink{}, Checkpoints: ledger, WorksBatchSize: 10})
	if err != nil {
		t.Fatal(err)
	}
	ch := make(chan Portion, 4)
	now := time.Date(2026, 10, 14, 0, 0, 0, 0, time.UTC)
	ch <- worksPortion("file-a", now, "article", 7, 7)
	ch <- eofPortion("file-a")
	close(ch)

	res, err := w.Run(t.Context(), ch)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if res.Written != 1 || res.DedupDropped != 1 {
		t.Fatalf("res = %+v, want written=1 dedup=1", res)
	}
	if ok, _ := ledger.Has(t.Context(), "works", "file-a"); !ok {
		t.Fatal("file-a must be checkpointed")
	}
}

func TestWriterRejectsGeographyConflict(t *testing.T) {
	t.Parallel()

	ledger := newMemLedger()
	w, err := NewWriter(WriterOptions{Sink: &recordingSink{}, Checkpoints: ledger, WorksBatchSize: 10})
	if err != nil {
		t.Fatal(err)
	}
	ch := make(chan Portion, 8)
	now := time.Date(2026, 10, 14, 0, 0, 0, 0, time.UTC)
	first := worksPortion("file-a", now, "article", 7)
	second := worksPortion("file-b", now, "article", 7)
	second.Works.CountryCodes[0] = []string{"CA"}
	ch <- first
	ch <- second
	ch <- eofPortion("file-a")
	ch <- eofPortion("file-b")
	close(ch)

	if _, err := w.Run(t.Context(), ch); !errors.Is(err, pipeline.ErrCorpusIncomplete) {
		t.Fatalf("Run error = %v, want corpus_incomplete", err)
	}
	if ledger.count() != 0 {
		t.Fatalf("checkpoints = %d, want none after a geography conflict", ledger.count())
	}
}

func TestWriterMergesFilesIntoLargerBatch(t *testing.T) {
	t.Parallel()

	snk := &recordingSink{}
	ledger := newMemLedger()
	w, err := NewWriter(WriterOptions{Sink: snk, Checkpoints: ledger, WorksBatchSize: 4})
	if err != nil {
		t.Fatal(err)
	}
	ch := make(chan Portion, 8)
	now := time.Date(2026, 10, 14, 0, 0, 0, 0, time.UTC)
	ch <- worksPortion("file-a", now, "article", 1, 2)
	ch <- worksPortion("file-b", now, "article", 3, 4)
	ch <- eofPortion("file-a")
	ch <- eofPortion("file-b")
	close(ch)

	res, err := w.Run(t.Context(), ch)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(snk.works) != 1 || len(snk.works[0]) != 4 {
		t.Fatalf("batches = %v, want one 4-row batch", snk.works)
	}
	if res.Written != 4 || res.FilesDone != 2 || ledger.count() != 2 {
		t.Fatalf("res=%+v checkpoints=%d", res, ledger.count())
	}
}

func TestWriterDeduplicatesSameVersionAndContent(t *testing.T) {
	t.Parallel()

	snk := &recordingSink{}
	ledger := newMemLedger()
	w, err := NewWriter(WriterOptions{Sink: snk, Checkpoints: ledger, WorksBatchSize: 10})
	if err != nil {
		t.Fatal(err)
	}
	ch := make(chan Portion, 8)
	now := time.Date(2026, 10, 14, 0, 0, 0, 0, time.UTC)
	ch <- worksPortion("file-a", now, "article", 7)
	ch <- worksPortion("file-b", now, "article", 7) // retry: equivalent row
	ch <- eofPortion("file-a")
	ch <- eofPortion("file-b")
	close(ch)

	res, err := w.Run(t.Context(), ch)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if res.Written != 1 || res.DedupDropped != 1 {
		t.Fatalf("res=%+v, want written=1 dedup=1", res)
	}
	if res.FilesDone != 2 || ledger.count() != 2 {
		t.Fatalf("both retried files must be checkpointed: res=%+v checkpoints=%d", res, ledger.count())
	}
}

func TestWriterRejectsConflictingContent(t *testing.T) {
	t.Parallel()

	w, err := NewWriter(WriterOptions{Sink: &recordingSink{}, Checkpoints: newMemLedger(), WorksBatchSize: 10})
	if err != nil {
		t.Fatal(err)
	}
	ch := make(chan Portion, 4)
	now := time.Date(2026, 10, 14, 0, 0, 0, 0, time.UTC)
	ch <- worksPortion("file-a", now, "article", 9)
	ch <- worksPortion("file-b", now, "preprint", 9) // same id+version, other content
	close(ch)

	_, err = w.Run(t.Context(), ch)
	if !errors.Is(err, pipeline.ErrCorpusIncomplete) {
		t.Fatalf("err = %v, want corpus_incomplete", err)
	}
}

func TestWriterFlushesTailOnStop(t *testing.T) {
	t.Parallel()

	snk := &recordingSink{}
	w, err := NewWriter(WriterOptions{Sink: snk, WorksBatchSize: 10, FinalTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Stop happened before the writer saw the portion
	ch := make(chan Portion, 2)
	now := time.Date(2026, 10, 14, 0, 0, 0, 0, time.UTC)
	ch <- worksPortion("file-a", now, "article", 11)
	close(ch)

	res, err := w.Run(ctx, ch)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if res.Written != 1 || len(snk.works) != 1 {
		t.Fatalf("tail must be inserted under the completion context: res=%+v batches=%v", res, snk.works)
	}
}
