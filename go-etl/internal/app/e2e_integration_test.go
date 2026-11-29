//go:build integration

package app

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	ch "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/parquet-go/parquet-go"

	"go-etl/internal/adapters/s3"
	etlch "go-etl/internal/clickhouse"
	"go-etl/internal/httpapi"
	"go-etl/internal/ingest"
	"go-etl/internal/jobs"
	"go-etl/internal/normalizer"
	"go-etl/internal/pipeline"
	"go-etl/internal/sink"
)

type rewriteTransport struct{ target *url.URL }

func (t rewriteTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	clone := req.Clone(req.Context())
	clone.URL.Scheme = t.target.Scheme
	clone.URL.Host = t.target.Host
	clone.Host = t.target.Host
	return http.DefaultTransport.RoundTrip(clone)
}

func parquetBytes[T any](t *testing.T, rows []T) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := parquet.NewGenericWriter[T](&buf)
	if _, err := w.Write(rows); err != nil {
		t.Fatalf("parquet write: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("parquet close: %v", err)
	}
	return buf.Bytes()
}

func ptr[T any](v T) *T { return &v }

func manifestBytes(t *testing.T, entity string, files map[string][]byte) []byte {
	t.Helper()
	entries := make([]s3.ManifestEntry, 0, len(files))
	for key, data := range files {
		entries = append(entries, s3.ManifestEntry{
			URL:  "s3://openalex/" + key,
			Meta: s3.ManifestMeta{ContentLength: int64(len(data)), RecordCount: 0},
		})
	}
	// Stable order for the manifest itself; the release id sorts its own copy.
	for i := 1; i < len(entries); i++ {
		for j := i; j > 0 && entries[j].URL < entries[j-1].URL; j-- {
			entries[j], entries[j-1] = entries[j-1], entries[j]
		}
	}
	m := s3.Manifest{Entity: entity, Format: "parquet", Date: "2026-11-07", Files: entries}
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}
	return raw
}

func TestLocalIngestPublishesWorksAndTopics(t *testing.T) {
	testAddr := os.Getenv("CLICKHOUSE_TEST_ADDR")
	if testAddr == "" {
		t.Skip("CLICKHOUSE_TEST_ADDR is not set; refusing to clean a database without an explicit test address")
	}
	etlPass := os.Getenv("CLICKHOUSE_ETL_WRITER_PASSWORD")
	pipePass := os.Getenv("CLICKHOUSE_GO_WRITER_PASSWORD")
	if etlPass == "" || pipePass == "" {
		t.Skip("CLICKHOUSE_ETL_WRITER_PASSWORD/CLICKHOUSE_GO_WRITER_PASSWORD are not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	admin, err := ch.Open(&ch.Options{Addr: []string{testAddr}, Auth: ch.Auth{Database: "openalex"}})
	if err != nil {
		t.Skipf("test ClickHouse is not available: %v", err)
	}
	defer admin.Close()
	for _, q := range []string{
		"TRUNCATE TABLE openalex.works",
		"TRUNCATE TABLE openalex.dim_topics",
		"TRUNCATE TABLE openalex.etl_checkpoints",
		"TRUNCATE TABLE openalex.pipeline_state",
		`INSERT INTO openalex.pipeline_state
		 (id, state_revision, snapshot_date, data_updated_at, data_version, load_state,
		  loading_snapshot_date, loading_manifest_id, instance_id, job_id,
		  analysis_data_version, analysis_snapshot_date, analysis_completed_at, load_phase)
		 VALUES (1, 0, NULL, NULL, 0, 'idle', NULL, '', '', '', 0, NULL, NULL, 'none')`,
	} {
		if err := admin.Exec(ctx, q); err != nil {
			t.Fatalf("init local stand: %v", err)
		}
	}

	cs := &normalizer.ParquetPrimaryTopic{
		ID:    ptr("https://openalex.org/T10001"),
		Field: &normalizer.ParquetIDRef{ID: ptr("https://openalex.org/fields/17")},
	}
	workRows := []normalizer.ParquetWork{
		{
			ID: ptr("https://openalex.org/W900001"), Type: ptr("article"),
			PublicationYear: ptr(int32(2024)), PublicationDate: ptr(int32(20000)),
			UpdatedDate: ptr(int64(time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC).UnixMicro())),
			IsRetracted: ptr(false), PrimaryTopic: cs,
			Topics: []normalizer.ParquetWorkTopic{{ID: ptr("https://openalex.org/T10001"), Score: ptr(float32(0.9))}},
			Authorships: []normalizer.ParquetAuthorship{{
				Countries: []string{" us ", "ca"},
				Institutions: []normalizer.ParquetAffiliation{{
					ID: ptr("https://openalex.org/I42"), CountryCode: ptr("US"), DisplayName: ptr("MIT"),
				}},
			}},
		},
		{
			ID: ptr("https://openalex.org/W900002"), Type: ptr("preprint"),
			PublicationYear: ptr(int32(2025)), PublicationDate: ptr(int32(20400)),
			UpdatedDate: ptr(int64(time.Date(2026, 11, 7, 0, 0, 0, 0, time.UTC).UnixMicro())),
			IsRetracted: ptr(false), PrimaryTopic: cs,
			Topics: []normalizer.ParquetWorkTopic{{ID: ptr("https://openalex.org/T10002"), Score: ptr(float32(0.4))}},
		},
	}
	topicRows := []normalizer.ParquetTopic{{
		ID: ptr("https://openalex.org/T10001"), DisplayName: ptr("Machine Learning"),
		Subfield: &normalizer.ParquetNamedRef{ID: ptr("https://openalex.org/subfields/1702"), DisplayName: ptr("AI")},
		Field:    &normalizer.ParquetNamedRef{ID: ptr("https://openalex.org/fields/17"), DisplayName: ptr("CS")},
		Domain:   &normalizer.ParquetNamedRef{ID: ptr("https://openalex.org/domains/1"), DisplayName: ptr("Physical")},
	}}

	worksKey := "data/parquet/works/updated_date=2026-11-07/part_0.parquet"
	topicsKey := "data/parquet/topics/part_0.parquet"
	worksParquet := parquetBytes(t, workRows)
	topicsParquet := parquetBytes(t, topicRows)
	objects := map[string][]byte{
		worksKey:  worksParquet,
		topicsKey: topicsParquet,
	}
	objects["data/parquet/works/manifest.json"] = manifestBytes(t, "works", map[string][]byte{worksKey: worksParquet})
	objects["data/parquet/topics/manifest.json"] = manifestBytes(t, "topics", map[string][]byte{topicsKey: topicsParquet})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/")
		data, ok := objects[key]
		if !ok {
			http.NotFound(w, r)
			return
		}
		rangeHdr := r.Header.Get("Range")
		if rangeHdr == "" {
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			_, _ = w.Write(data)
			return
		}
		parts := strings.Split(strings.TrimPrefix(rangeHdr, "bytes="), "-")
		start, _ := strconv.ParseInt(parts[0], 10, 64)
		end, _ := strconv.ParseInt(parts[1], 10, 64)
		if start < 0 || end >= int64(len(data)) || end < start {
			http.Error(w, "bad range", http.StatusRequestedRangeNotSatisfiable)
			return
		}
		slice := data[start : end+1]
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
		w.Header().Set("Content-Length", strconv.Itoa(len(slice)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(slice)
	}))
	defer srv.Close()
	target, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	hc := &http.Client{Transport: rewriteTransport{target: target}}
	client, err := s3.NewAnonymousClient(ctx, s3.WithHTTPClient(hc))
	if err != nil {
		t.Fatal(err)
	}

	dataConn, err := etlch.Open(ctx, etlch.RoleETLWriter, etlch.Options{
		Addr: testAddr, Database: "openalex", User: "etl_writer", Password: etlPass,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer dataConn.Close()
	pipeDB, err := etlch.OpenSQL(etlch.RolePipelineWriter, etlch.Options{
		Addr: testAddr, Database: "openalex", User: "pipeline_writer", Password: pipePass,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pipeDB.Close()
	slot, err := pipeline.NewSlot(pipeDB)
	if err != nil {
		t.Fatal(err)
	}
	store, err := pipeline.NewStore(slot, "openalex")
	if err != nil {
		t.Fatal(err)
	}
	ckpt, err := pipeline.NewCheckpointStore(dataConn, "openalex")
	if err != nil {
		t.Fatal(err)
	}
	snk, err := sink.NewClickHouseSink(dataConn, "openalex")
	if err != nil {
		t.Fatal(err)
	}
	backend := New(Config{
		S3: client, Sink: snk, Pipeline: store, Checkpoints: ckpt,
		CheckpointDir: t.TempDir(),
		TargetHost:    "127.0.0.1", TargetPort: 9000,
	}, nil)

	manager := jobs.NewManager()
	job, err := manager.Start(ctx, jobs.KindIngest, func(ctx context.Context, j *jobs.Job) error {
		return backend.RunIngest(ctx, j, httpapi.IngestRequest{Source: "s3", ShardTotal: 1})
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-job.Done():
	case <-ctx.Done():
		t.Fatal("job did not finish")
	}
	if err := job.Err(); err != nil {
		t.Fatalf("ingest failed: %v", err)
	}

	st, err := store.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !st.Published() || st.DataVersion != 1 || st.SnapshotDate == nil ||
		st.SnapshotDate.Format("2006-01-02") != "2026-11-07" {
		t.Fatalf("state after ingest = %+v", st)
	}

	var works, topics, checkpoints, markers uint64
	for _, q := range []struct {
		name string
		sql  string
		dst  *uint64
	}{
		{"works", "SELECT count() FROM openalex.works", &works},
		{"topics", "SELECT count() FROM openalex.dim_topics", &topics},
		{"checkpoints", "SELECT count() FROM openalex.etl_checkpoints", &checkpoints},
		{"markers", "SELECT count() FROM openalex.etl_checkpoints FINAL WHERE entity = 'topics_nonempty'", &markers},
	} {
		if err := admin.QueryRow(ctx, q.sql).Scan(q.dst); err != nil {
			t.Fatalf("%s: %v", q.name, err)
		}
	}
	if works != 2 || topics != 1 || checkpoints != 3 || markers != 1 {
		t.Fatalf("works=%d topics=%d checkpoints=%d markers=%d, want 2/1/3/1", works, topics, checkpoints, markers)
	}

	var loaded bool
	var countries []string
	var institutionIDs []uint64
	var institutionNames []string
	if err := admin.QueryRow(ctx,
		"SELECT geography_loaded, country_codes, institution_ids, institution_names FROM openalex.works FINAL WHERE work_id = 900001").
		Scan(&loaded, &countries, &institutionIDs, &institutionNames); err != nil {
		t.Fatalf("geography: %v", err)
	}
	if !loaded || len(countries) != 2 || countries[0] != "CA" || countries[1] != "US" ||
		len(institutionIDs) != 1 || institutionIDs[0] != 42 ||
		len(institutionNames) != 1 || institutionNames[0] != "MIT" {
		t.Fatalf("geography = %v %v %v %v", loaded, countries, institutionIDs, institutionNames)
	}
	if err := admin.QueryRow(ctx,
		"SELECT geography_loaded, country_codes, institution_ids, institution_names FROM openalex.works FINAL WHERE work_id = 900002").
		Scan(&loaded, &countries, &institutionIDs, &institutionNames); err != nil {
		t.Fatalf("empty geography: %v", err)
	}
	if !loaded || len(countries) != 0 || len(institutionIDs) != 0 || len(institutionNames) != 0 {
		t.Fatalf("empty geography = %v %v %v %v", loaded, countries, institutionIDs, institutionNames)
	}

	if err := admin.Exec(ctx,
		"ALTER TABLE openalex.etl_checkpoints DELETE WHERE entity = 'topics_nonempty' SETTINGS mutations_sync = 2"); err != nil {
		t.Fatalf("delete topics marker: %v", err)
	}
	if err := admin.Exec(ctx,
		`INSERT INTO openalex.pipeline_state
		 (id, state_revision, snapshot_date, data_updated_at, data_version, load_state,
		  loading_snapshot_date, loading_manifest_id, instance_id, job_id,
		  analysis_data_version, analysis_snapshot_date, analysis_completed_at, load_phase)
		 SELECT 1, state_revision + 1, snapshot_date, data_updated_at, data_version, 'loading',
		        snapshot_date, loading_manifest_id, 'inst-old', 'job-old',
		        analysis_data_version, analysis_snapshot_date, analysis_completed_at, 'incremental'
		   FROM openalex.pipeline_state
		  ORDER BY state_revision DESC LIMIT 1`); err != nil {
		t.Fatalf("prepare old-version loading row: %v", err)
	}

	job2, err := manager.Start(ctx, jobs.KindIngest, func(ctx context.Context, j *jobs.Job) error {
		return backend.RunIngest(ctx, j, httpapi.IngestRequest{Source: "s3", ShardTotal: 1})
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-job2.Done():
	case <-ctx.Done():
		t.Fatal("resumed job did not finish")
	}
	if err := job2.Err(); err != nil {
		t.Fatalf("resumed ingest failed: %v", err)
	}
	st2, err := store.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if st2.DataVersion != 2 || st2.LoadState != pipeline.LoadIdle || st2.Phase != pipeline.PhaseNone {
		t.Fatalf("state after old-version resume = %+v, want published version 2", st2)
	}
	if err := admin.QueryRow(ctx,
		"SELECT count() FROM openalex.etl_checkpoints FINAL WHERE entity = 'topics_nonempty'").Scan(&markers); err != nil {
		t.Fatal(err)
	}
	if markers != 1 {
		t.Fatalf("topics marker after resume = %d, want 1", markers)
	}
}

func TestRestartClearsTablesAndKeepsCache(t *testing.T) {
	testAddr := os.Getenv("CLICKHOUSE_TEST_ADDR")
	if testAddr == "" {
		t.Skip("CLICKHOUSE_TEST_ADDR is not set")
	}
	pipePass := os.Getenv("CLICKHOUSE_GO_WRITER_PASSWORD")
	if pipePass == "" {
		t.Skip("CLICKHOUSE_GO_WRITER_PASSWORD is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	admin, err := ch.Open(&ch.Options{Addr: []string{testAddr}, Auth: ch.Auth{Database: "openalex"}})
	if err != nil {
		t.Skipf("test ClickHouse is not available: %v", err)
	}
	defer admin.Close()
	for _, q := range []string{
		"TRUNCATE TABLE openalex.works",
		"TRUNCATE TABLE openalex.dim_topics",
		"TRUNCATE TABLE openalex.etl_checkpoints",
		"TRUNCATE TABLE openalex.cache_period",
		"TRUNCATE TABLE openalex.pipeline_state",
		`INSERT INTO openalex.pipeline_state
		 (id, state_revision, snapshot_date, data_updated_at, data_version, load_state,
		  loading_snapshot_date, loading_manifest_id, instance_id, job_id,
		  analysis_data_version, analysis_snapshot_date, analysis_completed_at, load_phase)
		 VALUES (1, 0, '2026-10-14', now64(6), 1, 'idle', NULL, 'old-release', 'inst-old', 'job-old',
		         1, '2026-10-14', now64(6), 'none')`,
		"INSERT INTO openalex.works (work_id, source_updated_at, type, primary_field_id, is_retracted, publication_year, publication_date, primary_topic_id, topic_ids, topic_scores, primary_source_id, primary_source_type, fwci, has_fwci) VALUES (1, now64(6), 'article', 17, false, 2024, 20240101, 1, [1], [0.5], 0, '', 0, true)",
		"INSERT INTO openalex.dim_topics VALUES (1, 'topic', 1, 'subfield')",
		"INSERT INTO openalex.etl_checkpoints VALUES ('works', 'old-file', now64(6))",
		"INSERT INTO openalex.cache_period VALUES (2026, 1, 'cs', 0, 1, 100)",
	} {
		if err := admin.Exec(ctx, q); err != nil {
			t.Fatalf("prepare: %v", err)
		}
	}

	pipeDB, err := etlch.OpenSQL(etlch.RolePipelineWriter, etlch.Options{
		Addr: testAddr, Database: "openalex", User: "pipeline_writer", Password: pipePass,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pipeDB.Close()
	slot, err := pipeline.NewSlot(pipeDB)
	if err != nil {
		t.Fatal(err)
	}
	store, err := pipeline.NewStore(slot, "openalex")
	if err != nil {
		t.Fatal(err)
	}

	if _, err := store.Restart(ctx, pipeline.RestartParams{
		InstanceID: "inst-new", JobID: "job-new", ManifestID: "new-release",
		SnapshotDate: time.Date(2026, 10, 21, 0, 0, 0, 0, time.UTC),
	}); err != nil {
		t.Fatalf("Restart with the Go password: %v", err)
	}

	st, err := store.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if st.LoadState != pipeline.LoadLoading || st.Phase != pipeline.PhaseFull {
		t.Fatalf("state = %s/%s, want loading/full", st.LoadState, st.Phase)
	}
	for _, table := range []string{"works", "dim_topics", "etl_checkpoints"} {
		var n uint64
		if err := admin.QueryRow(ctx, "SELECT count() FROM openalex."+table).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n != 0 {
			t.Fatalf("%s has %d row(s) after restart", table, n)
		}
	}
	var cache uint64
	if err := admin.QueryRow(ctx, "SELECT count() FROM openalex.cache_period").Scan(&cache); err != nil {
		t.Fatal(err)
	}
	if cache != 1 {
		t.Fatalf("cache_period = %d, want the old cache preserved", cache)
	}

	var one uint64
	if err := pipeDB.QueryRowContext(ctx, "SELECT count() FROM openalex.works").Scan(&one); err == nil {
		t.Fatal("Go password must not be able to SELECT works")
	}
	if err := pipeDB.QueryRowContext(ctx, "SELECT count() FROM openalex.dim_topics").Scan(&one); err == nil {
		t.Fatal("Go password must not be able to SELECT dim_topics")
	}
}

func TestRestartResumesAfterMidwayCleanupFailure(t *testing.T) {
	testAddr := os.Getenv("CLICKHOUSE_TEST_ADDR")
	if testAddr == "" {
		t.Skip("CLICKHOUSE_TEST_ADDR is not set")
	}
	pipePass := os.Getenv("CLICKHOUSE_GO_WRITER_PASSWORD")
	if pipePass == "" {
		t.Skip("CLICKHOUSE_GO_WRITER_PASSWORD is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	admin, err := ch.Open(&ch.Options{Addr: []string{testAddr}, Auth: ch.Auth{Database: "openalex"}})
	if err != nil {
		t.Skipf("test ClickHouse is not available: %v", err)
	}
	defer admin.Close()
	resetTestStand(ctx, t, admin)
	if err := admin.Exec(ctx, "DROP TABLE IF EXISTS openalex.dim_topics_bak"); err != nil {
		t.Fatal(err)
	}
	if err := admin.Exec(ctx,
		"INSERT INTO openalex.works (work_id, source_updated_at, type, primary_field_id, is_retracted, publication_year, publication_date, primary_topic_id, topic_ids, topic_scores, primary_source_id, primary_source_type, fwci, has_fwci) VALUES (1, now64(6), 'article', 17, false, 2024, 20240101, 1, [1], [0.5], 0, '', 0, true)"); err != nil {
		t.Fatal(err)
	}

	pipeDB, err := etlch.OpenSQL(etlch.RolePipelineWriter, etlch.Options{
		Addr: testAddr, Database: "openalex", User: "pipeline_writer", Password: pipePass,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pipeDB.Close()
	slot, err := pipeline.NewSlot(pipeDB)
	if err != nil {
		t.Fatal(err)
	}
	store, err := pipeline.NewStore(slot, "openalex")
	if err != nil {
		t.Fatal(err)
	}
	params := pipeline.RestartParams{
		InstanceID: "inst-midfail", JobID: "job-midfail", ManifestID: "release-midfail",
		SnapshotDate: time.Date(2026, 10, 21, 0, 0, 0, 0, time.UTC),
	}
	if err := admin.Exec(ctx, "RENAME TABLE openalex.dim_topics TO openalex.dim_topics_bak"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Restart(ctx, params); err == nil {
		t.Fatal("Restart must fail while dim_topics is unavailable")
	}
	st, err := store.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if st.LoadState != pipeline.LoadLoading || st.Phase != pipeline.PhaseResetting {
		t.Fatalf("state after failed cleanup = %s/%s, want loading/resetting", st.LoadState, st.Phase)
	}
	var works uint64
	if err := admin.QueryRow(ctx, "SELECT count() FROM openalex.works").Scan(&works); err != nil {
		t.Fatal(err)
	}
	if works != 0 {
		t.Fatalf("works = %d after the first clear, want 0", works)
	}

	if err := admin.Exec(ctx, "RENAME TABLE openalex.dim_topics_bak TO openalex.dim_topics"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Restart(ctx, params); err != nil {
		t.Fatalf("resume resetting: %v", err)
	}
	st, err = store.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if st.LoadState != pipeline.LoadLoading || st.Phase != pipeline.PhaseFull {
		t.Fatalf("state after resume = %s/%s, want loading/full", st.LoadState, st.Phase)
	}
}

func TestIngestRejectedTopicsFailsWithoutPublishing(t *testing.T) {
	testAddr := os.Getenv("CLICKHOUSE_TEST_ADDR")
	if testAddr == "" {
		t.Skip("CLICKHOUSE_TEST_ADDR is not set")
	}
	etlPass := os.Getenv("CLICKHOUSE_ETL_WRITER_PASSWORD")
	pipePass := os.Getenv("CLICKHOUSE_GO_WRITER_PASSWORD")
	if etlPass == "" || pipePass == "" {
		t.Skip("CLICKHOUSE_ETL_WRITER_PASSWORD/CLICKHOUSE_GO_WRITER_PASSWORD are not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	cs := &normalizer.ParquetPrimaryTopic{
		ID:    ptr("https://openalex.org/T10001"),
		Field: &normalizer.ParquetIDRef{ID: ptr("https://openalex.org/fields/17")},
	}
	works := []normalizer.ParquetWork{{
		ID: ptr("https://openalex.org/W910001"), Type: ptr("article"),
		PublicationYear: ptr(int32(2024)), PublicationDate: ptr(int32(20000)),
		UpdatedDate: ptr(int64(time.Date(2026, 11, 7, 0, 0, 0, 0, time.UTC).UnixMicro())),
		IsRetracted: ptr(false), PrimaryTopic: cs,
		Topics: []normalizer.ParquetWorkTopic{{ID: ptr("https://openalex.org/T10001"), Score: ptr(float32(0.9))}},
	}}
	topics := []normalizer.ParquetTopic{{
		ID: ptr("broken"), DisplayName: ptr("rejected"),
	}}
	client, cleanup := newFixtureClient(t, works, topics)
	defer cleanup()

	admin, err := ch.Open(&ch.Options{Addr: []string{testAddr}, Auth: ch.Auth{Database: "openalex"}})
	if err != nil {
		t.Skipf("test ClickHouse is not available: %v", err)
	}
	defer admin.Close()
	resetTestStand(ctx, t, admin)

	dataConn, err := etlch.Open(ctx, etlch.RoleETLWriter, etlch.Options{
		Addr: testAddr, Database: "openalex", User: "etl_writer", Password: etlPass,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer dataConn.Close()
	pipeDB, err := etlch.OpenSQL(etlch.RolePipelineWriter, etlch.Options{
		Addr: testAddr, Database: "openalex", User: "pipeline_writer", Password: pipePass,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pipeDB.Close()
	slot, err := pipeline.NewSlot(pipeDB)
	if err != nil {
		t.Fatal(err)
	}
	store, err := pipeline.NewStore(slot, "openalex")
	if err != nil {
		t.Fatal(err)
	}
	ckpt, err := pipeline.NewCheckpointStore(dataConn, "openalex")
	if err != nil {
		t.Fatal(err)
	}
	snk, err := sink.NewClickHouseSink(dataConn, "openalex")
	if err != nil {
		t.Fatal(err)
	}
	backend := New(Config{
		S3: client, Sink: snk, Pipeline: store, Checkpoints: ckpt,
		CheckpointDir: t.TempDir(),
		TargetHost:    "127.0.0.1", TargetPort: 9000,
	}, nil)
	manager := jobs.NewManager()
	job, err := manager.Start(ctx, jobs.KindIngest, func(ctx context.Context, j *jobs.Job) error {
		return backend.RunIngest(ctx, j, httpapi.IngestRequest{Source: "s3", ShardTotal: 1})
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-job.Done():
	case <-ctx.Done():
		t.Fatal("job did not finish")
	}
	if err := job.Err(); !errors.Is(err, pipeline.ErrCorpusIncomplete) {
		t.Fatalf("job error = %v, want corpus_incomplete", err)
	}

	st, err := store.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if st.LoadState != pipeline.LoadLoading || st.Phase != pipeline.PhaseFull {
		t.Fatalf("state = %s/%s, want loading/full", st.LoadState, st.Phase)
	}
	if st.DataVersion != 0 || st.SnapshotDate != nil {
		t.Fatalf("failed load must not publish: %+v", st)
	}
}

func newFixtureClient(t *testing.T, worksRows []normalizer.ParquetWork, topicsRows []normalizer.ParquetTopic) (*s3.Client, func()) {
	t.Helper()
	worksKey := "data/parquet/works/updated_date=2026-11-07/part_0.parquet"
	topicsKey := "data/parquet/topics/part_0.parquet"
	worksParquet := parquetBytes(t, worksRows)
	topicsParquet := parquetBytes(t, topicsRows)
	objects := map[string][]byte{
		worksKey:  worksParquet,
		topicsKey: topicsParquet,
	}
	objects["data/parquet/works/manifest.json"] = manifestBytes(t, "works", map[string][]byte{worksKey: worksParquet})
	objects["data/parquet/topics/manifest.json"] = manifestBytes(t, "topics", map[string][]byte{topicsKey: topicsParquet})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/")
		data, ok := objects[key]
		if !ok {
			http.NotFound(w, r)
			return
		}
		rangeHdr := r.Header.Get("Range")
		if rangeHdr == "" {
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			_, _ = w.Write(data)
			return
		}
		parts := strings.Split(strings.TrimPrefix(rangeHdr, "bytes="), "-")
		start, _ := strconv.ParseInt(parts[0], 10, 64)
		end, _ := strconv.ParseInt(parts[1], 10, 64)
		if start < 0 || end >= int64(len(data)) || end < start {
			http.Error(w, "bad range", http.StatusRequestedRangeNotSatisfiable)
			return
		}
		slice := data[start : end+1]
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
		w.Header().Set("Content-Length", strconv.Itoa(len(slice)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(slice)
	}))
	target, err := url.Parse(srv.URL)
	if err != nil {
		srv.Close()
		t.Fatal(err)
	}
	hc := &http.Client{Transport: rewriteTransport{target: target}}
	client, err := s3.NewAnonymousClient(context.Background(), s3.WithHTTPClient(hc))
	if err != nil {
		srv.Close()
		t.Fatal(err)
	}
	return client, srv.Close
}

func resetTestStand(ctx context.Context, t *testing.T, admin ch.Conn) {
	t.Helper()
	for _, q := range []string{
		"TRUNCATE TABLE openalex.works",
		"TRUNCATE TABLE openalex.dim_topics",
		"TRUNCATE TABLE openalex.etl_checkpoints",
		"TRUNCATE TABLE openalex.pipeline_state",
		`INSERT INTO openalex.pipeline_state
		 (id, state_revision, snapshot_date, data_updated_at, data_version, load_state,
		  loading_snapshot_date, loading_manifest_id, instance_id, job_id,
		  analysis_data_version, analysis_snapshot_date, analysis_completed_at, load_phase)
		 VALUES (1, 0, NULL, NULL, 0, 'idle', NULL, '', '', '', 0, NULL, NULL, 'none')`,
	} {
		if err := admin.Exec(ctx, q); err != nil {
			t.Fatalf("reset test stand: %v", err)
		}
	}
}

func TestCorpusFilesReplaysTopicsWithoutMarker(t *testing.T) {
	testAddr := os.Getenv("CLICKHOUSE_TEST_ADDR")
	if testAddr == "" {
		t.Skip("CLICKHOUSE_TEST_ADDR is not set")
	}
	etlPass := os.Getenv("CLICKHOUSE_ETL_WRITER_PASSWORD")
	if etlPass == "" {
		t.Skip("CLICKHOUSE_ETL_WRITER_PASSWORD is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	admin, err := ch.Open(&ch.Options{Addr: []string{testAddr}, Auth: ch.Auth{Database: "openalex"}})
	if err != nil {
		t.Skipf("test ClickHouse is not available: %v", err)
	}
	defer admin.Close()
	if err := admin.Exec(ctx, "TRUNCATE TABLE openalex.etl_checkpoints"); err != nil {
		t.Fatal(err)
	}

	dataConn, err := etlch.Open(ctx, etlch.RoleETLWriter, etlch.Options{
		Addr: testAddr, Database: "openalex", User: "etl_writer", Password: etlPass,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer dataConn.Close()
	ckpt, err := pipeline.NewCheckpointStore(dataConn, "openalex")
	if err != nil {
		t.Fatal(err)
	}
	if err := ckpt.MarkDone(ctx, "works", "works-file"); err != nil {
		t.Fatal(err)
	}
	if err := ckpt.MarkDone(ctx, "topics", "topics-file"); err != nil {
		t.Fatal(err)
	}

	a := New(Config{Checkpoints: ckpt}, nil)
	relID := "release-with-old-topics-checkpoints"
	plan := &loadPlan{
		Release: &Release{ID: relID},
		Works:   []ingest.Entry{{URL: "works-file"}},
		Topics:  []ingest.Entry{{URL: "topics-file"}},
	}
	if err := a.verifyTopicsMarker(ctx, relID); !errors.Is(err, pipeline.ErrCorpusIncomplete) {
		t.Fatalf("missing marker error = %v, want corpus_incomplete", err)
	}

	files, skipped, err := a.corpusFiles(ctx, plan)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 1 || files[0].Entity != ingest.EntityTopics || skipped != 1 {
		t.Fatalf("files=%+v skipped=%d, want Topics replay and one skipped Works file", files, skipped)
	}

	if err := ckpt.MarkDone(ctx, ingest.TopicsMarkerEntity, relID); err != nil {
		t.Fatal(err)
	}
	files, skipped, err = a.corpusFiles(ctx, plan)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 0 || skipped != 2 {
		t.Fatalf("files=%+v skipped=%d, want nothing to read after the marker", files, skipped)
	}
	if err := a.verifyTopicsMarker(ctx, relID); err != nil {
		t.Fatalf("marker must be confirmed: %v", err)
	}
}

func fixtureWorkRows() []normalizer.ParquetWork {
	cs := &normalizer.ParquetPrimaryTopic{
		ID:    ptr("https://openalex.org/T10001"),
		Field: &normalizer.ParquetIDRef{ID: ptr("https://openalex.org/fields/17")},
	}
	return []normalizer.ParquetWork{{
		ID: ptr("https://openalex.org/W920001"), Type: ptr("article"),
		PublicationYear: ptr(int32(2024)), PublicationDate: ptr(int32(20000)),
		UpdatedDate: ptr(int64(time.Date(2026, 11, 7, 0, 0, 0, 0, time.UTC).UnixMicro())),
		IsRetracted: ptr(false), PrimaryTopic: cs,
		Topics: []normalizer.ParquetWorkTopic{{ID: ptr("https://openalex.org/T10001"), Score: ptr(float32(0.9))}},
	}}
}

func fixtureTopicRows() []normalizer.ParquetTopic {
	return []normalizer.ParquetTopic{{
		ID: ptr("https://openalex.org/T10001"), DisplayName: ptr("Machine Learning"),
		Subfield: &normalizer.ParquetNamedRef{ID: ptr("https://openalex.org/subfields/1702"), DisplayName: ptr("AI")},
		Field:    &normalizer.ParquetNamedRef{ID: ptr("https://openalex.org/fields/17"), DisplayName: ptr("CS")},
		Domain:   &normalizer.ParquetNamedRef{ID: ptr("https://openalex.org/domains/1"), DisplayName: ptr("Physical")},
	}}
}

type fixtureControl struct {
	mu           sync.Mutex
	manifestSeen int
	failAfter    int
	topicReads   int
}

func (c *fixtureControl) failManifest() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.manifestSeen++
	return c.failAfter > 0 && c.manifestSeen > c.failAfter
}

func (c *fixtureControl) setFailAfter(n int) {
	c.mu.Lock()
	c.failAfter = n
	c.manifestSeen = 0
	c.mu.Unlock()
}

func (c *fixtureControl) clearFault() {
	c.mu.Lock()
	c.failAfter = 0
	c.mu.Unlock()
}

func (c *fixtureControl) countTopicRead() {
	c.mu.Lock()
	c.topicReads++
	c.mu.Unlock()
}

func (c *fixtureControl) topicsRead() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.topicReads
}

func newControllableFixture(t *testing.T, worksRows []normalizer.ParquetWork,
	topicsRows []normalizer.ParquetTopic) (*s3.Client, *fixtureControl, func()) {
	t.Helper()
	worksKey := "data/parquet/works/updated_date=2026-11-07/part_0.parquet"
	topicsKey := "data/parquet/topics/part_0.parquet"
	worksParquet := parquetBytes(t, worksRows)
	topicsParquet := parquetBytes(t, topicsRows)
	objects := map[string][]byte{
		worksKey:  worksParquet,
		topicsKey: topicsParquet,
	}
	objects["data/parquet/works/manifest.json"] = manifestBytes(t, "works", map[string][]byte{worksKey: worksParquet})
	objects["data/parquet/topics/manifest.json"] = manifestBytes(t, "topics", map[string][]byte{topicsKey: topicsParquet})
	control := &fixtureControl{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/")
		if strings.HasSuffix(key, "/manifest.json") && control.failManifest() {
			http.Error(w, "manifest unavailable", http.StatusInternalServerError)
			return
		}
		data, ok := objects[key]
		if !ok {
			http.NotFound(w, r)
			return
		}
		if key == topicsKey {
			control.countTopicRead()
		}
		rangeHdr := r.Header.Get("Range")
		if rangeHdr == "" {
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			_, _ = w.Write(data)
			return
		}
		parts := strings.Split(strings.TrimPrefix(rangeHdr, "bytes="), "-")
		start, _ := strconv.ParseInt(parts[0], 10, 64)
		end, _ := strconv.ParseInt(parts[1], 10, 64)
		if start < 0 || end >= int64(len(data)) || end < start {
			http.Error(w, "bad range", http.StatusRequestedRangeNotSatisfiable)
			return
		}
		slice := data[start : end+1]
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
		w.Header().Set("Content-Length", strconv.Itoa(len(slice)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(slice)
	}))
	target, err := url.Parse(srv.URL)
	if err != nil {
		srv.Close()
		t.Fatal(err)
	}
	hc := &http.Client{Transport: rewriteTransport{target: target}}
	client, err := s3.NewAnonymousClient(context.Background(), s3.WithHTTPClient(hc))
	if err != nil {
		srv.Close()
		t.Fatal(err)
	}
	return client, control, srv.Close
}

func newTestApp(t *testing.T, ctx context.Context, client *s3.Client, testAddr, etlPass, pipePass string,
	wrap func(sink.BatchSink) sink.BatchSink) (*App, *pipeline.Store, ch.Conn) {
	t.Helper()
	admin, err := ch.Open(&ch.Options{Addr: []string{testAddr}, Auth: ch.Auth{Database: "openalex"}})
	if err != nil {
		t.Skipf("test ClickHouse is not available: %v", err)
	}
	t.Cleanup(func() { _ = admin.Close() })
	dataConn, err := etlch.Open(ctx, etlch.RoleETLWriter, etlch.Options{
		Addr: testAddr, Database: "openalex", User: "etl_writer", Password: etlPass,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dataConn.Close() })
	pipeDB, err := etlch.OpenSQL(etlch.RolePipelineWriter, etlch.Options{
		Addr: testAddr, Database: "openalex", User: "pipeline_writer", Password: pipePass,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pipeDB.Close() })
	slot, err := pipeline.NewSlot(pipeDB)
	if err != nil {
		t.Fatal(err)
	}
	store, err := pipeline.NewStore(slot, "openalex")
	if err != nil {
		t.Fatal(err)
	}
	ckpt, err := pipeline.NewCheckpointStore(dataConn, "openalex")
	if err != nil {
		t.Fatal(err)
	}
	snk, err := sink.NewClickHouseSink(dataConn, "openalex")
	if err != nil {
		t.Fatal(err)
	}
	var batchSink sink.BatchSink = snk
	if wrap != nil {
		batchSink = wrap(snk)
	}
	app := New(Config{
		S3: client, Sink: batchSink, Pipeline: store, Checkpoints: ckpt,
		CheckpointDir: t.TempDir(), TargetHost: "127.0.0.1", TargetPort: 9000,
	}, nil)
	return app, store, admin
}

type blockingSink struct {
	inner   sink.BatchSink
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (s *blockingSink) WriteWorksBatch(ctx context.Context, b *sink.WorksBatch) error {
	s.once.Do(func() { close(s.entered) })
	select {
	case <-s.release:
		return s.inner.WriteWorksBatch(ctx, b)
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *blockingSink) WriteTopicsBatch(ctx context.Context, b *sink.TopicsBatch) error {
	return s.inner.WriteTopicsBatch(ctx, b)
}

func (s *blockingSink) WriteInstitutionsBatch(ctx context.Context, b *sink.InstitutionsBatch) error {
	return s.inner.WriteInstitutionsBatch(ctx, b)
}

func (s *blockingSink) Close() error { return s.inner.Close() }

func TestIngestFailureBeforePublishResumesWithoutTopicsReread(t *testing.T) {
	testAddr := os.Getenv("CLICKHOUSE_TEST_ADDR")
	etlPass := os.Getenv("CLICKHOUSE_ETL_WRITER_PASSWORD")
	pipePass := os.Getenv("CLICKHOUSE_GO_WRITER_PASSWORD")
	if testAddr == "" || etlPass == "" || pipePass == "" {
		t.Skip("CLICKHOUSE_TEST_ADDR, CLICKHOUSE_ETL_WRITER_PASSWORD and CLICKHOUSE_GO_WRITER_PASSWORD are required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	client, control, cleanup := newControllableFixture(t, fixtureWorkRows(), fixtureTopicRows())
	defer cleanup()
	admin, err := ch.Open(&ch.Options{Addr: []string{testAddr}, Auth: ch.Auth{Database: "openalex"}})
	if err != nil {
		t.Skipf("test ClickHouse is not available: %v", err)
	}
	defer admin.Close()
	resetTestStand(ctx, t, admin)
	backend, store, _ := newTestApp(t, ctx, client, testAddr, etlPass, pipePass, nil)

	control.setFailAfter(2)
	manager := jobs.NewManager()
	job, err := manager.Start(ctx, jobs.KindIngest, func(ctx context.Context, j *jobs.Job) error {
		return backend.RunIngest(ctx, j, httpapi.IngestRequest{Source: "s3", ShardTotal: 1})
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-job.Done():
	case <-ctx.Done():
		t.Fatal("failed job did not finish")
	}
	if err := job.Err(); !errors.Is(err, s3.ErrManifestUnavailable) {
		t.Fatalf("job error = %v, want manifest_unavailable", err)
	}
	st, err := store.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if st.LoadState != pipeline.LoadLoading || st.Phase != pipeline.PhaseFull ||
		st.DataVersion != 0 || st.SnapshotDate != nil {
		t.Fatalf("state after pre-publish failure = %+v", st)
	}
	var markers uint64
	if err := admin.QueryRow(ctx,
		"SELECT count() FROM openalex.etl_checkpoints FINAL WHERE entity = 'topics_nonempty'").Scan(&markers); err != nil {
		t.Fatal(err)
	}
	if markers != 1 {
		t.Fatalf("topics marker after Topics ack and failure = %d, want 1", markers)
	}
	before := control.topicsRead()

	control.clearFault()
	job2, err := manager.Start(ctx, jobs.KindIngest, func(ctx context.Context, j *jobs.Job) error {
		return backend.RunIngest(ctx, j, httpapi.IngestRequest{Source: "s3", ShardTotal: 1})
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-job2.Done():
	case <-ctx.Done():
		t.Fatal("resumed job did not finish")
	}
	if err := job2.Err(); err != nil {
		t.Fatalf("resumed job: %v", err)
	}
	st, err = store.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if st.DataVersion != 1 || st.LoadState != pipeline.LoadIdle || st.Phase != pipeline.PhaseNone {
		t.Fatalf("state after resume = %+v, want published version 1", st)
	}
	if after := control.topicsRead(); after != before {
		t.Fatalf("Topics file was reread after the marker: before=%d after=%d", before, after)
	}
}

func TestStopBeforePublishLeavesLoadingState(t *testing.T) {
	testAddr := os.Getenv("CLICKHOUSE_TEST_ADDR")
	etlPass := os.Getenv("CLICKHOUSE_ETL_WRITER_PASSWORD")
	pipePass := os.Getenv("CLICKHOUSE_GO_WRITER_PASSWORD")
	if testAddr == "" || etlPass == "" || pipePass == "" {
		t.Skip("CLICKHOUSE_TEST_ADDR, CLICKHOUSE_ETL_WRITER_PASSWORD and CLICKHOUSE_GO_WRITER_PASSWORD are required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	client, cleanup := newFixtureClient(t, fixtureWorkRows(), fixtureTopicRows())
	defer cleanup()
	admin, err := ch.Open(&ch.Options{Addr: []string{testAddr}, Auth: ch.Auth{Database: "openalex"}})
	if err != nil {
		t.Skipf("test ClickHouse is not available: %v", err)
	}
	defer admin.Close()
	resetTestStand(ctx, t, admin)

	blocker := &blockingSink{entered: make(chan struct{}), release: make(chan struct{})}
	backend, store, _ := newTestApp(t, ctx, client, testAddr, etlPass, pipePass,
		func(inner sink.BatchSink) sink.BatchSink {
			blocker.inner = inner
			return blocker
		})
	manager := jobs.NewManager()
	job, err := manager.Start(ctx, jobs.KindIngest, func(ctx context.Context, j *jobs.Job) error {
		return backend.RunIngest(ctx, j, httpapi.IngestRequest{Source: "s3", ShardTotal: 1})
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-blocker.entered:
	case <-ctx.Done():
		t.Fatal("writer did not reach the INSERT")
	}
	if !manager.Stop(job.ID()) {
		t.Fatal("Stop must accept the running job")
	}
	close(blocker.release)
	select {
	case <-job.Done():
	case <-ctx.Done():
		t.Fatal("stopped job did not finish")
	}
	if job.State() != jobs.StateStopped {
		t.Fatalf("job state = %s, want stopped", job.State())
	}
	if err := job.Err(); err != nil {
		t.Fatalf("stopped job error = %v", err)
	}
	st, err := store.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if st.LoadState != pipeline.LoadLoading || st.Phase != pipeline.PhaseFull ||
		st.DataVersion != 0 || st.SnapshotDate != nil {
		t.Fatalf("state after Stop = %+v, must stay loading and unpublished", st)
	}
}
