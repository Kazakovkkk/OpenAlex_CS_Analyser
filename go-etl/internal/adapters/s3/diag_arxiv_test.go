//go:build inspect

package s3

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"

	"go-etl/internal/normalizer"
	"go-etl/internal/sink"
)

type arxivProbeLocation struct {
	DOI            *string `parquet:"doi,optional"`
	LandingPageURL *string `parquet:"landing_page_url,optional"`
	PDFURL         *string `parquet:"pdf_url,optional"`
}

type arxivProbeDOIWork struct {
	normalizer.ParquetWork
	DOI *string `parquet:"doi,optional"`
}

type arxivProbeWork struct {
	arxivProbeDOIWork
	Locations []arxivProbeLocation `parquet:"locations,list,optional" parquet-element:",optional"`
}

var (
	arxivModernID = regexp.MustCompile(`^(([0-9]{2})([0-9]{2})\.([0-9]{4,5}))(?:v[1-9][0-9]*)?$`)
	arxivLegacyID = regexp.MustCompile(`^([a-z][a-z0-9-]*(?:\.[a-z][a-z0-9-]*)?/([0-9]{2})([0-9]{2})([0-9]{3}))(?:v[1-9][0-9]*)?$`)
)

type arxivID struct {
	id    string
	month int // YYYYMM
}

func arxivIDFrom(raw *string) arxivID {
	if raw == nil {
		return arxivID{}
	}
	value := strings.ToLower(strings.TrimSpace(*raw))
	if uri, err := url.Parse(value); err == nil && (uri.Scheme == "http" || uri.Scheme == "https") {
		switch uri.Hostname() {
		case "doi.org", "dx.doi.org":
			value = strings.TrimPrefix(uri.Path, "/")
		case "arxiv.org", "www.arxiv.org", "export.arxiv.org":
			if path, ok := strings.CutPrefix(uri.Path, "/abs/"); ok {
				return parseArxivID(path)
			}
			if path, ok := strings.CutPrefix(uri.Path, "/pdf/"); ok {
				return parseArxivID(strings.TrimSuffix(path, ".pdf"))
			}
			return arxivID{}
		default:
			return arxivID{}
		}
	}
	if id, ok := strings.CutPrefix(value, "10.48550/arxiv."); ok {
		return parseArxivID(id)
	}
	return arxivID{}
}

func parseArxivID(value string) arxivID {
	matches := arxivModernID.FindStringSubmatch(value)
	legacy := matches == nil
	if legacy {
		matches = arxivLegacyID.FindStringSubmatch(value)
		if matches == nil {
			return arxivID{}
		}
	}
	year, _ := strconv.Atoi(matches[2])
	month, _ := strconv.Atoi(matches[3])
	sequence, _ := strconv.Atoi(matches[4])
	if month < 1 || month > 12 || sequence == 0 {
		return arxivID{}
	}
	year += 2000
	if legacy && year >= 2091 {
		year -= 100
	}
	yyyymm := year*100 + month
	if legacy && (yyyymm < 199107 || yyyymm > 200703) ||
		!legacy && (yyyymm < 200704 || (yyyymm < 201501) != (len(matches[4]) == 4)) {
		return arxivID{}
	}
	return arxivID{matches[1], yyyymm}
}

func plausibleArxivMonth(month, year int) bool {
	return month != 0 && month/100 <= year && month/100 >= year-5
}

func TestArxivProbeID(t *testing.T) {
	for _, tc := range []struct {
		input string
		want  arxivID
	}{
		{"https://doi.org/10.48550/arXiv.2311.12345", arxivID{"2311.12345", 202311}},
		{"https://arxiv.org/pdf/2311.12345v3.pdf?download=1", arxivID{"2311.12345", 202311}},
		{"https://export.arxiv.org/abs/cs.LG/0608012v2", arxivID{"cs.lg/0608012", 200608}},
		{"10.48550/ARXIV.0704.0001", arxivID{"0704.0001", 200704}},
		{"https://arxiv.org/abs/hep-th/9911001", arxivID{"hep-th/9911001", 199911}},
		{"https://arxiv.org.example/abs/2311.12345", arxivID{}},
		{"https://arxiv.org/abs/2313.12345", arxivID{}},
		{"https://arxiv.org/abs/2311.1234", arxivID{}},
		{"https://arxiv.org/abs/hep-th/0704001", arxivID{}},
	} {
		if got := arxivIDFrom(&tc.input); got != tc.want {
			t.Errorf("arxivIDFrom(%q) = %+v, want %+v", tc.input, got, tc.want)
		}
	}
}

type arxivProbeCounts struct {
	rows, cs, doi, locations, conflicts, yearRejected uint64
	yearOnly, resolvedYearOnly, jan1, resolvedJan1    uint64
	sameMonth, keptOpenAlex                           uint64
	movedEarlierMonth, movedQuarter, movedYear        uint64
}

func (s *arxivProbeCounts) addWork(norm *normalizer.Normalizer, row *arxivProbeDOIWork, locations []arxivProbeLocation) {
	if !norm.WantsParquet(&row.ParquetWork) || norm.PrepareParquet(&row.ParquetWork) != "" {
		return
	}
	s.cs++
	year := int(*row.PublicationYear)
	pubMonth := 0
	januaryFirst := false
	if row.PublicationDate != nil {
		if day, ok := normalizer.ParseDateDays(*row.PublicationDate); ok {
			januaryFirst = day.Month() == time.January && day.Day() == 1
			if !januaryFirst {
				pubMonth = day.Year()*100 + int(day.Month())
			}
		}
	}
	if januaryFirst {
		s.jan1++
	}
	if pubMonth == 0 {
		s.yearOnly++
	}

	choice := arxivIDFrom(row.DOI)
	if plausibleArxivMonth(choice.month, year) {
		s.doi++
	} else {
		outsideYear := choice.month != 0
		choice = arxivID{}
		for _, location := range locations {
			for _, raw := range []*string{location.DOI, location.LandingPageURL, location.PDFURL} {
				candidate := arxivIDFrom(raw)
				if candidate.month == 0 {
					continue
				}
				if choice.id != "" && choice.id != candidate.id {
					s.conflicts++
					return
				}
				choice = candidate
			}
		}
		if !plausibleArxivMonth(choice.month, year) {
			if outsideYear || choice.month != 0 {
				s.yearRejected++
			}
			return
		}
		s.locations++
	}

	switch {
	case pubMonth == 0:
		s.resolvedYearOnly++
		if januaryFirst {
			s.resolvedJan1++
		}
	case choice.month == pubMonth:
		s.sameMonth++
	case choice.month > pubMonth:
		s.keptOpenAlex++
		return
	default:
		s.movedEarlierMonth++
		if choice.month/100*4+(choice.month%100-1)/3 != pubMonth/100*4+(pubMonth%100-1)/3 {
			s.movedQuarter++
		}
	}
	if choice.month/100 != year {
		s.movedYear++
	}
}

// Select one file per update date, interleaving four chronological groups.
func arxivProbeSample(manifest *Manifest) []ManifestEntry {
	byDate := benchGroupByPartition(manifest)
	dates := make([]string, 0, len(byDate))
	for date := range byDate {
		dates = append(dates, date)
	}
	slices.Sort(dates)
	random := rand.New(rand.NewPCG(42, 1))
	var groups [4][]string
	for i := range groups {
		group := dates[i*len(dates)/len(groups) : (i+1)*len(dates)/len(groups)]
		random.Shuffle(len(group), func(a, b int) { group[a], group[b] = group[b], group[a] })
		groups[i] = group
	}
	entries := make([]ManifestEntry, 0, len(dates))
	for i := range len(groups[len(groups)-1]) {
		for _, group := range groups {
			if i < len(group) {
				files := byDate[group[i]]
				entries = append(entries, files[random.IntN(len(files))])
			}
		}
	}
	return entries
}

func TestInspectArxivDateCoverage(t *testing.T) {
	var targetCS uint64
	if raw := os.Getenv("DIAG_ARXIV_TARGET_CS"); raw != "" {
		var err error
		targetCS, err = strconv.ParseUint(raw, 10, 64)
		if err != nil || targetCS == 0 {
			t.Fatalf("DIAG_ARXIV_TARGET_CS must be a positive integer, got %q", raw)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Minute)
	defer cancel()
	client, err := NewAnonymousClient(ctx)
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := client.FetchManifest(ctx, ParquetManifestKey("works"))
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := time.Parse("2006-01-02", manifest.Date)
	if err != nil {
		t.Fatalf("manifest date %q: %v", manifest.Date, err)
	}
	var entries []ManifestEntry
	if targetCS > 0 {
		entries = arxivProbeSample(manifest)
	} else {
		targets := diagParseIntList(os.Getenv("DIAG_ARXIV_SIZES_MB"), []int64{15, 50, 150})
		for i := range targets {
			targets[i] *= diagMiB
		}
		entries = PickClosestBySize(manifest.Files, targets)
	}
	if len(entries) == 0 {
		t.Fatal("works manifest contains no Parquet files")
	}

	norm := normalizer.NewNormalizer(nil, normalizer.WithSnapshotYear(snapshot.Year()))
	pool := sink.NewWorksBatchPool(sink.DefaultBatchCap, sink.DefaultMaxPooledCap)
	opts := DefaultParquetReadOptions()
	opts.Mode = ReadModeRange
	var counts, doiCounts arxivProbeCounts
	var standardBytes, doiBytes, extendedBytes uint64
	var completed int
	t.Logf("Snapshot %s. All projections use Range on the same files. Target CS: %d (0 = fixed file list).", manifest.Date, targetCS)
	for _, entry := range entries {
		standard, err := ProcessWorksFile(ctx, client, entry, norm, pool, sink.NewNoopSink(), opts)
		if err != nil {
			t.Fatalf("standard projection %s: %v", entry.URL, err)
		}
		before := counts
		extended, err := scanArxivProbe(ctx, client, entry, opts, true, &counts, func(row *arxivProbeWork) {
			counts.addWork(norm, &row.arxivProbeDOIWork, row.Locations)
		})
		if err != nil {
			t.Fatalf("arXiv projection %s: %v", entry.URL, err)
		}
		if counts.rows-before.rows != standard.ScannedRows || counts.cs-before.cs != standard.WrittenRows {
			t.Fatalf("different corpus on %s: standard scanned/written=%d/%d, arXiv=%d/%d", entry.URL,
				standard.ScannedRows, standard.WrittenRows, counts.rows-before.rows, counts.cs-before.cs)
		}
		standardBytes += standard.BytesRead
		extendedBytes += extended.BytesRead
		var doiStats RangeStats
		if targetCS > 0 {
			beforeDOI := doiCounts
			doiStats, err = scanArxivProbe(ctx, client, entry, opts, false, &doiCounts, func(row *arxivProbeDOIWork) {
				doiCounts.addWork(norm, row, nil)
			})
			if err != nil {
				t.Fatalf("DOI-only projection %s: %v", entry.URL, err)
			}
			if doiCounts.rows-beforeDOI.rows != standard.ScannedRows || doiCounts.cs-beforeDOI.cs != standard.WrittenRows {
				t.Fatalf("different DOI-only corpus on %s", entry.URL)
			}
			doiBytes += doiStats.BytesRead
		}
		completed++
		t.Logf("%s: file_bytes=%d standard_bytes=%d arxiv_bytes=%d cs=%d doi=%d locations=%d conflicts=%d effective_quarters=%d doi_only_bytes=%d cumulative_cs=%d",
			entry.URL, entry.Meta.ContentLength, standard.BytesRead, extended.BytesRead, counts.cs-before.cs,
			counts.doi-before.doi, counts.locations-before.locations, counts.conflicts-before.conflicts,
			counts.movedQuarter-before.movedQuarter+counts.resolvedYearOnly-before.resolvedYearOnly, doiStats.BytesRead, counts.cs)
		if targetCS > 0 && counts.cs >= targetCS {
			break
		}
	}
	matched := counts.doi + counts.locations
	t.Logf("TOTAL scanned=%d cs=%d arxiv=%d (%.2f%% of CS) doi=%d locations=%d conflicts=%d rejected_year=%d",
		counts.rows, counts.cs, matched, 100*float64(matched)/float64(max(1, counts.cs)),
		counts.doi, counts.locations, counts.conflicts, counts.yearRejected)
	t.Logf("DATES year_only=%d resolved_year_only=%d jan1=%d resolved_jan1=%d same_month=%d kept_earlier_openalex=%d earlier_month=%d moved_quarter_known_month=%d moved_year=%d",
		counts.yearOnly, counts.resolvedYearOnly, counts.jan1, counts.resolvedJan1, counts.sameMonth, counts.keptOpenAlex,
		counts.movedEarlierMonth, counts.movedQuarter, counts.movedYear)
	extraBytes := int64(extendedBytes) - int64(standardBytes)
	t.Logf("TRAFFIC standard_bytes=%d arxiv_bytes=%d extra_bytes=%d (%.2f%% of standard)",
		standardBytes, extendedBytes, extraBytes, 100*float64(extraBytes)/float64(max(1, standardBytes)))
	if targetCS > 0 {
		t.Logf("DOI_ONLY arxiv=%d earlier_month=%d moved_quarter_known_month=%d resolved_year_only=%d resolved_jan1=%d moved_year=%d bytes=%d",
			doiCounts.doi, doiCounts.movedEarlierMonth, doiCounts.movedQuarter, doiCounts.resolvedYearOnly, doiCounts.resolvedJan1, doiCounts.movedYear, doiBytes)
		t.Logf("SAMPLE files=%d target_cs=%d", completed, targetCS)
		if counts.cs < targetCS {
			t.Fatalf("sample has %d eligible works, target is %d", counts.cs, targetCS)
		}
	}
}

func scanArxivProbe[T any](ctx context.Context, client *Client, entry ManifestEntry, opts ParquetReadOptions,
	requireLocations bool, counts *arxivProbeCounts, visit func(*T)) (RangeStats, error) {
	file, _, stats, err := openParquetEntry(ctx, client, entry, opts, new(T))
	if err != nil {
		return RangeStats{}, err
	}
	var hasDOI, hasLocationLinks bool
	for _, column := range file.Schema().Columns() {
		hasDOI = hasDOI || len(column) == 1 && column[0] == "doi"
		if len(column) > 1 && column[0] == "locations" {
			name := column[len(column)-1]
			hasLocationLinks = hasLocationLinks || name == "doi" || name == "landing_page_url" || name == "pdf_url"
		}
	}
	if !hasDOI || requireLocations && !hasLocationLinks {
		return stats(), fmt.Errorf("missing expected columns: root doi=%t, locations links=%t", hasDOI, hasLocationLinks)
	}
	reader := parquet.NewGenericReader[T](file)
	defer reader.Close()
	rows := make([]T, parquetRowReadBatch)
	for {
		clear(rows)
		n, readErr := reader.Read(rows)
		counts.rows += uint64(n)
		for i := range n {
			visit(&rows[i])
		}
		if errors.Is(readErr, io.EOF) {
			return stats(), nil
		}
		if readErr != nil {
			return stats(), readErr
		}
	}
}
