package normalizer

import (
	"slices"
	"testing"
	"time"

	"go-etl/internal/sink"
)

func TestNormalizeGeography(t *testing.T) {
	t.Parallel()

	w := &ParquetWork{Authorships: []ParquetAuthorship{
		{
			Countries: []string{" us ", "ca", "USA", ""},
			Institutions: []ParquetAffiliation{
				{ID: ptr("https://openalex.org/I42"), CountryCode: ptr("us"), DisplayName: ptr(" Zeta ")},
				{ID: ptr("https://openalex.org/I42"), DisplayName: ptr("Alpha")},
				{ID: ptr("bad"), CountryCode: ptr("gb"), DisplayName: ptr("Ignored")},
				{ID: ptr("https://openalex.org/I7"), CountryCode: ptr("de")},
			},
		},
		{
			Countries: []string{"DE"},
			Institutions: []ParquetAffiliation{
				{ID: ptr("https://openalex.org/I42"), CountryCode: ptr("ca"), DisplayName: ptr("Alpha")},
				{ID: ptr("https://openalex.org/I7"), DisplayName: ptr("")},
			},
		},
	}}

	loaded, countries, ids, names := normalizeGeography(w)
	if !loaded {
		t.Fatal("loaded = false, want true")
	}
	if !slices.Equal(countries, []string{"CA", "DE", "GB", "US"}) {
		t.Fatalf("countries = %v", countries)
	}
	if !slices.Equal(ids, []uint64{7, 42}) {
		t.Fatalf("ids = %v", ids)
	}
	if !slices.Equal(names, []string{"", "Alpha"}) {
		t.Fatalf("names = %v", names)
	}
}

func TestNormalizeGeographyEmpty(t *testing.T) {
	t.Parallel()

	for _, w := range []*ParquetWork{nil, {}} {
		loaded, countries, ids, names := normalizeGeography(w)
		if !loaded || len(countries) != 0 || len(ids) != 0 || len(names) != 0 {
			t.Fatalf("normalizeGeography(%v) = %v %v %v %v", w, loaded, countries, ids, names)
		}
	}
}

func TestAppendParquetWorkFillsGeography(t *testing.T) {
	t.Parallel()

	w := &ParquetWork{
		ID:              ptr("https://openalex.org/W123"),
		Type:            ptr("article"),
		PublicationYear: ptr(int32(2024)),
		UpdatedDate:     ptr(int64(time.Date(2026, 11, 7, 0, 0, 0, 0, time.UTC).UnixMicro())),
		IsRetracted:     ptr(false),
		PrimaryTopic: &ParquetPrimaryTopic{
			ID:    ptr("https://openalex.org/T1"),
			Field: &ParquetIDRef{ID: ptr("https://openalex.org/fields/17")},
		},
		Topics: []ParquetWorkTopic{{ID: ptr("https://openalex.org/T1"), Score: ptr(float32(0.5))}},
		Authorships: []ParquetAuthorship{{
			Countries: []string{"US"},
			Institutions: []ParquetAffiliation{{
				ID: ptr("https://openalex.org/I42"), CountryCode: ptr("US"), DisplayName: ptr("MIT"),
			}},
		}},
	}
	b := sink.NewWorksBatch(1)
	if got := NewNormalizer(nil).AppendParquetWork(w, b); got != OutcomeAdded {
		t.Fatalf("outcome = %v", got)
	}
	if b.GeographyLoaded[0] != 1 || !slices.Equal(b.CountryCodes[0], []string{"US"}) ||
		!slices.Equal(b.InstitutionIDs[0], []uint64{42}) ||
		!slices.Equal(b.InstitutionNames[0], []string{"MIT"}) {
		t.Fatalf("geography row = %v %v %v %v",
			b.GeographyLoaded[0], b.CountryCodes[0], b.InstitutionIDs[0], b.InstitutionNames[0])
	}
}

func TestParquetGeographyRoundTrip(t *testing.T) {
	t.Parallel()

	in := []ParquetWork{{
		ID: ptr("https://openalex.org/W123"),
		Authorships: []ParquetAuthorship{{
			Countries: []string{"US", "CA"},
			Institutions: []ParquetAffiliation{{
				ID: ptr("https://openalex.org/I42"), CountryCode: ptr("US"), DisplayName: ptr("MIT"),
			}},
		}},
	}}
	out := roundTripParquet(t, in)
	loaded, countries, ids, names := normalizeGeography(&out[0])
	if !loaded || !slices.Equal(countries, []string{"CA", "US"}) ||
		!slices.Equal(ids, []uint64{42}) || !slices.Equal(names, []string{"MIT"}) {
		t.Fatalf("round-trip geography = %v %v %v %v", loaded, countries, ids, names)
	}
}

func TestAppendJSONWorkHasNoGeography(t *testing.T) {
	t.Parallel()

	w := &JSONWork{
		ID:              "https://openalex.org/W123",
		Type:            "article",
		PublicationYear: ptr(int32(2024)),
		UpdatedDate:     ptr("2026-11-07T00:00:00.000000"),
		IsRetracted:     ptr(false),
		PrimaryTopic:    &JSONPrimaryTopic{ID: "https://openalex.org/T1", Field: &JSONIDRef{ID: "https://openalex.org/fields/17"}},
		Topics:          []JSONWorkTopic{{ID: "https://openalex.org/T1", Score: 0.5}},
	}
	b := sink.NewWorksBatch(1)
	if got := NewNormalizer(nil).AppendJSONWork(w, b); got != OutcomeAdded {
		t.Fatalf("outcome = %v", got)
	}
	if b.GeographyLoaded[0] != 0 || b.CountryCodes[0] != nil ||
		b.InstitutionIDs[0] != nil || b.InstitutionNames[0] != nil {
		t.Fatalf("JSON geography must stay empty")
	}
}
