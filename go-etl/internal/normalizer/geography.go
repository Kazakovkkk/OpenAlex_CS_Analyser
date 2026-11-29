package normalizer

import (
	"sort"
	"strings"
)

func normalizeGeography(w *ParquetWork) (bool, []string, []uint64, []string) {
	countries := make(map[string]struct{})
	names := make(map[uint64]string)
	if w != nil {
		for i := range w.Authorships {
			a := &w.Authorships[i]
			for _, raw := range a.Countries {
				if code := geographyCountry(raw); code != "" {
					countries[code] = struct{}{}
				}
			}
			for j := range a.Institutions {
				inst := &a.Institutions[j]
				if code := geographyCountry(derefString(inst.CountryCode)); code != "" {
					countries[code] = struct{}{}
				}
				id := ParseInstitutionID(derefString(inst.ID))
				if id == 0 {
					continue
				}
				name := strings.TrimSpace(derefString(inst.DisplayName))
				current, seen := names[id]
				if !seen {
					names[id] = name
					continue
				}
				if name != "" && (current == "" || name < current) {
					names[id] = name
				}
			}
		}
	}

	countryCodes := make([]string, 0, len(countries))
	for code := range countries {
		countryCodes = append(countryCodes, code)
	}
	sort.Strings(countryCodes)

	ids := make([]uint64, 0, len(names))
	for id := range names {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })

	institutionNames := make([]string, len(ids))
	for i, id := range ids {
		institutionNames[i] = names[id]
	}
	return true, countryCodes, ids, institutionNames
}

func geographyCountry(raw string) string {
	code := strings.ToUpper(strings.TrimSpace(raw))
	if len(code) != 2 || code[0] < 'A' || code[0] > 'Z' || code[1] < 'A' || code[1] > 'Z' {
		return ""
	}
	return code
}
