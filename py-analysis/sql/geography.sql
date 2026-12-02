, candidate_works AS
(
    SELECT toUInt32(year) * 4 + period_quarter - 1 AS period, entry.1 AS topic_id, entry.2 * period_weight AS topic_weight,
           geography_loaded, country_codes, institution_ids, institution_names
    FROM works_by_period
    ARRAY JOIN arrayFilter(entry -> entry.1 IN %(topic_ids)s, topic_weights) AS entry
    WHERE period_quarter > 0 AND period <= %(last_quarter)s
)
SELECT topic_id, period, part.1 AS kind, part.2 AS code, max(part.3) AS name, sum(part.4) AS weight
FROM candidate_works
ARRAY JOIN arrayConcat(
    [tuple('total', '', '', topic_weight)],
    if(geography_loaded, [tuple('loaded', '', '', topic_weight)], []),
    if(geography_loaded,
       arrayMap(code -> tuple('country', code, '', topic_weight / length(country_codes)), country_codes), []),
    if(geography_loaded,
       arrayMap((id, name) -> tuple('institution', toString(id), name, topic_weight / length(institution_ids)),
                institution_ids, institution_names), [])
) AS part
GROUP BY topic_id, period, kind, code
