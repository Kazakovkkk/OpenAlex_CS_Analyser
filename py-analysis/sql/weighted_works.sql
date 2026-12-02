WITH
cs_topics AS
(
    SELECT topic_id
    FROM dim_topics FINAL
    WHERE topic_id > 0 AND intDiv(subfield_id, 100) = 17
),
eligible_works AS
(
    SELECT
        publication_year AS year, publication_date AS full_date, primary_topic_id AS primary_topic,
        topic_ids AS ids, topic_scores AS scores, geography_loaded, country_codes, institution_ids, institution_names,
        primary_source_id AS source_id,
        primary_source_type AS source_type, fwci, has_fwci
    FROM works FINAL
    WHERE primary_field_id = 17 AND NOT is_retracted AND publication_year > 0
      AND (primary_topic_id > 0 OR arrayExists(id -> id > 0, topic_ids))
      AND type IN ('article', 'book-chapter', 'conference-paper', 'data-paper', 'software-paper', 'preprint')
),
dated_topics AS
(
    SELECT *,
        modulo(intDiv(full_date, 100), 100) AS month_number,
        modulo(full_date, 100) AS day_number,
        modulo(year, 4) = 0 AND (modulo(year, 100) != 0 OR modulo(year, 400) = 0) AS leap_year,
        multiIf(month_number = 2, 28 + leap_year,
                month_number IN (4, 6, 9, 11), 30, 31) AS days_in_month,
        if(intDiv(full_date, 10000) = year AND month_number BETWEEN 1 AND 12
           AND day_number BETWEEN 1 AND days_in_month, toUInt8(intDiv(month_number + 2, 3)),
           toUInt8(0)) AS quarter,
        arrayFilter((entry, occurrence) -> entry.1 > 0 AND occurrence = 1,
            arrayMap((id, score) -> (id, if(isFinite(score) AND score > 0, toFloat64(score), 0.0)),
                     ids, scores),
            arrayEnumerateUniq(ids)) AS valid_topics,
        arraySum(entry -> entry.2, valid_topics) AS score_sum
    FROM eligible_works
),
weighted_works AS
(
    SELECT year, quarter, month_number = 1 AND day_number = 1 AS january_first,
        source_id, source_type, fwci, has_fwci,
        geography_loaded, country_codes, institution_ids, institution_names,
        arrayFilter(entry -> entry.1 IN (SELECT topic_id FROM cs_topics),
            multiIf(score_sum > 0,
                    arrayMap(entry -> (entry.1, entry.2 / score_sum),
                             arrayFilter(entry -> entry.2 > 0, valid_topics)),
                    notEmpty(valid_topics), [(valid_topics[1].1, 1.0)],
                    primary_topic > 0, [(primary_topic, 1.0)],
                    [])) AS topic_weights
    FROM dated_topics
),
works_by_period AS
(
    SELECT *, period.1 AS period_quarter, period.2 AS period_weight
    FROM weighted_works
    ARRAY JOIN arrayConcat(
        [(toUInt8(0), 1.0)],
        multiIf(quarter = 0, [],
                january_first, arrayMap(q -> (toUInt8(q), 0.25), range(1, 5)),
                [(quarter, 1.0)])) AS period
)
