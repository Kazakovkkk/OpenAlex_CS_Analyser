,
topic_works AS
(
    SELECT toUInt32(year) * 4 + period_quarter - 1 AS period_number,
        source_id, source_type, fwci, has_fwci, topic.1 AS topic_id, topic.2 * period_weight AS weight
    FROM works_by_period
    ARRAY JOIN topic_weights AS topic
    WHERE period_quarter > 0
),
category_works AS
(
    SELECT w.period_number, w.source_id, w.source_type, w.fwci, w.has_fwci, w.weight,
        arrayJoin(if(t.topic_id = 0, [('topic', w.topic_id)],
                    [('topic', w.topic_id), ('subfield', toUInt32(t.subfield_id))])) AS category
    FROM topic_works AS w
    LEFT ANY JOIN (SELECT topic_id, subfield_id FROM dim_topics FINAL) AS t ON w.topic_id = t.topic_id
),
burst_works AS
(
    SELECT b.category_type AS kind, b.category_id AS category_id, b.burst_id AS burst_id,
        w.source_id AS source_id, w.source_type AS source_type, w.fwci AS fwci,
        w.has_fwci AS has_fwci, w.weight AS weight, w.period_number < %(fresh_from)s AS older
    FROM category_works AS w
    INNER JOIN burst_bounds AS b
        ON tupleElement(w.category, 1) = b.category_type AND tupleElement(w.category, 2) = b.category_id
    WHERE w.period_number BETWEEN toUInt32(b.start_year) * 4 + b.start_quarter - 1
                              AND toUInt32(b.end_year) * 4 + b.end_quarter - 1
)
