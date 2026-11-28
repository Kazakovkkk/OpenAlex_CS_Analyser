,
period_entries AS
(
    SELECT year,
        arrayJoin(if(quarter = 0, [toUInt8(0)], [toUInt8(0), quarter])) AS period_quarter,
        arrayJoin(arrayPushFront(topic_weights, (toUInt32(0), 1.0))) AS contribution
    FROM weighted_works
),
period_weights AS
(
    SELECT year, period_quarter, contribution.1 AS category, sum(contribution.2) AS weight
    FROM period_entries
    GROUP BY year, period_quarter, category
)
SELECT year, period_quarter, if(category = 0, 'cs', 'topic'), category, weight,
    if(category = 0, 0.0, 100.0 * weight / sumIf(weight, category = 0)
       OVER (PARTITION BY year, period_quarter))
FROM period_weights
