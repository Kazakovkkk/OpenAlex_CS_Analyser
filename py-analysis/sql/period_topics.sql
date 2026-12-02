,
period_entries AS
(
    SELECT year, period_quarter, period_weight,
        arrayJoin(arrayPushFront(topic_weights, (toUInt32(0), arraySum(entry -> entry.2, topic_weights)))) AS contribution
    FROM works_by_period
),
period_weights AS
(
    SELECT year, period_quarter, contribution.1 AS category, sum(contribution.2 * period_weight) AS weight
    FROM period_entries
    GROUP BY year, period_quarter, category
)
SELECT year, period_quarter, if(category = 0, 'cs', 'topic'), category, weight,
    if(category = 0, 0.0, 100.0 * weight / sumIf(weight, category = 0)
       OVER (PARTITION BY year, period_quarter))
FROM period_weights
