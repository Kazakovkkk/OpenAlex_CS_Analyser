, organization_works AS
(
    SELECT toUInt32(year) * 4 + period_quarter - 1 AS period,
           entry.1 AS topic_id, entry.2 * period_weight AS topic_weight, institution_ids
    FROM works_by_period
    ARRAY JOIN arrayFilter(entry -> entry.1 IN %(topic_ids)s, topic_weights) AS entry
    WHERE period_quarter > 0 AND period BETWEEN %(first)s AND %(last)s
      AND geography_loaded AND notEmpty(institution_ids)
),
organization_periods AS
(
    SELECT topic_id, arrayJoin(arrayFilter(bound -> period BETWEEN bound - 7 AND bound, %(cutoffs)s)) AS cutoff,
           period, topic_weight, institution_ids
    FROM organization_works
    WHERE (topic_id, cutoff) IN %(windows)s
),
organization_weights AS
(
    SELECT topic_id, cutoff, institution,
           sumIf(topic_weight / length(institution_ids), period <= cutoff - 4) AS prior_weight,
           sumIf(topic_weight / length(institution_ids), period > cutoff - 4) AS recent_weight
    FROM organization_periods
    ARRAY JOIN institution_ids AS institution
    GROUP BY topic_id, cutoff, institution
)
SELECT topic_id, cutoff, countIf(prior_weight >= %(min_weight)s), countIf(recent_weight >= %(min_weight)s),
       sum(prior_weight), sum(recent_weight)
FROM organization_weights
GROUP BY topic_id, cutoff
