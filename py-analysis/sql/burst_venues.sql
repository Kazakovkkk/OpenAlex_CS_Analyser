,
venue_weights AS
(
    SELECT kind, category_id, burst_id, source_id,
        sumIf(weight, source_id != 0 AND source_type NOT IN ('', 'unknown', 'repository')) AS source_total,
        sumIf(weight, older AND source_id != 0 AND source_type NOT IN ('', 'unknown', 'repository'))
            AS source_older_venue_weight,
        sumIf(weight, older) AS source_older_weight
    FROM burst_works
    GROUP BY kind, category_id, burst_id, source_id
)
SELECT kind, category_id, burst_id,
    ifNull(sum(source_total * source_total) / nullIf(venue_weight * venue_weight, 0), 0.0) AS venue_hhi,
    sum(source_total) AS venue_weight,
    ifNull(sum(source_older_venue_weight) / nullIf(fwci_total_weight, 0), 0.0) AS venue_coverage,
    sum(source_older_weight) AS fwci_total_weight
FROM venue_weights
GROUP BY kind, category_id, burst_id
