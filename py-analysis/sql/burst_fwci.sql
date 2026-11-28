SELECT kind, category_id, burst_id, fwci, sum(weight) AS known_weight
FROM burst_works
WHERE older AND has_fwci
GROUP BY kind, category_id, burst_id, fwci
ORDER BY kind, category_id, burst_id, fwci
