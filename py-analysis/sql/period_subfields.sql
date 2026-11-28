SELECT p.year, p.quarter, 'subfield', t.subfield_id, sum(p.weight) AS subfield_weight,
       100.0 * subfield_weight / cs.weight
FROM cache_period AS p
INNER JOIN (SELECT topic_id, subfield_id FROM dim_topics FINAL) AS t ON p.category_id = t.topic_id
INNER JOIN cache_period AS cs ON p.year = cs.year AND p.quarter = cs.quarter
WHERE p.category_type = 'topic' AND cs.category_type = 'cs' AND cs.category_id = 0
GROUP BY p.year, p.quarter, t.subfield_id, cs.weight
