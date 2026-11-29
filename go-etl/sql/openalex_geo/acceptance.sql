SELECT
    toString(snapshot_date) AS snapshot_date,
    data_version,
    load_state,
    toString(load_phase) AS load_phase,
    state_revision
FROM openalex_geo.pipeline_state
WHERE id = 1
ORDER BY state_revision DESC
LIMIT 1;

SELECT count() AS total_works
FROM openalex_geo.works FINAL;

SELECT count() AS cs_works
FROM openalex_geo.works FINAL
WHERE primary_field_id = 17
  AND NOT is_retracted
  AND publication_year > 0
  AND (primary_topic_id > 0 OR arrayExists(id -> id > 0, topic_ids))
  AND type IN ('article', 'book-chapter', 'conference-paper', 'data-paper', 'software-paper', 'preprint');

SELECT count() AS cs_topics
FROM openalex_geo.dim_topics FINAL
WHERE topic_id > 0 AND intDiv(subfield_id, 100) = 17;

SELECT
    count() AS cs_works,
    countIf(geography_loaded) AS geography_processed,
    countIf(geography_loaded AND notEmpty(country_codes)) AS works_with_country,
    countIf(geography_loaded AND notEmpty(institution_ids)) AS works_with_institution,
    countIf(length(institution_ids) != length(institution_names)) AS mismatched_arrays
FROM openalex_geo.works FINAL
WHERE primary_field_id = 17
  AND NOT is_retracted
  AND publication_year > 0
  AND (primary_topic_id > 0 OR arrayExists(id -> id > 0, topic_ids))
  AND type IN ('article', 'book-chapter', 'conference-paper', 'data-paper', 'software-paper', 'preprint');

SELECT
    work_id,
    country_codes,
    institution_ids,
    institution_names,
    geography_loaded
FROM openalex_geo.works FINAL
WHERE notEmpty(country_codes) OR notEmpty(institution_ids)
LIMIT 5;
