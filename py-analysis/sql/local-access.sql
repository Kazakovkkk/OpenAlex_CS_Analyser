CREATE USER IF NOT EXISTS report_reader
    IDENTIFIED WITH sha256_password BY 'openalex-local-reader';
GRANT SELECT ON openalex.pipeline_state TO report_reader;
GRANT SELECT ON openalex.cache_period TO report_reader;
GRANT SELECT ON openalex.cache_task3_series TO report_reader;
GRANT SELECT ON openalex.cache_task3_bursts TO report_reader;
GRANT SELECT ON openalex.cache_report_topics TO report_reader;
GRANT SELECT ON openalex.cache_geography TO report_reader;
GRANT SELECT ON openalex.cache_emergence_organizations TO report_reader;

CREATE USER IF NOT EXISTS pipeline_writer
    IDENTIFIED WITH sha256_password BY 'openalex-local-python';
ALTER USER pipeline_writer
    IDENTIFIED WITH sha256_password BY 'openalex-local-python' GRANTS (
        SELECT ON openalex.works,
        SELECT ON openalex.dim_topics,
        SELECT, INSERT ON openalex.pipeline_state,
        SELECT, INSERT, TRUNCATE ON openalex.cache_period,
        SELECT, INSERT, TRUNCATE ON openalex.cache_task3_series,
        SELECT, INSERT, TRUNCATE ON openalex.cache_task3_bursts,
        SELECT, INSERT, TRUNCATE ON openalex.cache_report_topics,
        SELECT, INSERT, TRUNCATE ON openalex.cache_geography,
        SELECT, INSERT, TRUNCATE ON openalex.cache_emergence_organizations
    ), sha256_password BY 'openalex-local-go' GRANTS (
        SELECT, INSERT ON openalex.pipeline_state,
        TRUNCATE ON openalex.works,
        TRUNCATE ON openalex.dim_topics,
        TRUNCATE ON openalex.etl_checkpoints
    );
CREATE SETTINGS PROFILE IF NOT EXISTS pipeline_single_session
    SETTINGS max_sessions_for_user = 1 TO pipeline_writer;
GRANT SELECT, TRUNCATE ON openalex.works TO pipeline_writer;
GRANT SELECT, TRUNCATE ON openalex.dim_topics TO pipeline_writer;
GRANT SELECT, INSERT ON openalex.pipeline_state TO pipeline_writer;
GRANT SELECT, INSERT, TRUNCATE ON openalex.cache_period TO pipeline_writer;
GRANT SELECT, INSERT, TRUNCATE ON openalex.cache_task3_series TO pipeline_writer;
GRANT SELECT, INSERT, TRUNCATE ON openalex.cache_task3_bursts TO pipeline_writer;
GRANT SELECT, INSERT, TRUNCATE ON openalex.cache_report_topics TO pipeline_writer;
GRANT SELECT, INSERT, TRUNCATE ON openalex.cache_geography TO pipeline_writer;
GRANT SELECT, INSERT, TRUNCATE ON openalex.cache_emergence_organizations TO pipeline_writer;
GRANT TRUNCATE ON openalex.etl_checkpoints TO pipeline_writer;

CREATE USER IF NOT EXISTS etl_writer
    IDENTIFIED WITH sha256_password BY 'openalex-local-etl';
GRANT SELECT(work_id), INSERT, ALTER DELETE ON openalex.works TO etl_writer;
GRANT INSERT ON openalex.dim_topics TO etl_writer;
GRANT SELECT, INSERT ON openalex.etl_checkpoints TO etl_writer;
