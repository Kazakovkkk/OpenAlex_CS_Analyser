GRANT SELECT, TRUNCATE ON openalex.works TO pipeline_writer;
GRANT SELECT, TRUNCATE ON openalex.dim_topics TO pipeline_writer;
GRANT SELECT, INSERT ON openalex.pipeline_state TO pipeline_writer;
GRANT TRUNCATE ON openalex.etl_checkpoints TO pipeline_writer;
GRANT SELECT, INSERT, TRUNCATE ON openalex.cache_period TO pipeline_writer;
GRANT SELECT, INSERT, TRUNCATE ON openalex.cache_task3_series TO pipeline_writer;
GRANT SELECT, INSERT, TRUNCATE ON openalex.cache_task3_bursts TO pipeline_writer;
GRANT SELECT, INSERT, TRUNCATE ON openalex.cache_report_topics TO pipeline_writer;
GRANT SELECT, INSERT, TRUNCATE ON openalex.cache_geography TO pipeline_writer;

ALTER USER pipeline_writer
    IDENTIFIED WITH sha256_password BY 'dev-python-writer-password' GRANTS (
        SELECT ON openalex.works,
        SELECT ON openalex.dim_topics,
        SELECT, INSERT ON openalex.pipeline_state,
        SELECT, INSERT, TRUNCATE ON openalex.cache_period,
        SELECT, INSERT, TRUNCATE ON openalex.cache_task3_series,
        SELECT, INSERT, TRUNCATE ON openalex.cache_task3_bursts,
        SELECT, INSERT, TRUNCATE ON openalex.cache_report_topics,
        SELECT, INSERT, TRUNCATE ON openalex.cache_geography
    ),
    sha256_password BY 'dev-go-writer-password' GRANTS (
        SELECT, INSERT ON openalex.pipeline_state,
        TRUNCATE ON openalex.works,
        TRUNCATE ON openalex.dim_topics,
        TRUNCATE ON openalex.etl_checkpoints
    );

GRANT SELECT(work_id), INSERT, ALTER DELETE ON openalex.works TO etl_writer;
GRANT INSERT ON openalex.dim_topics TO etl_writer;
GRANT SELECT, INSERT ON openalex.etl_checkpoints TO etl_writer;

GRANT SELECT, INSERT, TRUNCATE ON openalex.works_loadtest TO etl_writer;
