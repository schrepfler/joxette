-- =============================================================================
-- jOOQ codegen schema
-- =============================================================================
-- Creates the config tables so that the jOOQ DDLDatabase can introspect them
-- and emit Java sources.
--
-- Uses standard SQL types (TIMESTAMP WITH TIME ZONE, BOOLEAN) for compatibility
-- with jOOQ's DDL interpreter.  The runtime schema in SchemaManager uses DuckDB
-- aliases (TIMESTAMPTZ) which are equivalent.
--
-- Tables covered:
--   - topic_configs
--   - entity_type_configs
--   - entity_source_mappings
--   - entity_source_matchers
--   - topic_message_type_matchers
--   - topic_indexed_fields
--   - metadata_index_stamps
--   - entity_erasures, entity_erasure_ledger_info, node_capabilities, entity_truncations, known_entities_rebuilds
--   - known_entities
--   - compaction_history
--   - retention_history
--   - snapshots
--   - transform_presets
--
-- Mirrors the production schema in SchemaManager.createConfigTables().
-- =============================================================================

CREATE SEQUENCE IF NOT EXISTS seq_entity_source_mappings START WITH 1;
CREATE SEQUENCE IF NOT EXISTS seq_entity_source_matchers START WITH 1;
CREATE SEQUENCE IF NOT EXISTS seq_compaction_history START WITH 1;
CREATE SEQUENCE IF NOT EXISTS seq_retention_history START WITH 1;

CREATE TABLE topic_configs (
    topic          VARCHAR PRIMARY KEY,
    mode           VARCHAR NOT NULL,
    paused         BOOLEAN NOT NULL DEFAULT false,
    start_from     VARCHAR NOT NULL DEFAULT 'latest',
    retention_days INTEGER,
    broker_id      VARCHAR,
    created_at     TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now(),
    updated_at     TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now()
);

CREATE TABLE entity_type_configs (
    entity_type    VARCHAR PRIMARY KEY,
    bucket_count   INTEGER NOT NULL DEFAULT 256,
    retention_days INTEGER,
    created_at     TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now()
);

CREATE TABLE entity_source_mappings (
    id          INTEGER PRIMARY KEY DEFAULT nextval('seq_entity_source_mappings'),
    entity_type VARCHAR NOT NULL,
    topic       VARCHAR NOT NULL,
    mode        VARCHAR NOT NULL DEFAULT 'entity_only',
    created_at  TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now(),
    UNIQUE (entity_type, topic)
);

-- Matchers of one (entity_type, topic) in evaluation order: `ordinal` is the dense 0-based
-- position (first id wins), `id` the stable API identity, `message_type` a label only.
CREATE TABLE entity_source_matchers (
    id            INTEGER PRIMARY KEY DEFAULT nextval('seq_entity_source_matchers'),
    entity_type   VARCHAR NOT NULL,
    topic         VARCHAR NOT NULL,
    ordinal       INTEGER NOT NULL,
    message_type  VARCHAR,
    id_source     VARCHAR NOT NULL,
    id_expression VARCHAR,
    created_at    TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now(),
    UNIQUE (entity_type, topic, ordinal)
);

-- Metadata index: indexed fields per topic and the stamp registry.
CREATE TABLE topic_indexed_fields (
    topic       VARCHAR NOT NULL,
    name        VARCHAR NOT NULL,
    ordinal     INTEGER NOT NULL,
    source      VARCHAR NOT NULL,
    expression  VARCHAR,
    type        VARCHAR NOT NULL,
    created_at  TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now(),
    updated_at  TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now(),
    PRIMARY KEY (topic, name),
    UNIQUE (topic, ordinal)
);

CREATE TABLE metadata_index_stamps (
    stamp         VARCHAR PRIMARY KEY,
    topic         VARCHAR NOT NULL,
    config        VARCHAR NOT NULL,
    first_used_at TIMESTAMP WITH TIME ZONE NOT NULL,
    written_from  TIMESTAMP WITH TIME ZONE
);

-- Known-entities registry: PRIMARY KEY enforces deduplication.
CREATE TABLE known_entities (
    entity_type VARCHAR NOT NULL,
    entity_id   VARCHAR NOT NULL,
    first_seen  TIMESTAMP WITH TIME ZONE NOT NULL,
    last_seen   TIMESTAMP WITH TIME ZONE NOT NULL,
    PRIMARY KEY (entity_type, entity_id)
);

CREATE TABLE compaction_history (
    id                           INTEGER PRIMARY KEY DEFAULT nextval('seq_compaction_history'),
    started_at                   TIMESTAMP WITH TIME ZONE NOT NULL,
    completed_at                 TIMESTAMP WITH TIME ZONE,
    status                       VARCHAR NOT NULL,
    triggered_by                 VARCHAR NOT NULL DEFAULT 'unknown',
    targets                      VARCHAR[],
    entity_buckets_compacted     INTEGER NOT NULL DEFAULT 0,
    general_partitions_compacted INTEGER NOT NULL DEFAULT 0,
    files_processed              BIGINT  NOT NULL DEFAULT 0,
    files_created                BIGINT  NOT NULL DEFAULT 0,
    error_message                VARCHAR
);

CREATE TABLE retention_history (
    id                     INTEGER PRIMARY KEY DEFAULT nextval('seq_retention_history'),
    started_at             TIMESTAMP WITH TIME ZONE NOT NULL,
    completed_at           TIMESTAMP WITH TIME ZONE,
    status                 VARCHAR NOT NULL,
    triggered_by           VARCHAR NOT NULL,
    entity_rows_deleted    BIGINT NOT NULL DEFAULT 0,
    general_rows_deleted   BIGINT NOT NULL DEFAULT 0,
    known_entities_deleted BIGINT NOT NULL DEFAULT 0,
    error_message          VARCHAR
);

CREATE TABLE snapshots (
    name        VARCHAR  NOT NULL PRIMARY KEY,
    created_at  TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now(),
    size_bytes  BIGINT
);

-- Ordered message tagging rules (spec 9.1): first rule (by ordinal) that extracts a
-- label wins; label_from = literal | value | firstKey.
CREATE TABLE topic_message_type_matchers (
    id            INTEGER PRIMARY KEY,
    topic         VARCHAR NOT NULL,
    ordinal       INTEGER NOT NULL,
    message_type  VARCHAR,
    label_from    VARCHAR NOT NULL,
    id_source     VARCHAR NOT NULL,
    id_expression VARCHAR,
    UNIQUE (topic, ordinal)
);

-- Named transform pipeline presets.
-- Steps are stored as a JSON array and deserialised via Jackson at read time.
CREATE TABLE transform_presets (
    name        VARCHAR                  NOT NULL PRIMARY KEY,
    description VARCHAR,
    steps       VARCHAR                  NOT NULL,
    created_at  TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now(),
    updated_at  TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now()
);

CREATE TABLE broker_configs (
    broker_id               VARCHAR PRIMARY KEY,
    bootstrap_servers       VARCHAR NOT NULL,
    security_protocol       VARCHAR NOT NULL DEFAULT 'PLAINTEXT',
    sasl_mechanism          VARCHAR,
    sasl_username           VARCHAR,
    sasl_password           VARCHAR,
    ssl_truststore_path     VARCHAR,
    ssl_truststore_password VARCHAR,
    ssl_keystore_path       VARCHAR,
    ssl_keystore_password   VARCHAR,
    created_at              TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now(),
    updated_at              TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now()
);

CREATE TABLE entity_erasures (
    entity_type  VARCHAR NOT NULL,
    key_id       VARCHAR NOT NULL,
    id_digest    VARBINARY NOT NULL,   -- BLOB at runtime; H2 (DDLDatabase) cannot index a BLOB
    erased_at    TIMESTAMP WITH TIME ZONE NOT NULL,
    PRIMARY KEY (entity_type, key_id, id_digest)
);

CREATE TABLE entity_erasure_ledger_info (
    installed_at  TIMESTAMP WITH TIME ZONE NOT NULL,
    complete_from TIMESTAMP WITH TIME ZONE
);

CREATE TABLE node_capabilities (
    node          VARCHAR PRIMARY KEY,
    capabilities  VARCHAR[] NOT NULL,
    updated_at    TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE TABLE entity_truncations (
    entity_type  VARCHAR NOT NULL,
    incarnation  TIMESTAMP WITH TIME ZONE NOT NULL,
    truncated_at TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE TABLE known_entities_rebuilds (
    started_at  TIMESTAMP WITH TIME ZONE NOT NULL,
    finished_at TIMESTAMP WITH TIME ZONE
);
