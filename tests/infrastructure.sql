-- Transactional migration smoke test: no fixtures remain in runtime tables.
BEGIN;
INSERT INTO sources(source_id, name, endpoint, index_pattern)
VALUES ('step0-test-source', 'Step 0 test', 'http://opensearch:9200', 'lg-ten-logs-v1');
INSERT INTO anomalies(anomaly_id, source_id, window_start, window_end, score, model_version, payload)
VALUES ('step0-test-anomaly', 'step0-test-source', now(), now(), 0.5, 'schema-test-only', '{}');
INSERT INTO investigations(investigation_id, anomaly_id, status)
VALUES ('step0-test-investigation', 'step0-test-anomaly', 'pending');
INSERT INTO agent_execution_events(execution_event_id, investigation_id, sequence, agent, status, occurred_at, summary)
VALUES ('step0-test-event', 'step0-test-investigation', 0, 'supervisor', 'started', now(), 'SQL constraint test only');
DO $$
BEGIN
    BEGIN
        INSERT INTO investigations(investigation_id, anomaly_id, status)
        VALUES ('step0-duplicate', 'step0-test-anomaly', 'pending');
        RAISE EXCEPTION 'Duplicate anomaly investigation was accepted';
    EXCEPTION WHEN unique_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO investigations(investigation_id, anomaly_id, status)
        VALUES ('step0-orphan', 'step0-nonexistent', 'pending');
        RAISE EXCEPTION 'Orphan investigation was accepted';
    EXCEPTION WHEN foreign_key_violation THEN NULL;
    END;
    BEGIN
        UPDATE anomalies SET score = 'NaN'::float8 WHERE anomaly_id = 'step0-test-anomaly';
        RAISE EXCEPTION 'Non-finite score was accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
END $$;
ROLLBACK;
