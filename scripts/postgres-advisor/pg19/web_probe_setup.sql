CREATE TABLE probe_event (batch int NOT NULL, lookup_id int, payload text)
    WITH (autovacuum_enabled = false);
CREATE TABLE probe_lookup (id int PRIMARY KEY, payload text NOT NULL)
    WITH (autovacuum_enabled = false);

INSERT INTO probe_lookup
SELECT id, repeat(md5(id::text), 4) FROM generate_series(1, 200000) AS id;
INSERT INTO probe_event
SELECT 0, id, 'other batch' FROM generate_series(1, 5000) AS id;
INSERT INTO probe_event VALUES
    (7, 10, NULL), (7, 10, NULL), (7, 10, ''),
    (7, 20, 'twice'), (7, 20, 'twice'), (7, 30, 'once'),
    (7, NULL, 'null key'), (7, 900000, 'missing key');
ANALYZE probe_event, probe_lookup;
