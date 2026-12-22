-- PostgreSQL 17 (format 1) or 19 (format 2). No ANALYZE or source-data scans.
-- WARNING: MCV/histogram values can contain sensitive source data. Keep output private.
-- psql -X -q -A -t -v ON_ERROR_STOP=1 -v export_schema=public -f scripts/postgres-advisor/export.sql > private-catalog.json
-- Connection/authentication stay in the user's psql environment, never the advisor.
BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL search_path = pg_catalog;
SET LOCAL statement_timeout = '30s';
SELECT jsonb_build_object(
  'format_version', CASE WHEN pg19 THEN 2 ELSE 1 END,
  'source', jsonb_build_object('postgres_version', current_setting('server_version_num')::int,
    'database', current_database(), 'schema', :'export_schema', 'collected_at', transaction_timestamp(),
    'encoding', current_setting('server_encoding'),
    'collate', (SELECT datcollate FROM pg_database WHERE datname=current_database()),
    'ctype', (SELECT datctype FROM pg_database WHERE datname=current_database()),
    'collection', 'postgres_catalog_and_pg_stats', 'sample_rows', NULL,
    'sensitive_values', true),
  'settings', jsonb_build_object('seq_page_cost', current_setting('seq_page_cost')::float8,
    'random_page_cost', current_setting('random_page_cost')::float8,
    'cpu_tuple_cost', current_setting('cpu_tuple_cost')::float8,
    'cpu_index_tuple_cost', current_setting('cpu_index_tuple_cost')::float8,
    'cpu_operator_cost', current_setting('cpu_operator_cost')::float8,
    'effective_cache_bytes', pg_size_bytes(current_setting('effective_cache_size')),
    'work_mem_bytes', pg_size_bytes(current_setting('work_mem')),
    'join_collapse_limit', current_setting('join_collapse_limit')::int,
    'from_collapse_limit', current_setting('from_collapse_limit')::int,
    'geqo_threshold', current_setting('geqo_threshold')::int,
    'max_parallel_workers_per_gather', current_setting('max_parallel_workers_per_gather')::int)
    || CASE WHEN pg19 THEN jsonb_build_object('physical', jsonb_build_object(
      'max_worker_processes', current_setting('max_worker_processes')::int,
      'max_parallel_workers', current_setting('max_parallel_workers')::int,
      'parallel_leader_participation', current_setting('parallel_leader_participation')::boolean,
      'parallel_setup_cost', current_setting('parallel_setup_cost')::float8,
      'parallel_tuple_cost', current_setting('parallel_tuple_cost')::float8,
      'min_parallel_table_scan_bytes', pg_size_bytes(current_setting('min_parallel_table_scan_size')),
      'min_parallel_index_scan_bytes', pg_size_bytes(current_setting('min_parallel_index_scan_size')),
      'hash_mem_multiplier', current_setting('hash_mem_multiplier')::float8,
      'block_size_bytes', current_setting('block_size')::int)) ELSE '{}'::jsonb END,
  'relations', coalesce((SELECT jsonb_agg(jsonb_build_object(
    'name', c.relname, 'schema', n.nspname, 'kind', c.relkind,
    'is_partition', c.relispartition, 'rows', c.reltuples, 'pages', c.relpages,
    'all_visible_pages', c.relallvisible, 'size_bytes', pg_relation_size(c.oid),
    'columns', (SELECT jsonb_agg(jsonb_build_object(
      'name', a.attname, 'attnum', a.attnum, 'type_oid', a.atttypid::bigint,
      'type_namespace', tn.nspname, 'type_name', t.typname, 'typmod', a.atttypmod,
      'formatted_type', format_type(a.atttypid,a.atttypmod),
      -- PG19 attnotnull alone includes NOT VALID constraints.
      'not_null', a.attnotnull AND (NOT pg19 OR EXISTS (
        SELECT 1 FROM pg_constraint nn WHERE nn.conrelid=a.attrelid AND nn.contype='n'
          AND nn.conkey=ARRAY[a.attnum] AND nn.convalidated AND (to_jsonb(nn)->>'conenforced')::boolean)),
      'collation', co.collname, 'collation_namespace', cn.nspname,
      'collation_deterministic', co.collisdeterministic,
      'null_frac', s.null_frac, 'n_distinct', s.n_distinct, 'avg_width', s.avg_width,
      'correlation', s.correlation,
      'mcv_values', (SELECT jsonb_agg(value #>> '{}' ORDER BY ord)
        FROM jsonb_array_elements(to_jsonb(s.most_common_vals)) WITH ORDINALITY v(value,ord)),
      'mcv_frequencies', to_jsonb(s.most_common_freqs),
      'histogram_bounds', (SELECT jsonb_agg(value #>> '{}' ORDER BY ord)
        FROM jsonb_array_elements(to_jsonb(s.histogram_bounds)) WITH ORDINALITY v(value,ord))) ORDER BY a.attnum)
      FROM pg_attribute a JOIN pg_type t ON t.oid=a.atttypid JOIN pg_namespace tn ON tn.oid=t.typnamespace
      LEFT JOIN pg_collation co ON co.oid=a.attcollation LEFT JOIN pg_namespace cn ON cn.oid=co.collnamespace
      LEFT JOIN pg_stats s ON s.schemaname=n.nspname AND s.tablename=c.relname AND s.attname=a.attname AND NOT s.inherited
      WHERE a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped),
    'constraints', coalesce((SELECT jsonb_agg(jsonb_build_object(
      'name', con.conname, 'kind', con.contype, 'validated', con.convalidated,
      'deferrable', con.condeferrable, 'initially_deferred', con.condeferred,
      'columns', (SELECT jsonb_agg(a.attname ORDER BY ord)
        FROM unnest(con.conkey) WITH ORDINALITY k(attnum,ord)
        JOIN pg_attribute a ON a.attrelid=con.conrelid AND a.attnum=k.attnum),
      'target_schema', rn.nspname, 'target_table', rc.relname,
      'target_columns', (SELECT jsonb_agg(a.attname ORDER BY ord)
        FROM unnest(con.confkey) WITH ORDINALITY k(attnum,ord)
        JOIN pg_attribute a ON a.attrelid=con.confrelid AND a.attnum=k.attnum),
      'definition', pg_get_constraintdef(con.oid,true))
      || CASE WHEN pg19 THEN jsonb_build_object('enforced', to_jsonb(con)->'conenforced')
         ELSE '{}'::jsonb END ORDER BY con.conname)
      FROM pg_constraint con LEFT JOIN pg_class rc ON rc.oid=con.confrelid
      LEFT JOIN pg_namespace rn ON rn.oid=rc.relnamespace WHERE con.conrelid=c.oid), '[]'::jsonb),
    'indexes', coalesce((SELECT jsonb_agg(jsonb_build_object(
      'name', ic.relname, 'method', am.amname, 'kind', ic.relkind,
      'valid', i.indisvalid, 'ready', i.indisready, 'live', i.indislive,
      'unique', i.indisunique, 'nulls_not_distinct', i.indnullsnotdistinct,
      'pages', ic.relpages, 'rows', ic.reltuples,
      'predicate', pg_get_expr(i.indpred,i.indrelid),
      'expressions', pg_get_expr(i.indexprs,i.indrelid),
      'definition', pg_get_indexdef(i.indexrelid),
      'keys', (SELECT jsonb_agg(jsonb_build_object('column', a.attname,
        'expression', CASE WHEN i.indkey[pos-1]=0 THEN pg_get_indexdef(i.indexrelid,pos,true) ELSE NULL END,
        'descending', (i.indoption[pos-1]&1)<>0, 'nulls_first', (i.indoption[pos-1]&2)<>0,
        'opclass', op.opcname, 'opclass_namespace', onsp.nspname, 'opclass_default', op.opcdefault,
        'collation', co.collname, 'collation_namespace', consp.nspname,
        'collation_deterministic', co.collisdeterministic) ORDER BY pos)
        FROM generate_series(1,i.indnkeyatts) pos
        LEFT JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=i.indkey[pos-1]
        LEFT JOIN pg_opclass op ON op.oid=i.indclass[pos-1] LEFT JOIN pg_namespace onsp ON onsp.oid=op.opcnamespace
        LEFT JOIN pg_collation co ON co.oid=i.indcollation[pos-1] LEFT JOIN pg_namespace consp ON consp.oid=co.collnamespace),
      'includes', coalesce((SELECT jsonb_agg(a.attname ORDER BY pos)
        FROM generate_series(i.indnkeyatts+1,i.indnatts) pos
        JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=i.indkey[pos-1]), '[]'::jsonb))
      || CASE WHEN pg19 THEN jsonb_build_object('size_bytes', pg_relation_size(ic.oid),
                                                'immediate', i.indimmediate,
                                                'check_xmin', i.indcheckxmin)
         ELSE '{}'::jsonb END ORDER BY ic.relname)
      FROM pg_index i JOIN pg_class ic ON ic.oid=i.indexrelid JOIN pg_am am ON am.oid=ic.relam
      WHERE i.indrelid=c.oid), '[]'::jsonb))
    || CASE WHEN pg19 THEN jsonb_build_object('parallel_workers', coalesce((
      SELECT option_value::int FROM pg_options_to_table(c.reloptions)
      WHERE option_name = 'parallel_workers'), -1)) ELSE '{}'::jsonb END ORDER BY c.relname)
    FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
    WHERE n.nspname=:'export_schema' AND c.relkind IN ('r','p','m','v')), '[]'::jsonb))
FROM (SELECT current_setting('server_version_num')::int / 10000 = 19 AS pg19) version;
COMMIT;
