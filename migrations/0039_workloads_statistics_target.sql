-- ANALYZE samples 300 x the largest statistics target of the table and its
-- expression-index columns. At the default 100 that is 30k rows: the whole
-- workloads table, every jsonb body (base64 images) detoasted while ~16
-- expression indexes are evaluated. On 2026-10-24 one auto-ANALYZE grew to
-- 7.3 GB and froze the 8 GB controller host. Target 10 samples 3k rows.
-- Re-run this block (or add SET STATISTICS 10) for any new workloads
-- expression index: a new index column defaults back to 100.
SET lock_timeout = '120s';
DO $$
DECLARE r record;
BEGIN
  FOR r IN SELECT attname FROM pg_attribute
           WHERE attrelid = 'workloads'::regclass AND attnum > 0 AND NOT attisdropped LOOP
    EXECUTE format('ALTER TABLE workloads ALTER COLUMN %I SET STATISTICS 10', r.attname);
  END LOOP;
  FOR r IN SELECT i.indexrelid::regclass AS idx, a.attnum FROM pg_index i
           JOIN pg_attribute a ON a.attrelid = i.indexrelid
           WHERE i.indrelid = 'workloads'::regclass AND a.attnum > 0 AND i.indkey[a.attnum - 1] = 0 LOOP
    EXECUTE format('ALTER INDEX %s ALTER COLUMN %s SET STATISTICS 10', r.idx, r.attnum);
  END LOOP;
END $$;
