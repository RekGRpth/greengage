-- ---- Vector instrumentation canary ----
-- EXPLAIN ANALYZE under force must report real work for the nodes the
-- region machinery drives directly (motion, aggregate, hash build,
-- scan fills), and must keep the honest never-executed marker for
-- nodes that genuinely did not run (a probe behind an empty hash
-- build).  TIMING OFF keeps the output deterministic; the matchsubs
-- mask the run-varying memory and bucket lines.
-- start_matchsubs
-- m/Memory Usage: \d+\w?B/
-- s/Memory Usage: \d+\w?B/Memory Usage: ###B/
-- m/Buckets: \d+/
-- s/Buckets: \d+/Buckets: ###/
-- m/Batches: \d+/
-- s/Batches: \d+/Batches: ###/
-- m/Executor memory: \d+\w? bytes \(seg\d+\)/
-- s/Executor memory: \d+\w? bytes \(seg\d+\)/Executor memory: ### bytes (seg#)/
-- m/Executor memory: \d+\w? bytes/
-- s/Executor memory: \d+\w? bytes/Executor memory: ### bytes/
-- m/Memory used:\s+\d+\w?B/
-- s/Memory used:\s+\d+\w?B/Memory used:  ###B/
-- m/\d+\w? bytes max \(seg\d+\)/
-- s/\d+\w? bytes max \(seg\d+\)/### bytes max (seg#)/
-- m/Work_mem: \d+\w? bytes max/
-- s/Work_mem: \d+\w? bytes max/Work_mem: ### bytes max/
-- m/Hash chain length \d+\.\d avg, \d+ max, using \d+ of \d+ buckets/
-- s/Hash chain length \d+\.\d avg, \d+ max, using \d+ of \d+ buckets/Hash chain length #.# avg, # max, using ### of ### buckets/
-- m/Custom Scan \(VectorRegion\) \(actual rows=\d+ loops=\d+\)/
-- s/Custom Scan \(VectorRegion\) \(actual rows=\d+ loops=\d+\)/Custom Scan (VectorRegion) (actual rows=### loops=1)/
-- end_matchsubs

SET client_min_messages = warning;
DROP TABLE IF EXISTS vi_aocs CASCADE;
DROP TABLE IF EXISTS vi_heap CASCADE;
CREATE TABLE vi_aocs (a int, t text)
WITH (appendonly = true, orientation = column) DISTRIBUTED BY (a);
CREATE TABLE vi_heap (a int, t text) DISTRIBUTED BY (a);
INSERT INTO vi_aocs SELECT g, 't' || (g % 5) FROM generate_series(1, 300) g;
INSERT INTO vi_heap SELECT g, 'h' || (g % 11) FROM generate_series(1, 300) g;
ANALYZE vi_aocs;
ANALYZE vi_heap;
SET gp_vectorized_execution = force;
-- The instrumentation measures region internals on small fixtures: drop
-- the volume bar so force keeps capturing them.
SET gp_vectorized_min_rows = 0;

-- the motion drain and the batch aggregate report their work
-- explain_processing_off
EXPLAIN (ANALYZE, TIMING OFF, COSTS OFF, SUMMARY OFF)
SELECT t, sum(a) FROM vi_aocs GROUP BY t ORDER BY t;
-- explain_processing_on

-- the hash build and the batch join probe report their work
-- explain_processing_off
EXPLAIN (ANALYZE, TIMING OFF, COSTS OFF, SUMMARY OFF)
SELECT count(*) FROM vi_aocs s JOIN vi_heap h ON s.a = h.a;
-- explain_processing_on

-- an empty build skips the probe: the marker stays honest
-- explain_processing_off
EXPLAIN (ANALYZE, TIMING OFF, COSTS OFF, SUMMARY OFF)
SELECT count(*) FROM vi_aocs s JOIN vi_heap h ON s.a = h.a
WHERE h.a > 1000000;
-- explain_processing_on

-- the heap scan fill reports its work
-- explain_processing_off
EXPLAIN (ANALYZE, TIMING OFF, COSTS OFF, SUMMARY OFF)
SELECT count(*) FROM vi_heap WHERE a < 10;
-- explain_processing_on

-- the sort under the region reports its work
-- explain_processing_off
EXPLAIN (ANALYZE, TIMING OFF, COSTS OFF, SUMMARY OFF)
SELECT t FROM vi_aocs ORDER BY t LIMIT 5;
-- explain_processing_on
