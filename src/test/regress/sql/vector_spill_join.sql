-- ---- Vector spill join parity canary ----
-- The vector hash join probe normally falls back to the row executor as
-- soon as the hash table outgrows statement_mem.  With
-- gp_vectorized_spill_join the probe stays batch-true across the spill
-- batches.  This battery pins result parity of the spilling probe
-- against the fallback over mixed widths, nulls and duplicates, under
-- both planners.

CREATE TABLE vsj_l (k int, a numeric, t text) DISTRIBUTED BY (k);
CREATE TABLE vsj_r (k int, v int8) DISTRIBUTED BY (k);
INSERT INTO vsj_l SELECT i % 7000,
  CASE WHEN i % 13 = 0 THEN NULL ELSE (i % 1000)::numeric * 1.25 END,
  CASE WHEN i % 17 = 0 THEN NULL ELSE 'row-' || (i % 900) END
FROM generate_series(1, 120000) i;
INSERT INTO vsj_r SELECT i % 7000,
  CASE WHEN i % 11 = 0 THEN NULL ELSE i::int8 END
FROM generate_series(1, 30000) i;
ANALYZE vsj_l;
ANALYZE vsj_r;

SET optimizer = on;
SET gp_vectorized_execution = force;
SET statement_mem = '2MB';

-- the spilling probe: batch-true across partitions
SET gp_vectorized_spill_join = on;
SELECT l.k, count(*), sum(l.a), max(r.v), min(l.t)
FROM vsj_l l JOIN vsj_r r ON l.k = r.k
GROUP BY l.k ORDER BY l.k LIMIT 40;
SELECT sum(l.a), sum(r.v), count(DISTINCT l.k)
FROM vsj_l l JOIN vsj_r r ON l.k = r.k;

-- the same join through the row-executor fallback
SET gp_vectorized_spill_join = off;
SELECT l.k, count(*), sum(l.a), max(r.v), min(l.t)
FROM vsj_l l JOIN vsj_r r ON l.k = r.k
GROUP BY l.k ORDER BY l.k LIMIT 40;
SELECT sum(l.a), sum(r.v), count(DISTINCT l.k)
FROM vsj_l l JOIN vsj_r r ON l.k = r.k;

-- an anti-join shape: the probe keeps batches while nothing matches
SET gp_vectorized_spill_join = on;
SELECT count(*) FROM vsj_l l
WHERE NOT EXISTS (SELECT 1 FROM vsj_r r WHERE r.k = l.k AND r.v = 42);

RESET gp_vectorized_spill_join;

-- the same battery under the Postgres planner's force capture
SET optimizer = off;
SET gp_vectorized_spill_join = on;
SELECT l.k, count(*), sum(l.a), max(r.v)
FROM vsj_l l JOIN vsj_r r ON l.k = r.k
GROUP BY l.k ORDER BY l.k LIMIT 40;
SET gp_vectorized_spill_join = off;
SELECT l.k, count(*), sum(l.a), max(r.v)
FROM vsj_l l JOIN vsj_r r ON l.k = r.k
GROUP BY l.k ORDER BY l.k LIMIT 40;
RESET gp_vectorized_spill_join;
RESET optimizer;

RESET statement_mem;
RESET gp_vectorized_execution;
DROP TABLE vsj_l;
DROP TABLE vsj_r;

-- A rescannable multi-batch join: the nested loop semi join stops the
-- inner pull after the first match and rescans it per outer row, and the
-- spill probe replays its partitions once per pass.  A rescannable join
-- therefore stays with the row machine; every outer value must still find
-- its matches in the spilled join output.
CREATE TABLE vsj_outer (o int) DISTRIBUTED REPLICATED;
CREATE TABLE vsj_inner (i1 int, i2 int) DISTRIBUTED REPLICATED;
CREATE TABLE vsj_loops (x int) DISTRIBUTED REPLICATED;
-- skew: values below 20 are much more common on the probe side
INSERT INTO vsj_outer SELECT i % 1000 FROM generate_series(1, 100000) i;
INSERT INTO vsj_outer SELECT i % 20 FROM generate_series(1, 10000) i;
INSERT INTO vsj_inner SELECT i % 10000, i % 10000 FROM generate_series(1, 50000) i;
ANALYZE vsj_outer;
ANALYZE vsj_inner;
-- the row order matters: only the first row is processed before any
-- rescan, and ANALYZE after it tricks the planner into the nested loop
INSERT INTO vsj_loops VALUES (11);
ANALYZE vsj_loops;
INSERT INTO vsj_loops SELECT generate_series(101, 105);
INSERT INTO vsj_loops VALUES (14), (15);

SET statement_mem = '1MB';
SET optimizer = off;
SET enable_nestloop = on;
SET gp_vectorized_execution = force;

SET gp_vectorized_spill_join = on;
SELECT x FROM vsj_loops
WHERE x IN (SELECT i2 FROM vsj_outer JOIN vsj_inner ON o = i1)
ORDER BY x;
SET gp_vectorized_spill_join = off;
SELECT x FROM vsj_loops
WHERE x IN (SELECT i2 FROM vsj_outer JOIN vsj_inner ON o = i1)
ORDER BY x;
RESET gp_vectorized_spill_join;
RESET gp_vectorized_execution;

RESET statement_mem;
RESET optimizer;
RESET enable_nestloop;
DROP TABLE vsj_outer;
DROP TABLE vsj_inner;
DROP TABLE vsj_loops;

