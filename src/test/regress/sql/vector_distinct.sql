-- ---- Vector coverage: DISTINCT aggregates ----
-- Pins DISTINCT aggregate forms without FILTER under force, and pins
-- force == off on the same statements.  The vector executor feeds
-- per-group tuplesorts (numSortCols > 0) and drains them through the
-- row finalize path; the planner may also take the two-phase DQA plan,
-- whose levels are supported region shapes.  FILTER forms stay out:
-- the base planner misplaces the filter in the single-DQA rewrite
-- (tracked separately).
SET client_min_messages = warning;
DROP TABLE IF EXISTS vector_distinct_col;
DROP TABLE IF EXISTS vector_distinct_heap;
CREATE TABLE vector_distinct_col (k int, g int, v int, t text,
                                  n numeric(10,2), d date)
WITH (appendonly = true, orientation = column)
DISTRIBUTED BY (k);
INSERT INTO vector_distinct_col
SELECT i, i % 7,
       CASE WHEN i % 97 = 0 THEN NULL ELSE i % 23 END,
       CASE WHEN i % 89 = 0 THEN NULL ELSE 't' || (i % 11) END,
       (i % 17)::numeric(10,2),
       date '2020-01-01' + (i % 5)
FROM generate_series(1, 3000) AS i;
CREATE TABLE vector_distinct_heap (k int, g int, v int) DISTRIBUTED BY (k);
INSERT INTO vector_distinct_heap
SELECT i, i % 7, i % 23 FROM generate_series(1, 3000) AS i;
ANALYZE vector_distinct_col;
ANALYZE vector_distinct_heap;
SET gp_vectorized_execution = force;
-- plan canary: single DISTINCT aggregate, no GROUP BY
EXPLAIN (COSTS OFF) SELECT count(DISTINCT v) FROM vector_distinct_col;
-- plan canary: grouped DISTINCT aggregate
EXPLAIN (COSTS OFF) SELECT g, count(DISTINCT v) FROM vector_distinct_col
GROUP BY g;
-- plan canary: several DISTINCT aggregates on different arguments
EXPLAIN (COSTS OFF) SELECT count(DISTINCT v), count(DISTINCT t)
FROM vector_distinct_col;
-- results under force
SELECT count(DISTINCT v), count(v), count(*) FROM vector_distinct_col;
SELECT sum(DISTINCT v), min(DISTINCT v), max(DISTINCT v)
FROM vector_distinct_col;
SELECT avg(DISTINCT v) FROM vector_distinct_col;
SELECT count(DISTINCT t), count(DISTINCT n), count(DISTINCT d)
FROM vector_distinct_col;
SELECT min(DISTINCT d), max(DISTINCT d), avg(DISTINCT n)
FROM vector_distinct_col;
SELECT g, count(DISTINCT v) FROM vector_distinct_col GROUP BY g ORDER BY g;
SELECT t, count(DISTINCT d) FROM vector_distinct_col GROUP BY t ORDER BY t;
SELECT count(DISTINCT v), count(DISTINCT t), count(DISTINCT n),
       sum(DISTINCT n) FROM vector_distinct_col;
SELECT g, count(DISTINCT v), count(DISTINCT t) FROM vector_distinct_col
GROUP BY g ORDER BY g;
SELECT count(DISTINCT v) FROM vector_distinct_heap;
SELECT g, count(DISTINCT v) FROM vector_distinct_heap GROUP BY g ORDER BY g;
-- same statements, row executor: answers must match
SET gp_vectorized_execution = off;
SELECT count(DISTINCT v), count(v), count(*) FROM vector_distinct_col;
SELECT sum(DISTINCT v), min(DISTINCT v), max(DISTINCT v)
FROM vector_distinct_col;
SELECT avg(DISTINCT v) FROM vector_distinct_col;
SELECT count(DISTINCT t), count(DISTINCT n), count(DISTINCT d)
FROM vector_distinct_col;
SELECT min(DISTINCT d), max(DISTINCT d), avg(DISTINCT n)
FROM vector_distinct_col;
SELECT g, count(DISTINCT v) FROM vector_distinct_col GROUP BY g ORDER BY g;
SELECT t, count(DISTINCT d) FROM vector_distinct_col GROUP BY t ORDER BY t;
SELECT count(DISTINCT v), count(DISTINCT t), count(DISTINCT n),
       sum(DISTINCT n) FROM vector_distinct_col;
SELECT g, count(DISTINCT v), count(DISTINCT t) FROM vector_distinct_col
GROUP BY g ORDER BY g;
SELECT count(DISTINCT v) FROM vector_distinct_heap;
SELECT g, count(DISTINCT v) FROM vector_distinct_heap GROUP BY g ORDER BY g;
RESET gp_vectorized_execution;
DROP TABLE vector_distinct_col;
DROP TABLE vector_distinct_heap;
