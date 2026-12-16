-- ---- Numeric fast transition correctness canary ----
-- The numeric fast path advances max/min through the row executor's own
-- comparator and sum/avg through the decoded-mantissa accumulators the
-- window machinery shares.  The battery pins the exact results over
-- mixed scales, negatives, nulls and int64-mantissa-overflow values
-- (the full-detour fallback), under both planners, and replays a
-- multi-batch grouped sum under EXPLAIN ANALYZE - the shape that caught
-- the aggregate context bug this path first shipped with.

CREATE TABLE vnf_t (k int, v numeric, w numeric) DISTRIBUTED BY (v);
INSERT INTO vnf_t SELECT i % 300,
  CASE WHEN i % 23 = 0 THEN NULL
       WHEN i % 7 = 0 THEN (i * 1.5)::numeric
       WHEN i % 11 = 0 THEN (i % 5) * 1e10 + 0.0000001
       ELSE (i % 1000)::numeric / 7 END,
  CASE WHEN i % 31 = 0 THEN NULL ELSE -1.0 * i - 0.125 END
FROM generate_series(1, 60000) i;
ANALYZE vnf_t;

SET gp_vectorized_execution = force;
SET optimizer = off;

-- grouped and whole-table transitions over mixed scales and nulls
SELECT k, sum(v), avg(v), max(v), min(v) FROM vnf_t GROUP BY k ORDER BY k;
SELECT sum(w), avg(w), max(w), min(w) FROM vnf_t;

-- an expression argument: the numeric arithmetic chains defer their
-- results into mantissa arrays with no datum behind them
SELECT k % 7 AS g, sum(v + w) FROM vnf_t GROUP BY k % 7 ORDER BY g;

-- multi-batch grouped sum replayed under EXPLAIN ANALYZE: the shape
-- that segfaulted the accumulator before the aggregate-context fix
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF)
SELECT k, sum(v) FROM vnf_t GROUP BY k ORDER BY k;

-- int64-mantissa overflow values take the full-detour fallback
CREATE TABLE vnf_huge (k int, v numeric) DISTRIBUTED BY (k);
INSERT INTO vnf_huge SELECT i % 50,
  CASE WHEN i % 9 = 0 THEN ((i::numeric + 1) * 1e30 + 123456789)
       ELSE (i::numeric * 12345678901234567890123456789) END
FROM generate_series(1, 9000) i;
ANALYZE vnf_huge;
SELECT k, sum(v), max(v), min(v) FROM vnf_huge GROUP BY k ORDER BY k;

RESET optimizer;

-- the same battery under ORCA
SET optimizer = on;
SELECT k, sum(v), avg(v), max(v), min(v) FROM vnf_t GROUP BY k ORDER BY k;
SELECT sum(w), avg(w), max(w), min(w) FROM vnf_t;
SELECT k, sum(v), max(v), min(v) FROM vnf_huge GROUP BY k ORDER BY k;
RESET optimizer;

RESET gp_vectorized_execution;
DROP TABLE vnf_huge;
DROP TABLE vnf_t;
