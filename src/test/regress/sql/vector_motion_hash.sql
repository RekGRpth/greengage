-- ---- Vector motion hash routing ----
-- The vectorized motion sender routes redistribute rows by hashing batch
-- columns inline for a small set of hash functions.  A key whose hash
-- function has no inline kernel must go through the same fmgr call the
-- row executor makes, and the float kernels must pin zero the way this
-- fork's hashfloat4/hashfloat8 do.  A wrong hash silently lands rows on
-- a wrong segment: direct dispatch then finds nothing, and hash joins
-- miss matches.  Every battery below re-distributes a table with ALTER
-- TABLE (the rehash runs a hash motion), once with the vectorizer off
-- and once under force, and the answers pin the exact segment of every
-- redistributed group.

SET client_min_messages = warning;

DROP TABLE IF EXISTS vmh_num;
DROP TABLE IF EXISTS vmh_by;
DROP TABLE IF EXISTS vmh_cr;
DROP TABLE IF EXISTS vmh_in;
DROP TABLE IF EXISTS vmh_ma;
DROP TABLE IF EXISTS vmh_ts;
DROP TABLE IF EXISTS vmh_tmz;
DROP TABLE IF EXISTS vmh_uu;
DROP TABLE IF EXISTS vmh_iv;
DROP TABLE IF EXISTS vmh_vb;
DROP TABLE IF EXISTS vmh_t;
DROP TABLE IF EXISTS vmh_f8;
DROP TABLE IF EXISTS vmh_f8n;
DROP TABLE IF EXISTS vmh_alt;
DROP TABLE IF EXISTS vmh_l;
DROP TABLE IF EXISTS vmh_r;

CREATE TABLE vmh_num (v numeric(20,10)) DISTRIBUTED RANDOMLY;
CREATE TABLE vmh_by (v bytea) DISTRIBUTED RANDOMLY;
CREATE TABLE vmh_cr (v cidr) DISTRIBUTED RANDOMLY;
CREATE TABLE vmh_in (v inet) DISTRIBUTED RANDOMLY;
CREATE TABLE vmh_ma (v macaddr) DISTRIBUTED RANDOMLY;
CREATE TABLE vmh_ts (v timestamp) DISTRIBUTED RANDOMLY;
CREATE TABLE vmh_tmz (v timetz) DISTRIBUTED RANDOMLY;
CREATE TABLE vmh_uu (v uuid) DISTRIBUTED RANDOMLY;
CREATE TABLE vmh_iv (v interval) DISTRIBUTED RANDOMLY;
CREATE TABLE vmh_vb (v varbit) DISTRIBUTED RANDOMLY;
CREATE TABLE vmh_t (v text) DISTRIBUTED RANDOMLY;
CREATE TABLE vmh_f8 (v float8) DISTRIBUTED RANDOMLY;

INSERT INTO vmh_num SELECT (i % 7)::numeric / 10 FROM generate_series(1, 70) i;
INSERT INTO vmh_by SELECT ('\\x' || lpad((i % 7)::text, 2, '0'))::bytea
FROM generate_series(1, 70) i;
INSERT INTO vmh_cr SELECT ('10.0.' || (i % 7) || '.0/24')::cidr
FROM generate_series(1, 70) i;
INSERT INTO vmh_in SELECT ('10.0.0.' || (i % 7))::inet
FROM generate_series(1, 70) i;
INSERT INTO vmh_ma SELECT
  (lpad((i % 7)::text, 2, '0') || ':AA:BB:CC:DD:0' || (i % 7))::macaddr
FROM generate_series(1, 70) i;
INSERT INTO vmh_ts SELECT ('2020-01-0' || (1 + i % 3))::timestamp
FROM generate_series(1, 70) i;
INSERT INTO vmh_tmz SELECT ('1' || (i % 3) || ':00:00+03')::timetz
FROM generate_series(1, 70) i;
INSERT INTO vmh_uu SELECT
  (lpad((i % 7)::text, 8, '0') || '-0000-0000-0000-000000000000')::uuid
FROM generate_series(1, 70) i;
INSERT INTO vmh_iv SELECT '1 day'::interval + (i % 7) * '1 hour'::interval
FROM generate_series(1, 70) i;
INSERT INTO vmh_vb SELECT (i % 7)::bit(3) FROM generate_series(1, 70) i;
INSERT INTO vmh_t SELECT 'k' || (i % 7) FROM generate_series(1, 70) i;
-- zero floats: 20 x 0.0, 20 x 1.0 and 10 x -0.0; this fork hashes zero
-- to 0, so 0.0 and -0.0 must land together
INSERT INTO vmh_f8 SELECT v FROM (
  SELECT (i % 2)::float8 AS v FROM generate_series(1, 40) i UNION ALL
  SELECT (-0.0)::float8 FROM generate_series(1, 10) i) z;

-- cross-type float = numeric semijoin over ten thousand rows: the probe
-- motion hashes a bare float8 column, the build side a numeric column
CREATE TABLE vmh_f8n (f float8, n numeric(20,10)) DISTRIBUTED RANDOMLY;
INSERT INTO vmh_f8n SELECT (i % 7)::float8, (i % 7)::numeric
FROM generate_series(1, 10000) i;
ANALYZE vmh_f8n;

-- direct dispatch: a point select over a table re-distributed by ALTER
-- TABLE must still find its row on the segment the planner computes
CREATE TABLE vmh_alt (a bytea, b cidr) DISTRIBUTED BY (a);
INSERT INTO vmh_alt VALUES ('d', '0.0.0.0'), ('d', '0.0.0.1');
INSERT INTO vmh_alt VALUES ('e', '0.0.1.0');

-- the MPP-29458 shape: the planner redistributes one side over a bare
-- numeric column, the date = timestamp condition becomes a join filter
CREATE TABLE vmh_l (id numeric(10,0), d date) DISTRIBUTED BY (id);
CREATE TABLE vmh_r (id numeric(10,0), ts timestamp) DISTRIBUTED BY (id, ts);
INSERT INTO vmh_l VALUES (10, '2018-1-10'), (11, '2018-1-11');
INSERT INTO vmh_r VALUES (10, '2018-1-10'), (11, '2018-1-11');

SET gp_vectorized_execution = off;

ALTER TABLE vmh_num SET DISTRIBUTED BY (v);
SELECT 'numeric_off' k, coalesce(v::text, 'NULL') v, gp_segment_id s, count(*)
FROM vmh_num GROUP BY 2, 3 ORDER BY 2, 3;
ALTER TABLE vmh_num SET DISTRIBUTED RANDOMLY;
ALTER TABLE vmh_by SET DISTRIBUTED BY (v);
SELECT 'bytea_off' k, coalesce(v::text, 'NULL') v, gp_segment_id s, count(*)
FROM vmh_by GROUP BY 2, 3 ORDER BY 2, 3;
ALTER TABLE vmh_by SET DISTRIBUTED RANDOMLY;
ALTER TABLE vmh_cr SET DISTRIBUTED BY (v);
SELECT 'cidr_off' k, coalesce(v::text, 'NULL') v, gp_segment_id s, count(*)
FROM vmh_cr GROUP BY 2, 3 ORDER BY 2, 3;
ALTER TABLE vmh_cr SET DISTRIBUTED RANDOMLY;
ALTER TABLE vmh_in SET DISTRIBUTED BY (v);
SELECT 'inet_off' k, coalesce(v::text, 'NULL') v, gp_segment_id s, count(*)
FROM vmh_in GROUP BY 2, 3 ORDER BY 2, 3;
ALTER TABLE vmh_in SET DISTRIBUTED RANDOMLY;
ALTER TABLE vmh_ma SET DISTRIBUTED BY (v);
SELECT 'macaddr_off' k, coalesce(v::text, 'NULL') v, gp_segment_id s, count(*)
FROM vmh_ma GROUP BY 2, 3 ORDER BY 2, 3;
ALTER TABLE vmh_ma SET DISTRIBUTED RANDOMLY;
ALTER TABLE vmh_ts SET DISTRIBUTED BY (v);
SELECT 'timestamp_off' k, coalesce(v::text, 'NULL') v, gp_segment_id s, count(*)
FROM vmh_ts GROUP BY 2, 3 ORDER BY 2, 3;
ALTER TABLE vmh_ts SET DISTRIBUTED RANDOMLY;
ALTER TABLE vmh_tmz SET DISTRIBUTED BY (v);
SELECT 'timetz_off' k, coalesce(v::text, 'NULL') v, gp_segment_id s, count(*)
FROM vmh_tmz GROUP BY 2, 3 ORDER BY 2, 3;
ALTER TABLE vmh_tmz SET DISTRIBUTED RANDOMLY;
ALTER TABLE vmh_uu SET DISTRIBUTED BY (v);
SELECT 'uuid_off' k, coalesce(v::text, 'NULL') v, gp_segment_id s, count(*)
FROM vmh_uu GROUP BY 2, 3 ORDER BY 2, 3;
ALTER TABLE vmh_uu SET DISTRIBUTED RANDOMLY;
ALTER TABLE vmh_iv SET DISTRIBUTED BY (v);
SELECT 'interval_off' k, coalesce(v::text, 'NULL') v, gp_segment_id s, count(*)
FROM vmh_iv GROUP BY 2, 3 ORDER BY 2, 3;
ALTER TABLE vmh_iv SET DISTRIBUTED RANDOMLY;
ALTER TABLE vmh_vb SET DISTRIBUTED BY (v);
SELECT 'varbit_off' k, coalesce(v::text, 'NULL') v, gp_segment_id s, count(*)
FROM vmh_vb GROUP BY 2, 3 ORDER BY 2, 3;
ALTER TABLE vmh_vb SET DISTRIBUTED RANDOMLY;
ALTER TABLE vmh_t SET DISTRIBUTED BY (v);
SELECT 'text_off' k, coalesce(v, 'NULL') v, gp_segment_id s, count(*)
FROM vmh_t GROUP BY 2, 3 ORDER BY 2, 3;
ALTER TABLE vmh_t SET DISTRIBUTED RANDOMLY;

ALTER TABLE vmh_f8 SET DISTRIBUTED BY (v);
SELECT 'f8zero_off' k, coalesce(v::text, 'NULL') v, gp_segment_id s, count(*)
FROM vmh_f8 GROUP BY 2, 3 ORDER BY 2, 3;
ALTER TABLE vmh_f8 SET DISTRIBUTED RANDOMLY;
SELECT 'semi_off' k, count(*) FROM vmh_f8n a
WHERE a.f IN (SELECT n FROM vmh_f8n);
SELECT 'semival_off' k, a.f::text v, count(*)
FROM vmh_f8n a WHERE a.f IN (SELECT n FROM vmh_f8n)
GROUP BY 2 ORDER BY 2;

ALTER TABLE vmh_alt SET DISTRIBUTED BY (b, a);
SELECT 'alt_off' k, count(*) FROM vmh_alt WHERE a = 'd' AND b = '0.0.0.1';
ALTER TABLE vmh_alt SET DISTRIBUTED BY (a);
SELECT 'tsjoin_off' k, count(*) FROM vmh_l l, vmh_r r
WHERE l.id = r.id AND l.d = r.ts;

SET gp_vectorized_execution = force;

ALTER TABLE vmh_num SET DISTRIBUTED BY (v);
SELECT 'numeric_force' k, coalesce(v::text, 'NULL') v, gp_segment_id s, count(*)
FROM vmh_num GROUP BY 2, 3 ORDER BY 2, 3;
ALTER TABLE vmh_num SET DISTRIBUTED RANDOMLY;
ALTER TABLE vmh_by SET DISTRIBUTED BY (v);
SELECT 'bytea_force' k, coalesce(v::text, 'NULL') v, gp_segment_id s, count(*)
FROM vmh_by GROUP BY 2, 3 ORDER BY 2, 3;
ALTER TABLE vmh_by SET DISTRIBUTED RANDOMLY;
ALTER TABLE vmh_cr SET DISTRIBUTED BY (v);
SELECT 'cidr_force' k, coalesce(v::text, 'NULL') v, gp_segment_id s, count(*)
FROM vmh_cr GROUP BY 2, 3 ORDER BY 2, 3;
ALTER TABLE vmh_cr SET DISTRIBUTED RANDOMLY;
ALTER TABLE vmh_in SET DISTRIBUTED BY (v);
SELECT 'inet_force' k, coalesce(v::text, 'NULL') v, gp_segment_id s, count(*)
FROM vmh_in GROUP BY 2, 3 ORDER BY 2, 3;
ALTER TABLE vmh_in SET DISTRIBUTED RANDOMLY;
ALTER TABLE vmh_ma SET DISTRIBUTED BY (v);
SELECT 'macaddr_force' k, coalesce(v::text, 'NULL') v, gp_segment_id s, count(*)
FROM vmh_ma GROUP BY 2, 3 ORDER BY 2, 3;
ALTER TABLE vmh_ma SET DISTRIBUTED RANDOMLY;
ALTER TABLE vmh_ts SET DISTRIBUTED BY (v);
SELECT 'timestamp_force' k, coalesce(v::text, 'NULL') v, gp_segment_id s, count(*)
FROM vmh_ts GROUP BY 2, 3 ORDER BY 2, 3;
ALTER TABLE vmh_ts SET DISTRIBUTED RANDOMLY;
ALTER TABLE vmh_tmz SET DISTRIBUTED BY (v);
SELECT 'timetz_force' k, coalesce(v::text, 'NULL') v, gp_segment_id s, count(*)
FROM vmh_tmz GROUP BY 2, 3 ORDER BY 2, 3;
ALTER TABLE vmh_tmz SET DISTRIBUTED RANDOMLY;
ALTER TABLE vmh_uu SET DISTRIBUTED BY (v);
SELECT 'uuid_force' k, coalesce(v::text, 'NULL') v, gp_segment_id s, count(*)
FROM vmh_uu GROUP BY 2, 3 ORDER BY 2, 3;
ALTER TABLE vmh_uu SET DISTRIBUTED RANDOMLY;
ALTER TABLE vmh_iv SET DISTRIBUTED BY (v);
SELECT 'interval_force' k, coalesce(v::text, 'NULL') v, gp_segment_id s, count(*)
FROM vmh_iv GROUP BY 2, 3 ORDER BY 2, 3;
ALTER TABLE vmh_iv SET DISTRIBUTED RANDOMLY;
ALTER TABLE vmh_vb SET DISTRIBUTED BY (v);
SELECT 'varbit_force' k, coalesce(v::text, 'NULL') v, gp_segment_id s, count(*)
FROM vmh_vb GROUP BY 2, 3 ORDER BY 2, 3;
ALTER TABLE vmh_vb SET DISTRIBUTED RANDOMLY;
ALTER TABLE vmh_t SET DISTRIBUTED BY (v);
SELECT 'text_force' k, coalesce(v, 'NULL') v, gp_segment_id s, count(*)
FROM vmh_t GROUP BY 2, 3 ORDER BY 2, 3;
ALTER TABLE vmh_t SET DISTRIBUTED RANDOMLY;

ALTER TABLE vmh_f8 SET DISTRIBUTED BY (v);
SELECT 'f8zero_force' k, coalesce(v::text, 'NULL') v, gp_segment_id s, count(*)
FROM vmh_f8 GROUP BY 2, 3 ORDER BY 2, 3;
ALTER TABLE vmh_f8 SET DISTRIBUTED RANDOMLY;
SELECT 'semi_force' k, count(*) FROM vmh_f8n a
WHERE a.f IN (SELECT n FROM vmh_f8n);
SELECT 'semival_force' k, a.f::text v, count(*)
FROM vmh_f8n a WHERE a.f IN (SELECT n FROM vmh_f8n)
GROUP BY 2 ORDER BY 2;

ALTER TABLE vmh_alt SET DISTRIBUTED BY (b, a);
SELECT 'alt_force' k, count(*) FROM vmh_alt WHERE a = 'd' AND b = '0.0.0.1';
ALTER TABLE vmh_alt SET DISTRIBUTED BY (a);
SELECT 'tsjoin_force' k, count(*) FROM vmh_l l, vmh_r r
WHERE l.id = r.id AND l.d = r.ts;

RESET gp_vectorized_execution;
RESET client_min_messages;
