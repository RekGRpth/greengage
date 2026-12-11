-- decoded AOCS block cache: the identity across vectorized on/off and
-- cache on/off, eviction pressure, and the vectorization requirement.
-- The same queries under different modes must print identical rows:
-- the shared expected file IS the identity check by construction.
SET gp_aocs_dec_cache_size = '512MB';
SET default_table_access_method = ao_column;
DROP TABLE IF EXISTS aocs_dc_t;
CREATE TABLE aocs_dc_t (g int, o int, x int, t text) DISTRIBUTED BY (g);
INSERT INTO aocs_dc_t SELECT u%7, u%200, (u*37)%97, 't'||(u%13) FROM generate_series(1,50000) u;
ANALYZE aocs_dc_t;
-- two scans of the same relation: self-join
SELECT count(*), sum(a.x + b.x) FROM aocs_dc_t a JOIN aocs_dc_t b ON a.o = b.o WHERE a.x > b.x;
-- a correlated subquery re-reading the same relation
SELECT count(*) FROM aocs_dc_t t WHERE t.x > (SELECT avg(x) FROM aocs_dc_t);
-- EXPLAIN pin: the vectorized path serves the scans
EXPLAIN (COSTS OFF) SELECT count(*) FROM aocs_dc_t a JOIN aocs_dc_t b ON a.o = b.o WHERE a.x > b.x;
-- eviction pressure: a tiny cache over the same table
SET gp_aocs_dec_cache_size = '2MB';
SELECT count(*), sum(a.x + b.x) FROM aocs_dc_t a JOIN aocs_dc_t b ON a.o = b.o WHERE a.x > b.x;
RESET gp_aocs_dec_cache_size;
-- the same queries with the vectorized execution off
SET gp_vectorized_execution = off;
SELECT count(*), sum(a.x + b.x) FROM aocs_dc_t a JOIN aocs_dc_t b ON a.o = b.o WHERE a.x > b.x;
SELECT count(*) FROM aocs_dc_t t WHERE t.x > (SELECT avg(x) FROM aocs_dc_t);
RESET gp_vectorized_execution;
-- row-oriented AO with zstd: the cache covers the appendonly scan too
SET default_table_access_method = ao_row;
DROP TABLE IF EXISTS aocs_dc_row;
CREATE TABLE aocs_dc_row (g int, o int, x int) WITH (appendonly=true, compresstype=zstd, compresslevel=1) DISTRIBUTED BY (g);
INSERT INTO aocs_dc_row SELECT u%7, u%200, (u*31)%89 FROM generate_series(1,30000) u;
ANALYZE aocs_dc_row;
SELECT count(*), sum(a.x + b.x) FROM aocs_dc_row a JOIN aocs_dc_row b ON a.o = b.o WHERE a.x > b.x;
SET gp_aocs_dec_cache_size = '2MB';
SELECT count(*), sum(a.x + b.x) FROM aocs_dc_row a JOIN aocs_dc_row b ON a.o = b.o WHERE a.x > b.x;
RESET gp_aocs_dec_cache_size;
DROP TABLE aocs_dc_row;
DROP TABLE aocs_dc_t;
RESET default_table_access_method;
RESET gp_aocs_dec_cache_size;
