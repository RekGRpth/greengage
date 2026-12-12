-- ---- Vector plan pins for the tpch battery ----
-- The plans of every tpch query, seeded small and pinned under
-- gp_vectorized_execution = force: EXPLAIN (COSTS OFF) of each query
-- is compared against the expected file, so a capture gain or a
-- capture loss on any query shows in this test's diff alone.  The
-- tables are column-oriented so the scan regions pin too.
SET client_min_messages = warning;
DROP SCHEMA IF EXISTS tpch CASCADE;
CREATE SCHEMA tpch;

DROP SCHEMA IF EXISTS tpch CASCADE;
CREATE SCHEMA tpch;
SET search_path = tpch;

CREATE TABLE region (
    r_regionkey int NOT NULL,
    r_name char(25) NOT NULL,
    r_comment varchar(152)
) WITH (appendonly = true, orientation = column)
DISTRIBUTED RANDOMLY;
CREATE TABLE nation (
    n_nationkey int NOT NULL,
    n_name char(25) NOT NULL,
    n_regionkey int NOT NULL,
    n_comment varchar(152)
) WITH (appendonly = true, orientation = column)
DISTRIBUTED RANDOMLY;
CREATE TABLE supplier (
    s_suppkey int NOT NULL,
    s_name char(25) NOT NULL,
    s_address varchar(40) NOT NULL,
    s_nationkey int NOT NULL,
    s_phone char(15) NOT NULL,
    s_acctbal numeric(12,2) NOT NULL,
    s_comment varchar(101) NOT NULL
) WITH (appendonly = true, orientation = column)
DISTRIBUTED BY (s_suppkey);
CREATE TABLE part (
    p_partkey int NOT NULL,
    p_name varchar(55) NOT NULL,
    p_mfgr char(25) NOT NULL,
    p_brand char(10) NOT NULL,
    p_type varchar(25) NOT NULL,
    p_size int NOT NULL,
    p_container char(10) NOT NULL,
    p_retailprice numeric(12,2) NOT NULL,
    p_comment varchar(23) NOT NULL
) WITH (appendonly = true, orientation = column)
DISTRIBUTED BY (p_partkey);
CREATE TABLE partsupp (
    ps_partkey int NOT NULL,
    ps_suppkey int NOT NULL,
    ps_availqty int NOT NULL,
    ps_supplycost numeric(12,2) NOT NULL,
    ps_comment varchar(199) NOT NULL
) WITH (appendonly = true, orientation = column)
DISTRIBUTED BY (ps_partkey);
CREATE TABLE customer (
    c_custkey int NOT NULL,
    c_name char(25) NOT NULL,
    c_address varchar(40) NOT NULL,
    c_nationkey int NOT NULL,
    c_phone char(15) NOT NULL,
    c_acctbal numeric(12,2) NOT NULL,
    c_mktsegment char(10) NOT NULL,
    c_comment varchar(117) NOT NULL
) WITH (appendonly = true, orientation = column)
DISTRIBUTED BY (c_custkey);
CREATE TABLE orders (
    o_orderkey bigint NOT NULL,
    o_custkey int NOT NULL,
    o_orderstatus char(1) NOT NULL,
    o_totalprice numeric(12,2) NOT NULL,
    o_orderdate date NOT NULL,
    o_orderpriority char(15) NOT NULL,
    o_clerk char(15) NOT NULL,
    o_shippriority int NOT NULL,
    o_comment varchar(79) NOT NULL
) WITH (appendonly = true, orientation = column)
DISTRIBUTED BY (o_orderkey);
CREATE TABLE lineitem (
    l_orderkey bigint NOT NULL,
    l_partkey int NOT NULL,
    l_suppkey int NOT NULL,
    l_linenumber int NOT NULL,
    l_quantity numeric(10,2) NOT NULL,
    l_extendedprice numeric(12,2) NOT NULL,
    l_discount numeric(4,2) NOT NULL,
    l_tax numeric(4,2) NOT NULL,
    l_returnflag char(1) NOT NULL,
    l_linestatus char(1) NOT NULL,
    l_shipdate date NOT NULL,
    l_commitdate date NOT NULL,
    l_receiptdate date NOT NULL,
    l_shipinstruct char(25) NOT NULL,
    l_shipmode char(10) NOT NULL,
    l_comment varchar(44) NOT NULL
) WITH (appendonly = true, orientation = column)
DISTRIBUTED BY (l_orderkey);

CREATE FUNCTION rnd(i bigint, salt int) RETURNS int
LANGUAGE sql IMMUTABLE AS $$ SELECT abs(hashint8(i * 1000003 + salt)) $$;
CREATE FUNCTION odate(k bigint) RETURNS date
LANGUAGE sql IMMUTABLE AS $$ SELECT date '1992-01-01' + (rnd(k, 40) % 2406) $$;

INSERT INTO region VALUES
 (0, 'AFRICA', 'region comment'),
 (1, 'AMERICA', 'region comment'),
 (2, 'ASIA', 'region comment'),
 (3, 'EUROPE', 'region comment'),
 (4, 'MIDDLE EAST', 'region comment');
INSERT INTO nation
SELECT i, n, r, 'nation ' || n FROM (VALUES
 (0,'ALGERIA',0),(1,'ARGENTINA',1),(2,'BRAZIL',1),(3,'CANADA',1),(4,'EGYPT',4),
 (5,'ETHIOPIA',0),(6,'FRANCE',3),(7,'GERMANY',3),(8,'INDIA',2),(9,'INDONESIA',2),
 (10,'IRAN',4),(11,'IRAQ',4),(12,'JAPAN',2),(13,'JORDAN',4),(14,'KENYA',0),
 (15,'MOROCCO',0),(16,'MOZAMBIQUE',0),(17,'PERU',1),(18,'CHINA',2),(19,'ROMANIA',3),
 (20,'SAUDI ARABIA',4),(21,'VIETNAM',2),(22,'RUSSIA',3),(23,'UNITED KINGDOM',3),(24,'UNITED STATES',1)
) AS v(i, n, r);
INSERT INTO supplier
SELECT i, 'Supplier#' || lpad(i::text, 9, '0'), md5(i::text || 's'), rnd(i, 1) % 25,
       lpad((rnd(i, 2) % 999999999)::text, 15, '0'),
       ((rnd(i, 3) % 1099999) - 99999) / 100.0,
       left(md5(i::text || 'sc') || md5(i::text || 'sd'), 101)
FROM generate_series(1, 100) i;
INSERT INTO part
SELECT i,
       (ARRAY['almond','antique','aquamarine','azure','beige','bisque','black','blanched','blue','blush'])[rnd(i, 10) % 10 + 1] || ' ' ||
       (ARRAY['brown','burlywood','burnished','chartreuse','chiffon','chocolate','coral','cornflower','cornsilk','cream'])[rnd(i, 11) % 10 + 1] || ' ' ||
       (ARRAY['cyan','dark','deep','dim','dodger','drab','firebrick','floral','forest','frosted'])[rnd(i, 12) % 10 + 1],
       'Manufacturer#' || (rnd(i, 13) % 5 + 1),
       'Brand#' || (rnd(i, 13) % 5 + 1) || (rnd(i, 14) % 5 + 1),
       (ARRAY['STANDARD','SMALL','MEDIUM','LARGE','ECONOMY','PROMO'])[rnd(i, 15) % 6 + 1] || ' ' ||
       (ARRAY['ANODIZED','BURNISHED','PLATED','POLISHED','BRUSHED'])[rnd(i, 16) % 5 + 1] || ' ' ||
       (ARRAY['TIN','NICKEL','BRASS','STEEL','COPPER'])[rnd(i, 17) % 5 + 1],
       rnd(i, 18) % 50 + 1,
       (ARRAY['SM','LG','MED','JUMBO','WRAP'])[rnd(i, 19) % 5 + 1] || ' ' ||
       (ARRAY['CASE','BOX','BAG','JAR','PKG','PACK','CAN','DRUM'])[rnd(i, 20) % 8 + 1],
       (90000 + ((i / 10) % 20001) + 100 * (i % 1000)) / 100.0,
       left(md5(i::text || 'p'), 23)
FROM generate_series(1, 200) i;
INSERT INTO partsupp
SELECT (i - 1) / 4 + 1,
       (((i - 1) / 4 + 1) + ((i - 1) % 4) * 25) % 100 + 1,
       rnd(i, 21) % 9999 + 1, (rnd(i, 22) % 99900 + 100) / 100.0,
       left(md5(i::text || 'ps') || md5(i::text || 'pt'), 199)
FROM generate_series(1, 800) i;
INSERT INTO customer
SELECT i, 'Customer#' || lpad(i::text, 9, '0'), md5(i::text || 'c'), rnd(i, 30) % 25,
       lpad((rnd(i, 31) % 999999999)::text, 15, '0'),
       ((rnd(i, 32) % 1099999) - 99999) / 100.0,
       (ARRAY['AUTOMOBILE','BUILDING','FURNITURE','MACHINERY','HOUSEHOLD'])[rnd(i, 33) % 5 + 1],
       left(md5(i::text || 'cc') || md5(i::text || 'cd') ||
       CASE WHEN rnd(i, 34) % 100 = 0 THEN ' special requests ' ELSE '' END, 117)
FROM generate_series(1, 150) i;
INSERT INTO orders
SELECT i,
       rnd(i, 41) % 150 + 1,
       CASE WHEN odate(i) < date '1995-06-17' THEN 'F' WHEN rnd(i, 42) % 5 = 0 THEN 'P' ELSE 'O' END,
       (rnd(i, 43) % 45000000 + 100000) / 100.0,
       odate(i),
       (ARRAY['1-URGENT','2-HIGH','3-MEDIUM','4-NOT SPECIFIED','5-LOW'])[rnd(i, 44) % 5 + 1],
       'Clerk#' || lpad((rnd(i, 45) % 1000 + 1)::text, 9, '0'),
       0,
       left(md5(i::text || 'oc') || CASE WHEN rnd(i, 46) % 50 = 0 THEN ' special requests ' ELSE '' END, 79)
FROM generate_series(1, 1500) i;
INSERT INTO lineitem
SELECT (i - 1) / 4 + 1,
       rnd(i, 50) % 200 + 1,
       rnd(i, 51) % 100 + 1,
       (i - 1) % 4 + 1,
       rnd(i, 52) % 100 + 1,
       (rnd(i, 52) % 100 + 1) * ((90000 + ((rnd(i, 50) % 200 + 1) % 20001) + 100 * (rnd(i, 50) % 1000)) / 100.0),
       (rnd(i, 53) % 11) / 100.0,
       (rnd(i, 54) % 9) / 100.0,
       CASE WHEN odate((i - 1) / 4 + 1) + (rnd(i, 55) % 121 + 1) + (rnd(i, 57) % 30 + 1) <= date '1995-06-17'
            THEN (ARRAY['R','A'])[rnd(i, 58) % 2 + 1] ELSE 'N' END,
       CASE WHEN odate((i - 1) / 4 + 1) + (rnd(i, 55) % 121 + 1) > date '1995-06-17' THEN 'O' ELSE 'F' END,
       odate((i - 1) / 4 + 1) + (rnd(i, 55) % 121 + 1),
       odate((i - 1) / 4 + 1) + (rnd(i, 56) % 61 + 30),
       odate((i - 1) / 4 + 1) + (rnd(i, 55) % 121 + 1) + (rnd(i, 57) % 30 + 1),
       (ARRAY['DELIVER IN PERSON','COLLECT COD','NONE','TAKE BACK RETURN'])[rnd(i, 59) % 4 + 1],
       (ARRAY['REG AIR','AIR','RAIL','SHIP','TRUCK','MAIL','FOB'])[rnd(i, 60) % 7 + 1],
       left(md5(i::text || 'l'), 27)
FROM generate_series(1, 6000) i;
ANALYZE region; ANALYZE nation; ANALYZE supplier; ANALYZE part;
ANALYZE partsupp; ANALYZE customer; ANALYZE orders; ANALYZE lineitem;

CREATE TABLE local_region AS SELECT * FROM region;
CREATE TABLE local_nation AS SELECT * FROM nation;
CREATE TABLE local_supplier AS SELECT * FROM supplier;
CREATE TABLE local_part AS SELECT * FROM part;
CREATE TABLE local_partsupp AS SELECT * FROM partsupp;
CREATE TABLE local_customer AS SELECT * FROM customer;
CREATE TABLE local_orders AS SELECT * FROM orders;
CREATE TABLE local_lineitem AS SELECT * FROM lineitem;
ANALYZE local_region; ANALYZE local_nation; ANALYZE local_supplier; ANALYZE local_part;
ANALYZE local_partsupp; ANALYZE local_customer; ANALYZE local_orders; ANALYZE local_lineitem;

SET search_path = tpch;
SET gp_vectorized_execution = force;

-- q01
EXPLAIN (COSTS OFF)
SELECT
    l_returnflag,
    l_linestatus,
    sum(l_quantity) AS sum_qty,
    sum(l_extendedprice) AS sum_base_price,
    sum(l_extendedprice * (1 - l_discount)) AS sum_disc_price,
    sum(l_extendedprice * (1 - l_discount) * (1 + l_tax)) AS sum_charge,
    avg(l_quantity) AS avg_qty,
    avg(l_extendedprice) AS avg_price,
    avg(l_discount) AS avg_disc,
    count(*) AS count_order
FROM
    lineitem
WHERE
    l_shipdate <= CAST('1998-09-02' AS date)
GROUP BY
    l_returnflag,
    l_linestatus
ORDER BY
    l_returnflag,
    l_linestatus;

-- q02
EXPLAIN (COSTS OFF)
SELECT
    s_acctbal,
    s_name,
    n_name,
    p_partkey,
    p_mfgr,
    s_address,
    s_phone,
    s_comment
FROM
    part,
    supplier,
    partsupp,
    nation,
    region
WHERE
    p_partkey = ps_partkey
    AND s_suppkey = ps_suppkey
    AND p_size = 15
    AND p_type LIKE '%BRASS'
    AND s_nationkey = n_nationkey
    AND n_regionkey = r_regionkey
    AND r_name = 'EUROPE'
    AND ps_supplycost = (
        SELECT
            min(ps_supplycost)
        FROM
            partsupp,
            supplier,
            nation,
            region
        WHERE
            p_partkey = ps_partkey
            AND s_suppkey = ps_suppkey
            AND s_nationkey = n_nationkey
            AND n_regionkey = r_regionkey
            AND r_name = 'EUROPE')
ORDER BY
    s_acctbal DESC,
    n_name,
    s_name,
    p_partkey
LIMIT 100;

-- q03
EXPLAIN (COSTS OFF)
SELECT
    l_orderkey,
    sum(l_extendedprice * (1 - l_discount)) AS revenue,
    o_orderdate,
    o_shippriority
FROM
    customer,
    orders,
    lineitem
WHERE
    c_mktsegment = 'BUILDING'
    AND c_custkey = o_custkey
    AND l_orderkey = o_orderkey
    AND o_orderdate < CAST('1995-03-15' AS date)
    AND l_shipdate > CAST('1995-03-15' AS date)
GROUP BY
    l_orderkey,
    o_orderdate,
    o_shippriority
ORDER BY
    revenue DESC,
    o_orderdate
LIMIT 10;

-- q04
EXPLAIN (COSTS OFF)
SELECT
    o_orderpriority,
    count(*) AS order_count
FROM
    orders
WHERE
    o_orderdate >= CAST('1993-07-01' AS date)
    AND o_orderdate < CAST('1993-10-01' AS date)
    AND EXISTS (
        SELECT
            *
        FROM
            lineitem
        WHERE
            l_orderkey = o_orderkey
            AND l_commitdate < l_receiptdate)
GROUP BY
    o_orderpriority
ORDER BY
    o_orderpriority;

-- q05
EXPLAIN (COSTS OFF)
SELECT
    n_name,
    sum(l_extendedprice * (1 - l_discount)) AS revenue
FROM
    customer,
    orders,
    lineitem,
    supplier,
    nation,
    region
WHERE
    c_custkey = o_custkey
    AND l_orderkey = o_orderkey
    AND l_suppkey = s_suppkey
    AND c_nationkey = s_nationkey
    AND s_nationkey = n_nationkey
    AND n_regionkey = r_regionkey
    AND r_name = 'ASIA'
    AND o_orderdate >= CAST('1994-01-01' AS date)
    AND o_orderdate < CAST('1995-01-01' AS date)
GROUP BY
    n_name
ORDER BY
    revenue DESC;

-- q06
EXPLAIN (COSTS OFF)
SELECT
    sum(l_extendedprice * l_discount) AS revenue
FROM
    lineitem
WHERE
    l_shipdate >= CAST('1994-01-01' AS date)
    AND l_shipdate < CAST('1995-01-01' AS date)
    AND l_discount BETWEEN 0.05
    AND 0.07
    AND l_quantity < 24;

-- q07
EXPLAIN (COSTS OFF)
SELECT
    supp_nation,
    cust_nation,
    l_year,
    sum(volume) AS revenue
FROM (
    SELECT
        n1.n_name AS supp_nation,
        n2.n_name AS cust_nation,
        extract(year FROM l_shipdate) AS l_year,
        l_extendedprice * (1 - l_discount) AS volume
    FROM
        supplier,
        lineitem,
        orders,
        customer,
        nation n1,
        nation n2
    WHERE
        s_suppkey = l_suppkey
        AND o_orderkey = l_orderkey
        AND c_custkey = o_custkey
        AND s_nationkey = n1.n_nationkey
        AND c_nationkey = n2.n_nationkey
        AND ((n1.n_name = 'FRANCE'
                AND n2.n_name = 'GERMANY')
            OR (n1.n_name = 'GERMANY'
                AND n2.n_name = 'FRANCE'))
        AND l_shipdate BETWEEN CAST('1995-01-01' AS date)
        AND CAST('1996-12-31' AS date)) AS shipping
GROUP BY
    supp_nation,
    cust_nation,
    l_year
ORDER BY
    supp_nation,
    cust_nation,
    l_year;

-- q08
EXPLAIN (COSTS OFF)
SELECT
    o_year,
    sum(
        CASE WHEN nation = 'BRAZIL' THEN
            volume
        ELSE
            0
        END) / sum(volume) AS mkt_share
FROM (
    SELECT
        extract(year FROM o_orderdate) AS o_year,
        l_extendedprice * (1 - l_discount) AS volume,
        n2.n_name AS nation
    FROM
        part,
        supplier,
        lineitem,
        orders,
        customer,
        nation n1,
        nation n2,
        region
    WHERE
        p_partkey = l_partkey
        AND s_suppkey = l_suppkey
        AND l_orderkey = o_orderkey
        AND o_custkey = c_custkey
        AND c_nationkey = n1.n_nationkey
        AND n1.n_regionkey = r_regionkey
        AND r_name = 'AMERICA'
        AND s_nationkey = n2.n_nationkey
        AND o_orderdate BETWEEN CAST('1995-01-01' AS date)
        AND CAST('1996-12-31' AS date)
        AND p_type = 'ECONOMY ANODIZED STEEL') AS all_nations
GROUP BY
    o_year
ORDER BY
    o_year;

-- q09
EXPLAIN (COSTS OFF)
SELECT
    nation,
    o_year,
    sum(amount) AS sum_profit
FROM (
    SELECT
        n_name AS nation,
        extract(year FROM o_orderdate) AS o_year,
        l_extendedprice * (1 - l_discount) - ps_supplycost * l_quantity AS amount
    FROM
        part,
        supplier,
        lineitem,
        partsupp,
        orders,
        nation
    WHERE
        s_suppkey = l_suppkey
        AND ps_suppkey = l_suppkey
        AND ps_partkey = l_partkey
        AND p_partkey = l_partkey
        AND o_orderkey = l_orderkey
        AND s_nationkey = n_nationkey
        AND p_name LIKE '%green%') AS profit
GROUP BY
    nation,
    o_year
ORDER BY
    nation,
    o_year DESC;

-- q10
EXPLAIN (COSTS OFF)
SELECT
    c_custkey,
    c_name,
    sum(l_extendedprice * (1 - l_discount)) AS revenue,
    c_acctbal,
    n_name,
    c_address,
    c_phone,
    c_comment
FROM
    customer,
    orders,
    lineitem,
    nation
WHERE
    c_custkey = o_custkey
    AND l_orderkey = o_orderkey
    AND o_orderdate >= CAST('1993-10-01' AS date)
    AND o_orderdate < CAST('1994-01-01' AS date)
    AND l_returnflag = 'R'
    AND c_nationkey = n_nationkey
GROUP BY
    c_custkey,
    c_name,
    c_acctbal,
    c_phone,
    n_name,
    c_address,
    c_comment
ORDER BY
    revenue DESC
LIMIT 20;

-- q11
EXPLAIN (COSTS OFF)
SELECT
    ps_partkey,
    sum(ps_supplycost * ps_availqty) AS value
FROM
    partsupp,
    supplier,
    nation
WHERE
    ps_suppkey = s_suppkey
    AND s_nationkey = n_nationkey
    AND n_name = 'GERMANY'
GROUP BY
    ps_partkey
HAVING
    sum(ps_supplycost * ps_availqty) > (
        SELECT
            sum(ps_supplycost * ps_availqty) * 0.0001000000
        FROM
            partsupp,
            supplier,
            nation
        WHERE
            ps_suppkey = s_suppkey
            AND s_nationkey = n_nationkey
            AND n_name = 'GERMANY')
ORDER BY
    value DESC;

-- q12
EXPLAIN (COSTS OFF)
SELECT
    l_shipmode,
    sum(
        CASE WHEN o_orderpriority = '1-URGENT'
            OR o_orderpriority = '2-HIGH' THEN
            1
        ELSE
            0
        END) AS high_line_count,
    sum(
        CASE WHEN o_orderpriority <> '1-URGENT'
            AND o_orderpriority <> '2-HIGH' THEN
            1
        ELSE
            0
        END) AS low_line_count
FROM
    orders,
    lineitem
WHERE
    o_orderkey = l_orderkey
    AND l_shipmode IN ('MAIL', 'SHIP')
    AND l_commitdate < l_receiptdate
    AND l_shipdate < l_commitdate
    AND l_receiptdate >= CAST('1994-01-01' AS date)
    AND l_receiptdate < CAST('1995-01-01' AS date)
GROUP BY
    l_shipmode
ORDER BY
    l_shipmode;

-- q13
EXPLAIN (COSTS OFF)
SELECT
    c_count,
    count(*) AS custdist
FROM (
    SELECT
        c_custkey,
        count(o_orderkey)
    FROM
        customer
    LEFT OUTER JOIN orders ON c_custkey = o_custkey
    AND o_comment NOT LIKE '%special%requests%'
GROUP BY
    c_custkey) AS c_orders (c_custkey,
        c_count)
GROUP BY
    c_count
ORDER BY
    custdist DESC,
    c_count DESC;

-- q14
EXPLAIN (COSTS OFF)
SELECT
    100.00 * sum(
        CASE WHEN p_type LIKE 'PROMO%' THEN
            l_extendedprice * (1 - l_discount)
        ELSE
            0
        END) / sum(l_extendedprice * (1 - l_discount)) AS promo_revenue
FROM
    lineitem,
    part
WHERE
    l_partkey = p_partkey
    AND l_shipdate >= date '1995-09-01'
    AND l_shipdate < CAST('1995-10-01' AS date);

-- q15
EXPLAIN (COSTS OFF)
WITH revenue AS (
    SELECT
        l_suppkey AS supplier_no,
        sum(l_extendedprice * (1 - l_discount)) AS total_revenue
    FROM
        lineitem
    WHERE
        l_shipdate >= CAST('1996-01-01' AS date)
      AND l_shipdate < CAST('1996-04-01' AS date)
    GROUP BY
        supplier_no
)
SELECT
    s_suppkey,
    s_name,
    s_address,
    s_phone,
    total_revenue
FROM
    supplier,
    revenue
WHERE
    s_suppkey = supplier_no
    AND total_revenue = (
        SELECT
            max(total_revenue)
        FROM revenue)
ORDER BY
    s_suppkey;

-- q16
EXPLAIN (COSTS OFF)
SELECT
    p_brand,
    p_type,
    p_size,
    count(DISTINCT ps_suppkey) AS supplier_cnt
FROM
    partsupp,
    part
WHERE
    p_partkey = ps_partkey
    AND p_brand <> 'Brand#45'
    AND p_type NOT LIKE 'MEDIUM POLISHED%'
    AND p_size IN (49, 14, 23, 45, 19, 3, 36, 9)
    AND ps_suppkey NOT IN (
        SELECT
            s_suppkey
        FROM
            supplier
        WHERE
            s_comment LIKE '%Customer%Complaints%')
GROUP BY
    p_brand,
    p_type,
    p_size
ORDER BY
    supplier_cnt DESC,
    p_brand,
    p_type,
    p_size;

-- q17
EXPLAIN (COSTS OFF)
SELECT
    sum(l_extendedprice) / 7.0 AS avg_yearly
FROM
    lineitem,
    part
WHERE
    p_partkey = l_partkey
    AND p_brand = 'Brand#23'
    AND p_container = 'MED BOX'
    AND l_quantity < (
        SELECT
            0.2 * avg(l_quantity)
        FROM
            lineitem
        WHERE
            l_partkey = p_partkey);

-- q18
EXPLAIN (COSTS OFF)
SELECT
    c_name,
    c_custkey,
    o_orderkey,
    o_orderdate,
    o_totalprice,
    sum(l_quantity)
FROM
    customer,
    orders,
    lineitem
WHERE
    o_orderkey IN (
        SELECT
            l_orderkey
        FROM
            lineitem
        GROUP BY
            l_orderkey
        HAVING
            sum(l_quantity) > 300)
    AND c_custkey = o_custkey
    AND o_orderkey = l_orderkey
GROUP BY
    c_name,
    c_custkey,
    o_orderkey,
    o_orderdate,
    o_totalprice
ORDER BY
    o_totalprice DESC,
    o_orderdate
LIMIT 100;

-- q19
EXPLAIN (COSTS OFF)
SELECT
    sum(l_extendedprice * (1 - l_discount)) AS revenue
FROM
    lineitem,
    part
WHERE (p_partkey = l_partkey
    AND p_brand = 'Brand#12'
    AND p_container IN ('SM CASE', 'SM BOX', 'SM PACK', 'SM PKG')
    AND l_quantity >= 1
    AND l_quantity <= 1 + 10
    AND p_size BETWEEN 1 AND 5
    AND l_shipmode IN ('AIR', 'AIR REG')
    AND l_shipinstruct = 'DELIVER IN PERSON')
    OR (p_partkey = l_partkey
        AND p_brand = 'Brand#23'
        AND p_container IN ('MED BAG', 'MED BOX', 'MED PKG', 'MED PACK')
        AND l_quantity >= 10
        AND l_quantity <= 10 + 10
        AND p_size BETWEEN 1 AND 10
        AND l_shipmode IN ('AIR', 'AIR REG')
        AND l_shipinstruct = 'DELIVER IN PERSON')
    OR (p_partkey = l_partkey
        AND p_brand = 'Brand#34'
        AND p_container IN ('LG CASE', 'LG BOX', 'LG PACK', 'LG PKG')
        AND l_quantity >= 20
        AND l_quantity <= 20 + 10
        AND p_size BETWEEN 1 AND 15
        AND l_shipmode IN ('AIR', 'AIR REG')
        AND l_shipinstruct = 'DELIVER IN PERSON');

-- q20
EXPLAIN (COSTS OFF)
SELECT
    s_name,
    s_address
FROM
    supplier,
    nation
WHERE
    s_suppkey IN (
        SELECT
            ps_suppkey
        FROM
            partsupp
        WHERE
            ps_partkey IN (
                SELECT
                    p_partkey
                FROM
                    part
                WHERE
                    p_name LIKE 'forest%')
                AND ps_availqty > (
                    SELECT
                        0.5 * sum(l_quantity)
                    FROM
                        lineitem
                    WHERE
                        l_partkey = ps_partkey
                        AND l_suppkey = ps_suppkey
                        AND l_shipdate >= CAST('1994-01-01' AS date)
                        AND l_shipdate < CAST('1995-01-01' AS date)))
            AND s_nationkey = n_nationkey
            AND n_name = 'CANADA'
        ORDER BY
            s_name;

-- q21
EXPLAIN (COSTS OFF)
SELECT
    s_name,
    count(*) AS numwait
FROM
    supplier,
    lineitem l1,
    orders,
    nation
WHERE
    s_suppkey = l1.l_suppkey
    AND o_orderkey = l1.l_orderkey
    AND o_orderstatus = 'F'
    AND l1.l_receiptdate > l1.l_commitdate
    AND EXISTS (
        SELECT
            *
        FROM
            lineitem l2
        WHERE
            l2.l_orderkey = l1.l_orderkey
            AND l2.l_suppkey <> l1.l_suppkey)
    AND NOT EXISTS (
        SELECT
            *
        FROM
            lineitem l3
        WHERE
            l3.l_orderkey = l1.l_orderkey
            AND l3.l_suppkey <> l1.l_suppkey
            AND l3.l_receiptdate > l3.l_commitdate)
    AND s_nationkey = n_nationkey
    AND n_name = 'SAUDI ARABIA'
GROUP BY
    s_name
ORDER BY
    numwait DESC,
    s_name
LIMIT 100;

-- q22
EXPLAIN (COSTS OFF)
SELECT
    cntrycode,
    count(*) AS numcust,
    sum(c_acctbal) AS totacctbal
FROM (
    SELECT
        substring(c_phone FROM 1 FOR 2) AS cntrycode,
        c_acctbal
    FROM
        customer
    WHERE
        substring(c_phone FROM 1 FOR 2) IN ('13', '31', '23', '29', '30', '18', '17')
        AND c_acctbal > (
            SELECT
                avg(c_acctbal)
            FROM
                customer
            WHERE
                c_acctbal > 0.00
                AND substring(c_phone FROM 1 FOR 2) IN ('13', '31', '23', '29', '30', '18', '17'))
            AND NOT EXISTS (
                SELECT
                    *
                FROM
                    orders
                WHERE
                    o_custkey = c_custkey)) AS custsale
GROUP BY
    cntrycode
ORDER BY
    cntrycode;

RESET gp_vectorized_execution;
DROP SCHEMA tpch CASCADE;
