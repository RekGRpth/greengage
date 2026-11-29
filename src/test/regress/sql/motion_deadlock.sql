-- detailed background please refer to the thread in gpdb-dev
-- https://groups.google.com/a/greenplum.org/g/gpdb-dev/c/Y4ajINeKeUw
set gp_interconnect_queue_depth =1;
set gp_interconnect_snd_queue_depth =1;
set gp_autostats_mode = none;
set disable_cost = 1e20;
-- To make this test case stable, we need autovacuum
-- to be off.
show autovacuum;

-- NOTES: motion deadlock seems cannot happen under merge join,
-- merge join needs both inner and outer is ordered, which means
-- if there is a motion, there must be a sort node above it.
-- Sort node will exhaust all tuples from motion.

-- ==============================================
-- outer plan & inner plan deadlock
-- ==============================================
create table t_motion_deadlock_1(a int, b int);
create table t_motion_deadlock_2(a int, b int);

insert into t_motion_deadlock_1 select i,i from generate_series(1, 30000)i;
delete from t_motion_deadlock_1 where gp_segment_id <> 1;

insert into t_motion_deadlock_2 select i,i from generate_series(1, 30000)i;
delete from t_motion_deadlock_2 where gp_segment_id <> 0;
insert into t_motion_deadlock_2
select y.a, x.b from t_motion_deadlock_1 x, t_motion_deadlock_2 y limit 10;

-- below plan should redistribute both inner and outer
-- hash join
explain (costs off, verbose)
select count(1)
from
  t_motion_deadlock_1 x,
  t_motion_deadlock_2 y
where x.b = y.b;

select count(1)
from
  t_motion_deadlock_1 x,
  t_motion_deadlock_2 y
where x.b = y.b;

-- nestloop join
set enable_hashjoin = 0; set optimizer_enable_hashjoin = 0;
set enable_nestloop = 1; set optimizer_enable_nljoin = 1;
set enable_mergejoin = 0; set optimizer_enable_mergejoin = 0;

explain (costs off, verbose)
select count(1)
from
  t_motion_deadlock_1 x,
  t_motion_deadlock_2 y
where x.b = y.b;

select count(1)
from
  t_motion_deadlock_1 x,
  t_motion_deadlock_2 y
where x.b = y.b;

-- merge join is OK, but lets also put a case here
set enable_hashjoin = 0; set optimizer_enable_hashjoin = 0;
set enable_nestloop = 0; set optimizer_enable_nljoin = 0;
set enable_mergejoin = 1; set optimizer_enable_mergejoin = 1;

explain (costs off, verbose)
select count(1)
from
  t_motion_deadlock_1 x,
  t_motion_deadlock_2 y
where x.b = y.b;

select count(1)
from
  t_motion_deadlock_1 x,
  t_motion_deadlock_2 y
where x.b = y.b;

reset enable_hashjoin; reset optimizer_enable_hashjoin;
reset enable_nestloop; reset optimizer_enable_nljoin;
reset enable_mergejoin; reset optimizer_enable_mergejoin;

drop table t_motion_deadlock_1;
drop table t_motion_deadlock_2;

-- ==============================================
-- outer plan & joinqual
-- ==============================================
create table t_motion_deadlock_1(a int, b int);
create table t_motion_deadlock_2(a int, b int);
create table t_motion_deadlock_3(a int, b int);

insert into t_motion_deadlock_1 select i,i from generate_series(1, 10000)i;
delete from t_motion_deadlock_1 where gp_segment_id <> 1;
insert into t_motion_deadlock_2 select i,i from generate_series(1, 30)i;
insert into t_motion_deadlock_3 select i,i from generate_series(1, 10000)i;

-- hash join
explain (costs off, verbose)
select count(1)
from
  t_motion_deadlock_1 x join t_motion_deadlock_2 y
  on x.b = y.a and
     x.b + y.a > (select count(1) from t_motion_deadlock_3 z where z.b < x.a + y.b);

select count(1)
from
  t_motion_deadlock_1 x join t_motion_deadlock_2 y
  on x.b = y.a and
     x.b + y.a > (select count(1) from t_motion_deadlock_3 z where z.b < x.a + y.b);

-- nestloop join
set enable_hashjoin = 0; set optimizer_enable_hashjoin = 0;
set enable_nestloop = 1; set optimizer_enable_nljoin = 1;
set enable_mergejoin = 0; set optimizer_enable_mergejoin = 0;

explain (costs off, verbose)
select count(1)
from
  t_motion_deadlock_1 x join t_motion_deadlock_2 y
  on x.b = y.a and
     x.b + y.a > (select count(1) from t_motion_deadlock_3 z where z.b < x.a + y.b);

select count(1)
from
  t_motion_deadlock_1 x join t_motion_deadlock_2 y
  on x.b = y.a and
     x.b + y.a > (select count(1) from t_motion_deadlock_3 z where z.b < x.a + y.b);

-- merge join is OK, but lets also put a case here
set enable_hashjoin = 0; set optimizer_enable_hashjoin = 0;
set enable_nestloop = 0; set optimizer_enable_nljoin = 0;
set enable_mergejoin = 1; set optimizer_enable_mergejoin = 1;

explain (costs off, verbose)
select count(1)
from
  t_motion_deadlock_1 x join t_motion_deadlock_2 y
  on x.b = y.a and
     x.b + y.a > (select count(1) from t_motion_deadlock_3 z where z.b < x.a + y.b);

select count(1)
from
  t_motion_deadlock_1 x join t_motion_deadlock_2 y
  on x.b = y.a and
     x.b + y.a > (select count(1) from t_motion_deadlock_3 z where z.b < x.a + y.b);

reset enable_hashjoin; reset optimizer_enable_hashjoin;
reset enable_nestloop; reset optimizer_enable_nljoin;
reset enable_mergejoin; reset optimizer_enable_mergejoin;

-- ==============================================
-- outer plan & qual
-- ==============================================
-- hash join
explain (costs off, verbose)
select count(1)
from
  t_motion_deadlock_1 x left join t_motion_deadlock_2 y
  on x.b = y.a
where
   x.a is null or exists (select random() from t_motion_deadlock_3 z where z.b < x.a + y.b);

select count(1)
from
  t_motion_deadlock_1 x left join t_motion_deadlock_2 y
  on x.b = y.a
where
   x.a is null or exists (select random() from t_motion_deadlock_3 z where z.b < x.a + y.b);

-- nestloop join
set enable_hashjoin = 0; set optimizer_enable_hashjoin = 0;
set enable_nestloop = 1; set optimizer_enable_nljoin = 1;
set enable_mergejoin = 0; set optimizer_enable_mergejoin = 0;

explain (costs off, verbose)
select count(1)
from
  t_motion_deadlock_1 x left join t_motion_deadlock_2 y
  on x.b = y.a
where
   x.a is null or exists (select random() from t_motion_deadlock_3 z where z.b < x.a + y.b);

select count(1)
from
  t_motion_deadlock_1 x left join t_motion_deadlock_2 y
  on x.b = y.a
where
   x.a is null or exists (select random() from t_motion_deadlock_3 z where z.b < x.a + y.b);

-- merge join is OK, but lets also put a case here
set enable_hashjoin = 0; set optimizer_enable_hashjoin = 0;
set enable_nestloop = 0; set optimizer_enable_nljoin = 0;
set enable_mergejoin = 1; set optimizer_enable_mergejoin = 1;

explain (costs off, verbose)
select count(1)
from
  t_motion_deadlock_1 x left join t_motion_deadlock_2 y
  on x.b = y.a
where
   x.a is null or exists (select random() from t_motion_deadlock_3 z where z.b < x.a + y.b);

select count(1)
from
  t_motion_deadlock_1 x left join t_motion_deadlock_2 y
  on x.b = y.a
where
   x.a is null or exists (select random() from t_motion_deadlock_3 z where z.b < x.a + y.b);

reset enable_hashjoin; reset optimizer_enable_hashjoin;
reset enable_nestloop; reset optimizer_enable_nljoin;
reset enable_mergejoin; reset optimizer_enable_mergejoin;

drop table t_motion_deadlock_1;
drop table t_motion_deadlock_2;
drop table t_motion_deadlock_3;

-- ==============================================
-- outer plan & target list
-- ==============================================
create table t_motion_deadlock_1(a int, b int);
create table t_motion_deadlock_2(a int, b int);
create table t_motion_deadlock_3(a int, b int);

insert into t_motion_deadlock_1 select i,i from generate_series(1, 30000)i;
delete from t_motion_deadlock_1 where gp_segment_id <> 1;
insert into t_motion_deadlock_2 select i,i from generate_series(1, 30)i;
insert into t_motion_deadlock_3 select i,i from generate_series(1, 10000)i;

-- hash join
explain (costs off, verbose)
select
  (select count(1) from t_motion_deadlock_3 z where z.a < x.a + y.b ) s
from t_motion_deadlock_1 x join t_motion_deadlock_2 y on x.b = y.a;

select
  (select count(1) from t_motion_deadlock_3 z where z.a < x.a + y.b ) s
from t_motion_deadlock_1 x join t_motion_deadlock_2 y on x.b = y.a;

-- nestloop join
set enable_hashjoin = 0; set optimizer_enable_hashjoin = 0;
set enable_nestloop = 1; set optimizer_enable_nljoin = 1;
set enable_mergejoin = 0; set optimizer_enable_mergejoin = 0;

explain (costs off, verbose)
select
  (select count(1) from t_motion_deadlock_3 z where z.a < x.a + y.b ) s
from t_motion_deadlock_1 x join t_motion_deadlock_2 y on x.b = y.a;

select
  (select count(1) from t_motion_deadlock_3 z where z.a < x.a + y.b ) s
from t_motion_deadlock_1 x join t_motion_deadlock_2 y on x.b = y.a;

-- merge join is OK, but lets also put a case here
set enable_hashjoin = 0; set optimizer_enable_hashjoin = 0;
set enable_nestloop = 0; set optimizer_enable_nljoin = 0;
set enable_mergejoin = 1; set optimizer_enable_mergejoin = 1;

explain (costs off, verbose)
select
  (select count(1) from t_motion_deadlock_3 z where z.a < x.a + y.b ) s
from t_motion_deadlock_1 x join t_motion_deadlock_2 y on x.b = y.a;

select
  (select count(1) from t_motion_deadlock_3 z where z.a < x.a + y.b ) s
from t_motion_deadlock_1 x join t_motion_deadlock_2 y on x.b = y.a;

reset enable_hashjoin; reset optimizer_enable_hashjoin;
reset enable_nestloop; reset optimizer_enable_nljoin;
reset enable_mergejoin; reset optimizer_enable_mergejoin;


-- The same deadlock-prone join under the vectorized executor: its region
-- wrap used to gang-deadlock the interconnect (the subplan's broadcast
-- readers and the input motion sender waiting on each other in a circle).
-- The vectorizer declines regions for subplan-carrying subtrees, so the
-- query must run row-wise and complete.
set gp_vectorized_execution = force;

select count(1)
from
  t_motion_deadlock_1 x join t_motion_deadlock_2 y
  on x.b = y.a and
     x.b + y.a > (select count(1) from t_motion_deadlock_3 z where z.b < x.a + y.b);

reset gp_vectorized_execution;

drop table t_motion_deadlock_1;
drop table t_motion_deadlock_2;
drop table t_motion_deadlock_3;

-- ==============================================
-- sender-side head-of-line hostage
-- ==============================================
-- join keys b in {1, 2} hash to only two of the three segments, so the
-- third join slice gets no probe rows and never consumes the subplan's
-- broadcast.  A sender whose receiver stalls that way must not freeze
-- its whole process: the stalled route's unacknowledged packet plus the
-- peers' unflushed accumulating buffers used to exhaust the per-process
-- send-buffer pool, starving the consuming slices and hanging the gang.
-- The interconnect_send_hol_wait fault point fires only in that
-- head-of-line hostage state, so arming it as an error turns any
-- regression of the courtesy flush into a fast failure instead of a hang.
create table t_motion_deadlock_1(a int, b int);
create table t_motion_deadlock_2(a int, b int);
create table t_motion_deadlock_3(a int, b int);

-- all rows on seg1, join keys spread over seg0 and seg1 only
insert into t_motion_deadlock_1 select i, (case when i % 2 = 0 then 1 else 2 end) from generate_series(1, 30000) i;
delete from t_motion_deadlock_1 where gp_segment_id <> 1;

-- distributed by the join key a: co-located with the redistributed probe
insert into t_motion_deadlock_2 select i, i from generate_series(1, 100000) i;

-- spread over all segments: the broadcast senders sit on all of them
insert into t_motion_deadlock_3 select i, i from generate_series(1, 10000) i;

select gp_inject_fault('interconnect_send_hol_wait', 'error', 2);
select gp_inject_fault('interconnect_send_hol_wait', 'error', 3);
select gp_inject_fault('interconnect_send_hol_wait', 'error', 4);

select count(1)
from
  t_motion_deadlock_1 x join t_motion_deadlock_2 y
  on x.b = y.a and
     x.b + y.a > (select count(1) from t_motion_deadlock_3 z
                  where z.b < x.a + y.b);

select gp_inject_fault('interconnect_send_hol_wait', 'reset', 2);
select gp_inject_fault('interconnect_send_hol_wait', 'reset', 3);
select gp_inject_fault('interconnect_send_hol_wait', 'reset', 4);

drop table t_motion_deadlock_1;
drop table t_motion_deadlock_2;
drop table t_motion_deadlock_3;

-- ==============================================
-- Test case for Github Issue 15719
-- SubPlan in Check Option of Upatable View
-- ==============================================
create table t1_15719(a int);
create table t2_15719(a int);
create table t3_15719(a int);

create view mv_15719 as
select a from t1_15719
where exists (select 1 from t2_15719 where t2_15719.a = t1_15719.a)
with check option;

insert into t1_15719 select generate_series(1, 30000);
delete from t1_15719 where gp_segment_id <> 2;

insert into t2_15719 select generate_series(1, 30000);
delete from t2_15719 where gp_segment_id <> 2;

explain (costs off, verbose) update mv_15719 set a = 6;
update mv_15719 set a = 6;

drop view mv_15719 cascade;

------------


reset gp_interconnect_queue_depth;
reset gp_interconnect_snd_queue_depth;
reset gp_autostats_mode;
reset disable_cost;
