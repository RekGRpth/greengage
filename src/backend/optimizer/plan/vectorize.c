/*-------------------------------------------------------------------------
 *
 * vectorize.c
 *	  Replace eligible segment-local plan regions with vectorized regions.
 *
 * The pass runs after either optimizer has produced a complete PlannedStmt.
 * The initial implementation covers simple AOCS scans in force mode.  Heap
 * and AO row scans use the same regions through a raw-slot batch reader.  The
 * cost-gated auto mode is enabled together with vectorized operators that
 * provide a benefit over row-at-a-time execution.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/table.h"
#include "access/tupdesc.h"
#include "cdb/cdbllize.h"
#include "cdb/cdbplan.h"
#include "cdb/cdbvars.h"
#include "cdb/memquota.h"
#include "utils/resgroup.h"
#include "utils/resource_manager.h"
#include "catalog/pg_am.h"
#include "executor/nodeVectorRegion.h"
#include "executor/nodeLimit.h"
#include "executor/nodeMaterial.h"
#include "executor/nodeMergejoin.h"
#include "executor/nodeNestloop.h"
#include "executor/nodeSort.h"
#include "executor/nodeUnique.h"
#include "executor/vectorAgg.h"
#include "executor/vectorExpr.h"
#include "executor/vectorHashJoin.h"
#include "executor/vectorWindowAgg.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/optimizer.h"
#include "optimizer/planner.h"
#include "optimizer/tlist.h"
#include "optimizer/walkers.h"
#include "catalog/pg_class.h"
#include "utils/catcache.h"
#include "catalog/pg_type_d.h"
#include "parser/parsetree.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"
#include "utils/syscache.h"
#include "utils/rel.h"

typedef struct VectorizeContext
{
	plan_tree_base_prefix base; /* must stay first: plan_tree_walker reads
								 * the context through this prefix */
	bool		has_cross_slice_share;
	PlannedStmt *stmt;
	int			slice;
	int			next_plan_node_id;
	int			wrapped;
	/*
	 * Set while descending an aggregate whose motion input was declined
	 * for missing fast group keys: the producer chain under that motion
	 * stays row-wise, or the batch wire would feed a row consumer through
	 * per-row decompose and tuple forming - costlier than the row
	 * executor end to end.
	 */
	bool		suppress_motion;
	/*
	 * Statement-wide count of hashed aggregates over a motion whose wide
	 * group keys have no fast group table (see gp_vectorized_wide_agg_motion_max).
	 * One such hop batches net-positive (its finalize is terminal, one
	 * batch-to-wire round trip); two or more in one statement measured
	 * 1.2-2x losses to the repeated round trips.
	 */
	int			wide_motion_aggs;
	/*
	 * Set while descending the producer arm of a same-slice share: the
	 * share's tuplestore feeds its consumers row-wise, so regions in the
	 * arm pay the batch-to-row conversion at every pull.  TPC-DS q47
	 * measured a 2x loss from exactly this tax; the arm stays row-wise.
	 */
	bool		suppress_capture;
	/*
	 * Set while the walk stays under a join the volume bar declined in
	 * force mode: capturing anything in the subtree - across motions
	 * alike - would feed the row join or the row motion senders through
	 * the region boundary per row, costlier than the plain row executor.
	 */
	bool		suppress_all;
} VectorizeContext;

static Node *vectorize_mutator(Node *node, VectorizeContext *ctx);

static bool
max_plan_node_id_walker(Node *node, VectorizeContext *ctx)
{
	if (node == NULL)
		return false;
	if (is_plan_node(node))
	{
		int			id = ((Plan *) node)->plan_node_id;

		if (id >= ctx->next_plan_node_id)
			ctx->next_plan_node_id = id + 1;
	}
	return plan_tree_walker(node, max_plan_node_id_walker, ctx, true);
}

/*
 * A cross-slice ShareInputScan synchronizes its producer and consumer
 * slices through the shared tuplestore: the producer's fill must run to
 * completion before the consumers can read.  When the producer is one
 * arm of a Sequence and another arm's subtree pulls a motion fed by the
 * consumer slice, the region machinery reorders those pulls - the join
 * region drains its motion input while the Sequence has not driven the
 * share producer - and the gang deadlocks: the producer slice waits for
 * the consumers' motion output while the consumers wait for the store.
 * Plans combining a cross-slice share with a Sequence (the shape whose
 * producer/consumer handshake the region pull order breaks) stay
 * row-wise.
 */
typedef struct
{
	plan_tree_base_prefix base; /* required prefix for plan_tree_walker */
	bool		has_cross_slice_share;
	bool		has_sequence;
} CrossSliceShareContext;

/*
 * Under a cross-slice share only motion-free, share-free subtrees may
 * vectorize: a region drains its motion input eagerly, which reorders
 * pulls across the share handshake the Sequence drives (the shape that
 * deadlocked sisc_mat_sort).  Share-free means no ShareInputScan; the
 * producer arm of the share itself carries none and stays eligible.
 *
 * The context must carry a plan_tree_base_prefix: plan_tree_walker
 * resolves SubPlan nodes through it.  Callers pass the prefix their
 * own walk received.
 */
static bool
plan_subtree_has_shareinput_walker(Node *node, void *context)
{
	if (node == NULL)
		return false;
	if (IsA(node, ShareInputScan))
		return true;
	return plan_tree_walker(node, plan_subtree_has_shareinput_walker, context, false);
}

/*
 * True when the subtree re-exports share data through a Motion: a
 * Motion whose own subtree reads a ShareInputScan.  Such a shape keeps
 * the row executor: the share consumer would drain the reader's
 * tuplestore through the motion's sender, the pull-order hazard behind
 * the sisc_mat_sort deadlock.  A share read that terminates inside the
 * subtree (a join probe or build leaf) carries no such edge and may
 * capture: the slice tree is acyclic, so the reader can only wait on
 * the writer's freeze, never on the writer's own work.
 */
static bool
plan_forwards_share_walker(Node *node, void *context)
{
	if (node == NULL)
		return false;
	if (IsA(node, Motion))
	{
		Plan	   *child = ((Plan *) node)->lefttree;

		/*
		 * The child walk needs the caller's plan_tree_base_prefix: the
		 * walker framework resolves every SubPlan it meets through it,
		 * and a NULL context asserts in plan_tree_walker on the first
		 * SubPlan expression (an ORCA CTE plan carries SubPlans next
		 * to its share motions).
		 */
		if (child != NULL &&
			plan_subtree_has_shareinput_walker((Node *) child, context))
			return true;
	}
	return plan_tree_walker(node, plan_forwards_share_walker, context, false);
}

static bool
plan_subtree_forwards_share(VectorizeContext *ctx, Node *node)
{
	return plan_forwards_share_walker(node, &ctx->base);
}

static bool
plan_subtree_has_cross_slice_share_walker(Node *node, void *context)
{
	if (node == NULL)
		return false;
	if (IsA(node, ShareInputScan) && ((ShareInputScan *) node)->cross_slice)
		return true;
	if (plan_tree_walker(node, plan_subtree_has_cross_slice_share_walker,
							 context, false))
		return true;
	return false;
}

static bool
plan_subtree_has_cross_slice_share(VectorizeContext *ctx, Node *node)
{
	return plan_subtree_has_cross_slice_share_walker(node, &ctx->base);
}

static bool
plan_has_cross_slice_share_walker(Node *node, void *context)
{
	CrossSliceShareContext *ctx = (CrossSliceShareContext *) context;

	if (node == NULL)
		return false;
	if (IsA(node, ShareInputScan) && ((ShareInputScan *) node)->cross_slice)
		ctx->has_cross_slice_share = true;
	if (IsA(node, Sequence))
		ctx->has_sequence = true;
	if (ctx->has_cross_slice_share)
		return true;
	return plan_tree_walker(node, plan_has_cross_slice_share_walker,
							context, true);
}

static bool
stmt_slice_runs_on_segments(PlannedStmt *stmt, int slice)
{
	PlanSlice  *planslice;

	if (stmt->numSlices <= 0 || slice < 0 || slice >= stmt->numSlices)
		return false;
	planslice = &stmt->slices[slice];
	return planslice->gangType == GANGTYPE_PRIMARY_READER ||
		planslice->gangType == GANGTYPE_PRIMARY_WRITER ||
		planslice->gangType == GANGTYPE_SINGLETON_READER;
}

static bool
slice_runs_on_segments(VectorizeContext *ctx)
{
	return stmt_slice_runs_on_segments(ctx->stmt, ctx->slice);
}

/*
 * Count the wide-key hashed aggregates sitting directly on a motion of a
 * segment slice.  A single one batched net-positive in every shape the
 * re-measure caught; the losses all carried two or more of these hops
 * (query04/query11/query67), where every extra hop is another batch-to-wire
 * round trip between row-shaped group tables.
 */
typedef struct WideAggCountContext
{
	plan_tree_base_prefix base; /* required prefix for plan_tree_walker */
	PlannedStmt *stmt;
	int			slice;
	int			count;
} WideAggCountContext;

static bool
count_wide_agg_over_motion_walker(Node *node, void *context)
{
	WideAggCountContext *cctx = (WideAggCountContext *) context;

	if (node == NULL)
		return false;
	if (IsA(node, Motion))
	{
		int			saved_slice = cctx->slice;
		bool		result;

		cctx->slice = ((Motion *) node)->motionID;
		result = plan_tree_walker(node, count_wide_agg_over_motion_walker, cctx, true);
		cctx->slice = saved_slice;
		return result;
	}
	if (IsA(node, Agg) && ((Agg *) node)->aggstrategy == AGG_HASHED &&
		outerPlan(node) != NULL && IsA(outerPlan(node), Motion) &&
		VectorAggWideGroupKeys((Agg *) node) &&
		stmt_slice_runs_on_segments(cctx->stmt, cctx->slice))
		cctx->count++;
	return plan_tree_walker(node, count_wide_agg_over_motion_walker, cctx, true);
}

/*
 * A Motion probe leaf maps its output columns into batch columns
 * positionally, so its targetlist must be a plain Var projection.
 */
static bool
motion_probe_tlist_is_simple(Plan *motion)
{
	ListCell   *lc;

	foreach(lc, motion->targetlist)
	{
		TargetEntry *te = lfirst_node(TargetEntry, lc);

		if (te->resjunk || !IsA(te->expr, Var))
			return false;
	}
	return true;
}

static bool
is_simple_scan(VectorizeContext *ctx, SeqScan *scan)
{
	RangeTblEntry *rte;
	ListCell   *lc;
	VectorExprVarMap vars = {scan->scanrelid, NULL, 0};
	vars.allow_correlated = true;

	if (scan->scanrelid <= 0 ||
		scan->plan.lefttree != NULL || scan->plan.righttree != NULL)
		return false;

	rte = rt_fetch(scan->scanrelid, ctx->stmt->rtable);
	if (rte->rtekind != RTE_RELATION)
		return false;
	if (!VectorExprIsSupported((Expr *) scan->plan.qual, &vars))
		return false;

	foreach(lc, scan->plan.targetlist)
	{
		TargetEntry *te = (TargetEntry *) lfirst(lc);
		Var		   *var;

		if (te->resjunk || !IsA(te->expr, Var))
			return false;
		var = (Var *) te->expr;
		if (var->varno != scan->scanrelid || var->varattno <= 0 ||
			var->varlevelsup != 0)
			return false;
	}
	return true;
}

/*
 * A static Append can share one batch layout when every child has the same
 * physical tuple descriptor and the same simple targetlist.  Runtime pruning,
 * parallel workers and more general input mappings stay with the row executor.
 */
typedef struct AppendQualVarsContext
{
	Index		scanrelid;
	Bitmapset  *attrs;
} AppendQualVarsContext;

static bool
append_qual_subplan_vars_walker(Node *node, void *context)
{
	AppendQualVarsContext *ctx = (AppendQualVarsContext *) context;

	if (node == NULL)
		return false;
	if (IsA(node, SubPlan))
	{
		SubPlan    *sp = (SubPlan *) node;

		/* pull_varattnos deliberately does not descend into SubPlan args,
		 * but those outer Vars also need a column in the shared batch. */
		pull_varattnos((Node *) sp->args, ctx->scanrelid, &ctx->attrs);
	}
	return expression_tree_walker(node, append_qual_subplan_vars_walker, context);
}

static bool
is_simple_append(VectorizeContext *ctx, Append *append)
{
	SeqScan	   *first = NULL;
	ListCell   *lc;
	bool		supported = false;

	if (append->appendplans == NIL || append->plan.parallel_aware)
		return false;

	foreach(lc, append->appendplans)
	{
		SeqScan	   *scan;
		ListCell   *scanlc;

		if (!IsA(lfirst(lc), SeqScan))
			goto done;
		scan = (SeqScan *) lfirst(lc);
		if (!is_simple_scan(ctx, scan))
			goto done;


		if (first == NULL)
		{
			ListCell   *rootlc;

			first = scan;
			if (list_length(append->plan.targetlist) !=
				list_length(scan->plan.targetlist))
				goto done;
			forboth(rootlc, append->plan.targetlist,
					scanlc, scan->plan.targetlist)
			{
				TargetEntry *rootte = (TargetEntry *) lfirst(rootlc);
				TargetEntry *scante = (TargetEntry *) lfirst(scanlc);
				Var		   *var;

				if (rootte->resjunk || !IsA(rootte->expr, Var))
					goto done;
				var = (Var *) rootte->expr;
				if (var->varattno != rootte->resno || var->varlevelsup != 0 ||
					exprType((Node *) rootte->expr) != exprType((Node *) scante->expr) ||
					exprTypmod((Node *) rootte->expr) != exprTypmod((Node *) scante->expr))
					goto done;
			}
		}
		else
		{
			ListCell   *firstlc;
			bool		same = true;

			if (list_length(first->plan.targetlist) != list_length(scan->plan.targetlist))
				goto done;
			forboth(firstlc, first->plan.targetlist,
					scanlc, scan->plan.targetlist)
			{
				TargetEntry *firstte = (TargetEntry *) lfirst(firstlc);
				TargetEntry *scante = (TargetEntry *) lfirst(scanlc);

				/*
				 * The child may number its columns differently than the first
				 * one (UNION ALL over independently created relations); the
				 * executor remaps such a child onto the first one's batch
				 * layout, provided every attribute its qual references is one
				 * the targetlist maps.
				 */
				if (exprType((Node *) firstte->expr) != exprType((Node *) scante->expr) ||
					exprTypmod((Node *) firstte->expr) != exprTypmod((Node *) scante->expr))
					goto done;
				if (!IsA(firstte->expr, Var) || !IsA(scante->expr, Var) ||
					((Var *) firstte->expr)->varattno !=
					((Var *) scante->expr)->varattno)
					same = false;
			}
			if (!same)
			{
				/*
				 * The executor re-columns a divergent child through a
				 * per-attribute remap keyed by Var attnos.  A non-Var entry
				 * cannot be remapped at all, and a duplicate Var on either
				 * side (a "select a, a" branch) would map two output
				 * positions onto one batch column.  Keep such appends with
				 * the row executor.
				 */
				int			n = list_length(first->plan.targetlist);
				AttrNumber *fattnos;
				AttrNumber *cattnos;
				int			k = 0;
				int			j;
				bool		dup = false;

				fattnos = palloc(sizeof(AttrNumber) * Max(n, 1));
				cattnos = palloc(sizeof(AttrNumber) * Max(n, 1));
				forboth(firstlc, first->plan.targetlist,
						scanlc, scan->plan.targetlist)
				{
					TargetEntry *firstte = (TargetEntry *) lfirst(firstlc);
					TargetEntry *scante = (TargetEntry *) lfirst(scanlc);

					if (!IsA(firstte->expr, Var) || !IsA(scante->expr, Var))
					{
						dup = true;
						break;
					}
					fattnos[k] = ((Var *) firstte->expr)->varattno;
					cattnos[k] = ((Var *) scante->expr)->varattno;
					k++;
				}
				for (k = 0; k < n && !dup; k++)
					for (j = k + 1; j < n; j++)
						if (fattnos[k] == fattnos[j] || cattnos[k] == cattnos[j])
						{
							dup = true;
							break;
						}
				pfree(fattnos);
				pfree(cattnos);
				if (dup)
					goto done;
			}
			if (scan->plan.qual != NIL)
			{
					Bitmapset *mapped = NULL;
					Bitmapset *qattrs = NULL;
					AppendQualVarsContext subctx;
					int		attno;
					bool		covered = true;

					{
						ListCell   *map1lc,
								   *map2lc;

						forboth(map1lc, first->plan.targetlist,
								  map2lc, scan->plan.targetlist)
							mapped = bms_add_member(mapped,
									((Var *) ((TargetEntry *) lfirst(map2lc))->expr)->varattno -
									FirstLowInvalidHeapAttributeNumber);
					}
					pull_varattnos((Node *) scan->plan.qual, scan->scanrelid, &qattrs);
					subctx.scanrelid = scan->scanrelid;
					subctx.attrs = qattrs;
					append_qual_subplan_vars_walker((Node *) scan->plan.qual, &subctx);
					qattrs = subctx.attrs;
					while ((attno = bms_first_member(qattrs)) > 0)
					{
						attno += FirstLowInvalidHeapAttributeNumber;
						if (!bms_is_member(attno - FirstLowInvalidHeapAttributeNumber, mapped))
						{
							covered = false;
							break;
						}
					}
					bms_free(mapped);
					bms_free(qattrs);
					if (!covered)
						goto done;
			}
		}
	}
	supported = true;

done:
	return supported;
}

/*
 * A scan that a region may wrap as its own root: like is_simple_scan,
 * but the targetlist may also carry projection expressions (ORCA keeps them
 * in the scan's targetlist) and junk entries (sort keys of an ORDER BY
 * above the region).
 */
static bool
is_projection_scan(VectorizeContext *ctx, SeqScan *scan)
{
	RangeTblEntry *rte;
	ListCell   *lc;
	VectorExprVarMap vars = {scan->scanrelid, NULL, 0};
	vars.allow_correlated = true;

	if (scan->scanrelid <= 0 ||
		scan->plan.lefttree != NULL || scan->plan.righttree != NULL)
		return false;

	rte = rt_fetch(scan->scanrelid, ctx->stmt->rtable);
	if (rte->rtekind != RTE_RELATION)
		return false;
	if (!VectorExprIsSupported((Expr *) scan->plan.qual, &vars))
		return false;

	foreach(lc, scan->plan.targetlist)
	{
		TargetEntry *te = (TargetEntry *) lfirst(lc);

		if (!VectorExprIsSupported(te->expr, &vars))
			return false;
	}
	return true;
}

static const char *
plan_node_name(Plan *plan)
{
	switch (nodeTag(plan))
	{
		case T_Agg: return "Agg";
		case T_HashJoin: return "HashJoin";
		case T_Sort: return "Sort";
		case T_Limit: return "Limit";
		case T_Unique: return "Unique";
		case T_MergeJoin: return "MergeJoin";
		case T_NestLoop: return "NestLoop";
		case T_Material: return "Material";
		case T_SeqScan: return "SeqScan";
		case T_AssertOp: return "AssertOp";
		case T_Result: return "Result";
		case T_CustomScan: return "CustomScan";
		case T_Append: return "Append";
		case T_Motion: return "Motion";
		case T_DynamicSeqScan: return "DynamicSeqScan";
		default: return "plan node";
	}
}

static void
decision(VectorizeContext *ctx, Plan *plan, const char *reason)
{
	if (!gp_vectorized_explain_decisions)
		return;
	elog(DEBUG1, "vectorized execution: %s (plan node %d): %s",
		 plan_node_name(plan), plan->plan_node_id, reason);
}

static double
input_rows(Plan *plan)
{
	if (IsA(plan, Agg))
		return outerPlan(plan)->plan_rows;
	if (IsA(plan, HashJoin))
		return outerPlan(plan)->plan_rows + innerPlan(plan)->plan_rows;
	return plan->plan_rows;
}

/*
 * True when the join and its probe chain capture as a region: the
 * aggregate gate then regionalizes this input before it wraps the
 * aggregate, and the join hands its output batches straight to the
 * aggregate's batch input.
 */
static bool
hash_join_chain_regionable(VectorizeContext *ctx, HashJoin *hj)
{
	Plan	   *probe = outerPlan(hj);

	if (VectorHashJoinPlanDeclineReason(hj) != NULL)
		return false;
	while (IsA(probe, HashJoin))
	{
		if (VectorHashJoinPlanDeclineReason((HashJoin *) probe) != NULL)
			return false;
		probe = outerPlan(probe);
	}
	if (IsA(probe, SeqScan))
		return is_simple_scan(ctx, (SeqScan *) probe);
	if (IsA(probe, Motion))
		return motion_probe_tlist_is_simple(probe);
	if (IsA(probe, CustomScan) || IsA(probe, Result) ||
		IsA(probe, ShareInputScan))
		return true;
	return false;
}

static double
conversion_cost(VectorizeContext *ctx, Plan *plan)
{
	double		cost = 0;

	/*
	 * The row-to-batch adapter converts every value crossing its boundary.
	 * A scan region has no boundary to cross: it fills its own batches, and
	 * measured batch reads beat row scans on by-value data.
	 */
	if (IsA(plan, Agg) && !IsA(outerPlan(plan), SeqScan))
	{
		Plan	   *input = outerPlan(plan);

		/*
		 * The aggregate gate regionalizes its input before it wraps the
		 * aggregate: a regionable join chain hands its output batches
		 * straight to the aggregate's batch input, and a share reader
		 * feeds as a batch leaf.  The adapter never sees those input
		 * rows, so there is nothing to convert.
		 */
		if (IsA(input, ShareInputScan) || IsA(input, CustomScan) ||
			(IsA(input, HashJoin) &&
			 hash_join_chain_regionable(ctx, (HashJoin *) input)))
			return cost;
		cost += input_rows(plan) * list_length(input->targetlist) *
			(17.0 / 15000.0);
	}
	return cost;
}

static double
workset_kb(Plan *plan)
{
	if (IsA(plan, Agg) && ((Agg *) plan)->aggstrategy == AGG_HASHED)
	{
		Agg		   *agg = (Agg *) plan;
		double		bytes = Max(agg->numGroups, 1) *
			(outerPlan(agg)->plan_width +
			 list_length(agg->plan.targetlist) * sizeof(AggStatePerGroupData));

		return bytes * 2.0 / 1024.0;
	}
	if (IsA(plan, HashJoin))
	{
		Plan	   *inner = outerPlan(innerPlan(plan));

		return inner->plan_rows * inner->plan_width * 2.0 / 1024.0;
	}
	return 0;
}

static uint64
memory_quota_kb(Plan *plan)
{
	if (IsA(plan, HashJoin))
		return innerPlan(plan)->operatorMemKB;
	if (IsA(plan, Unique) || IsA(plan, MergeJoin))
		return outerPlan(plan)->operatorMemKB;
	return plan->operatorMemKB;
}

/*
 * A SubPlan in a covered subtree owns a plan slice of its own (a correlated
 * count's broadcast input, for example).  The region evaluates such a
 * subplan between its input motions, and with a shallow interconnect queue
 * the subplan's motion readers and the region's input motion senders can
 * wait on each other in a circle the row executor's per-row pacing avoids.
 * Subtree candidates carrying one stay row-wise.
 */
typedef struct
{
	bool		has_subplan;	/* a SubPlan expression in the subtree */
	int			motion_count;	/* Motion plan nodes in the subtree */
} RegionSubplanContext;

/*
 * SubPlan expressions are visited as nodes, but their plan trees are not
 * descended into: a Motion found anywhere else in the region subtree is
 * one the region's own execution interleaves with the subplan reads.
 */
static bool
region_subplan_walk_expr(Node *node, RegionSubplanContext *ctx)
{
	if (node == NULL)
		return false;
	elog(DEBUG1, "walk_expr: %d", (int) nodeTag(node));
	if (IsA(node, SubPlan))
	{
		ctx->has_subplan = true;
		return true;
	}
	return expression_tree_walker(node, region_subplan_walk_expr, ctx);
}

static void
region_subplan_walk_expr_list(List *exprs, RegionSubplanContext *ctx)
{
	ListCell   *lc;

	foreach(lc, exprs)
		region_subplan_walk_expr((Node *) lfirst(lc), ctx);
}

/*
 * Motion nodes mark the region's inter-slice inputs: the gang-deadlock
 * combination needs one of those PLUS a SubPlan (whose own slice's
 * broadcast the region reads between input pulls), so both are collected
 * over the whole subtree - an early exit would miss the second marker.
 */
static void
region_subplan_walk_plan(Plan *plan, RegionSubplanContext *ctx)
{
	if (plan == NULL)
		return;

	elog(DEBUG1, "walk_plan: %s initPlan=%d qual=%d left=%d right=%d custom=%d",
		 plan_node_name(plan),
		 plan->initPlan != NIL, plan->qual != NIL,
		 plan->lefttree != NULL, plan->righttree != NULL,
		 IsA(plan, CustomScan));

	if (IsA(plan, Motion))
	{
		ctx->motion_count++;
		return;
	}

	if (IsA(plan, CustomScan))
	{
		ListCell   *lc;

		foreach(lc, ((CustomScan *) plan)->custom_plans)
			region_subplan_walk_plan((Plan *) lfirst(lc), ctx);
		return;
	}

	if (plan->initPlan != NIL)
		region_subplan_walk_expr_list(plan->initPlan, ctx);
	if (plan->qual != NIL)
		region_subplan_walk_expr_list(plan->qual, ctx);
	if (plan->targetlist != NIL)
		region_subplan_walk_expr_list(plan->targetlist, ctx);

	/*
	 * JOIN/ON conditions live in Join->joinqual, not plan.qual: a
	 * correlated SubPlan in the join filter of a planner-made join is
	 * invisible to the plan.qual walk above (the ORCA translator puts
	 * the same filter into plan.qual, which is why only planner shapes
	 * slipped through).
	 */
	if (IsA(plan, HashJoin) || IsA(plan, NestLoop) || IsA(plan, MergeJoin))
		region_subplan_walk_expr_list(((Join *) plan)->joinqual, ctx);

	region_subplan_walk_plan(plan->lefttree, ctx);
	region_subplan_walk_plan(plan->righttree, ctx);
}

/*
 * The gang-deadlock combination: a SubPlan the region evaluates between
 * its input motions, plus those input motions themselves.  Either alone
 * is safe.
 */
static bool
region_subtree_has_subplan_and_motion(Plan *plan)
{
	RegionSubplanContext ctx = {false, 0};

	region_subplan_walk_plan(plan, &ctx);
	return ctx.has_subplan && ctx.motion_count >= 1;
}

/*
 * The read volume of a region candidate.  A filtered scan still reads
 * the whole table - the filter runs per row - so a candidate whose
 * input chain bottoms at a direct scan gates on that relation's
 * estimated size, not on the filtered estimate (vec_iso's id % 2 = 0
 * predicate estimated 7 rows over a 20000-row table and the plain bar
 * stripped the region the AOCS fault tests pin).  Joins, subplans and
 * other volume-opaque inputs keep the estimate, which is correct at
 * their boundary (query66's 2.3K-input branch regions).  Returns -1
 * when no direct scan leaf exists.
 */
static double
scan_leaf_volume(List *rtable, Plan *plan)
{
	Plan	   *probe = plan;

	while (probe != NULL)
	{
		if (IsA(probe, SeqScan))
		{
			Scan       *scan = (Scan *) probe;
			RangeTblEntry *rte = rt_fetch(scan->scanrelid, rtable);
			HeapTuple	tuple;
			Form_pg_class classForm;
			double		reltuples;

			if (rte == NULL || rte->rtekind != RTE_RELATION)
				return -1;
			tuple = SearchSysCache1(RELOID, ObjectIdGetDatum(rte->relid));
			if (!HeapTupleIsValid(tuple))
				return -1;
			classForm = (Form_pg_class) GETSTRUCT(tuple);
			reltuples = classForm->reltuples;
			ReleaseSysCache(tuple);
			if (reltuples < 0)
				return -1;
			return reltuples;
		}
		if (IsA(probe, Sort) || IsA(probe, Limit) || IsA(probe, Result) ||
			IsA(probe, Material) || IsA(probe, Motion) || IsA(probe, Agg))
			probe = outerPlan(probe);
		else
			return -1;
	}
	return -1;
}

/*
 * The planner-mode force join capture gate.  The region machinery taxes
 * every row flowing through it (the 12-16 profile measured ~1 microsecond
 * per row in the region scan driver and the vector hash build each, against
 * a 66 ns/row scan fill), so a capture pays by its input traffic while the
 * vector win scales with the join's output work.  The measured classes:
 * tiny inputs lose outright (query74's 161/187/471-row joins, 1.12-1.41x),
 * extreme-selectivity inputs lose (query24's 0.02-0.08% ratio joins,
 * 2.37x, mostly empty pipelines), mid-selectivity inputs win (query60's
 * 0.79-1.97% ratio joins, 0.64x) and the huge classic-volume joins stay
 * net-positive.  A join captures under planner force when its estimated
 * input clears a low absolute floor AND its estimated selectivity clears
 * a loss band; the classic fifty-times bar above it keeps capturing as
 * before.  min_rows=0 releases every capture (the pin machine sections).
 */
static bool
force_join_below_bar(HashJoin *node, const char **why)
{
	double		input = input_rows((Plan *) node);
	double		selectivity;

	if (input >= (double) gp_vectorized_min_rows *
		gp_vectorized_join_bar_scale)
		return false;
	if (input < (double) gp_vectorized_force_join_floor)
	{
		*why = psprintf("the join region input is below the join volume "
						"floor (%.0f < %d)", input,
						gp_vectorized_force_join_floor);
		return true;
	}
	selectivity = input > 0
		? ((double) node->join.plan.plan_rows) / input
		: 0;
	if (selectivity < gp_vectorized_force_join_selectivity)
	{
		*why = psprintf("the join region selectivity is inside the loss "
						"band (%.4f < %.4f at %.0f input rows)",
						selectivity, gp_vectorized_force_join_selectivity,
						input);
		return true;
	}
	return false;
}

static bool
auto_allowed(VectorizeContext *ctx, Plan *plan)
{
	double		pg_cost;
	double		vector_cost;
	double		quota;

	elog(DEBUG1, "VBG %s suppress=%d", plan_node_name(plan), ctx->suppress_all);
	if (ctx->suppress_all)
		return false;

	if (region_subtree_has_subplan_and_motion(plan))
	{
		decision(ctx, plan, "the subtree carries a SubPlan whose motion "
				 "can gang-deadlock the region");
		return false;
	}

	/*
	 * A join region's vector win scales with its join volume; the small
	 * joins' regions pay their region-to-row output boundary more than
	 * the vector hash join saves.  Auto keeps the classic fifty-times
	 * bar for every mode; planner force takes the two-part gate above
	 * (before the force early return, so a force capture that passed
	 * the gate cannot be declined again here).
	 */
	if (IsA(plan, HashJoin))
	{
		bool		below;
		const char *why = NULL;

		if (gp_vectorized_execution == GP_VECTORIZED_EXECUTION_FORCE &&
			!optimizer)
			below = force_join_below_bar((HashJoin *) plan, &why);
		else
			below = input_rows(plan) < (double) gp_vectorized_min_rows *
				gp_vectorized_join_bar_scale;
		if (below)
		{
			decision(ctx, plan, why != NULL ? why
					 : psprintf("the join region input is below the "
								"join volume bar (%.0f < %.0f)",
								input_rows(plan),
								(double) gp_vectorized_min_rows *
								gp_vectorized_join_bar_scale));
			return false;
		}
	}

	/*
	 * The plain volume bar gates every non-join candidate in both modes:
	 * the region machinery's cost is fixed per statement (per subplan
	 * invocation for a subplan region), and an input below the bar never
	 * amortizes it.  query41's 6.1K-input subplan regions measured +15%
	 * on the statement; query66's branch aggregate regions carried 2.3K
	 * estimates and cost 13-20%.  The hash join takes its own two-part
	 * gate above.  min_rows=0 releases every capture - the pin machine
	 * sections rely on that.
	 */
	if (!IsA(plan, HashJoin))
	{
		double		volume = input_rows(plan);
		double		leaf = scan_leaf_volume(ctx->stmt->rtable, plan);

		if (leaf >= 0 && leaf > volume)
			volume = leaf;

		if (volume < (double) gp_vectorized_min_rows)
		{
			decision(ctx, plan, psprintf("estimated input rows are below "
										 "gp_vectorized_min_rows (%.0f < %d)",
										 volume, gp_vectorized_min_rows));
			return false;
		}
	}

	if (gp_vectorized_execution == GP_VECTORIZED_EXECUTION_FORCE)
		return true;
	/*
	 * A bare scan is worth wrapping under auto only when its targetlist
	 * carries projection expressions: the batch scan alone beats the row
	 * scan on pass-by-value data, but the planner already delivers plain
	 * columns row-wise just as fast as we can materialize them, while a
	 * projection evaluates once per batch instead of once per row.
	 */
	if (IsA(plan, SeqScan))
	{
		ListCell   *lc;
		bool		has_projection = false;

		foreach(lc, plan->targetlist)
		{
			TargetEntry *te = (TargetEntry *) lfirst(lc);

			if (!IsA(te->expr, Var))
			{
				has_projection = true;
				break;
			}
		}
		/*
		 * A plain scan wraps under the same row-volume bar as every
		 * other node: measured batch reads beat row scans on by-value
		 * data, and the by-ref fill hazard is the fill adapter's
		 * (fill_rows grows while the batch payload stays under the
		 * varlena cap), not the scan's.  Tiny scans keep the row
		 * executor.
		 */
		if (!has_projection && plan->plan_rows < (double) gp_vectorized_min_rows)
		{
			decision(ctx, plan, "auto mode does not wrap a plain scan below min_rows");
			return false;
		}
	}
	else if (!IsA(plan, Agg) && !IsA(plan, HashJoin) && !IsA(plan, WindowAgg))
	{
		decision(ctx, plan, "auto mode does not wrap this node");
		return false;
	}
	/*
	 * The join volume bar lives above the force early return: it gates
	 * both modes.
	 */
	if (input_rows(plan) < (double) gp_vectorized_min_rows)
	{
		decision(ctx, plan, psprintf("estimated input rows are below "
									 "gp_vectorized_min_rows (%.0f < %d)",
									 input_rows(plan), gp_vectorized_min_rows));
		return false;
	}
	quota = memory_quota_kb(plan);
	if (quota > 0 && workset_kb(plan) > quota)
	{
		decision(ctx, plan, "the estimated working set exceeds the operator memory quota");
		return false;
	}

	pg_cost = plan->total_cost;
	vector_cost = pg_cost * gp_vectorized_cost_op_factor + conversion_cost(ctx, plan);
	if (vector_cost * (1.0 + gp_vectorized_cost_margin) >= pg_cost)
	{
		decision(ctx, plan, "the cost gate prefers the standard executor");
		return false;
	}
	decision(ctx, plan, "vector region accepted by the cost gate");
	return true;
}

typedef struct DisplayCtx
{
	Plan	   *child;
	List	   *rtable;
	int			rteidx;
	List	  **colnames;
	List	  **coltypes;
	List	  **coltypmods;
	List	  **colcollations;
} DisplayCtx;

static Node *
display_var_mutator(Node *node, void *context)
{
	DisplayCtx *dctx = (DisplayCtx *) context;
	Var		   *var = (Var *) node;
	Var		   *nv;
	char	   *name = NULL;
	int			attno;

	if (node == NULL)
		return NULL;
	if (IsA(node, Var))
	{
		if (var->varno == OUTER_VAR && dctx->child != NULL &&
			var->varattno >= 1 && var->varattno <= list_length(dctx->child->targetlist))
		{
			TargetEntry *te = list_nth(dctx->child->targetlist, var->varattno - 1);

			if (te->resname)
				name = pstrdup(te->resname);
			else if (IsA(te->expr, Var))
			{
				Var		   *cv = (Var *) te->expr;

				if (cv->varno > 0 && cv->varno <= list_length(dctx->rtable) &&
					cv->varattno > 0)
				{
					RangeTblEntry *rte = rt_fetch(cv->varno, dctx->rtable);

					if (rte->rtekind == RTE_RELATION)
						name = get_attname(rte->relid, cv->varattno, true);
					else if (rte->eref && cv->varattno <= list_length(rte->eref->colnames))
						name = pstrdup(strVal(list_nth(rte->eref->colnames, cv->varattno - 1)));
				}
			}
		}
		if (name == NULL)
			name = psprintf("in%d", var->varattno);
		*dctx->colnames = lappend(*dctx->colnames, makeString(name));
		*dctx->coltypes = lappend_oid(*dctx->coltypes, var->vartype);
		*dctx->coltypmods = lappend_int(*dctx->coltypmods, var->vartypmod);
		*dctx->colcollations = lappend_oid(*dctx->colcollations, var->varcollid);
		attno = list_length(*dctx->colnames);
		nv = makeVar(dctx->rteidx, attno, var->vartype, var->vartypmod,
					 var->varcollid, 0);
		return (Node *) nv;
	}
	return expression_tree_mutator(node, display_var_mutator, context);
}

/* Find an aggregate output through pass-through Vars, not a final phase. */
static Aggref *
find_output_aggref(Plan *plan, int attno, Plan **child)
{
	int			depth;

	for (depth = 0; plan != NULL && depth < 8; depth++)
	{
		TargetEntry *te;
		Node	   *expr;

		if (attno < 1 || attno > list_length(plan->targetlist))
			return NULL;
		te = (TargetEntry *) list_nth(plan->targetlist, attno - 1);
		expr = (Node *) te->expr;
		if (IsA(expr, Aggref))
		{
			Aggref	   *agg = (Aggref *) expr;

			if (agg->aggsplit == AGGSPLIT_FINAL_DESERIAL || !IsA(plan, Agg))
				return NULL;
			*child = plan->lefttree;
			return agg;
		}
		if (!IsA(expr, Var) || ((Var *) expr)->varno != OUTER_VAR)
			return NULL;
		attno = ((Var *) expr)->varattno;
		plan = plan->lefttree;
	}
	return NULL;
}

/*
 * An aggregate is memory-intensive when it computes an ordered aggregate
 * (IsAggMemoryIntensive in memquota.c); the same condition re-checked for
 * the wrapper so a vectorized region keeps the replaced node's class.
 */
static bool
vectorize_ordered_agg_walker(Node *node, void *context)
{
	if (node == NULL)
		return false;
	if (IsA(node, Aggref))
	{
		Aggref	   *aggref = (Aggref *) node;

		if (aggref->aggorder || aggref->aggdistinct)
			return true;
	}
	return expression_tree_walker(node, vectorize_ordered_agg_walker, context);
}

static bool
vectorize_has_ordered_aggs(Node *node)
{
	return vectorize_ordered_agg_walker(node, NULL);
}

/*
 * Build a scan-only region.  The original SeqScan remains a custom child so
 * executor initialization keeps its relation lock and EXPLAIN shows the leaf.
 */
static Plan *
make_region(VectorizeContext *ctx, Plan *root)
{
	List	   *tlist = root->targetlist;
	List	   *colnames = NIL;
	List	   *coltypes = NIL;
	List	   *coltypmods = NIL;
	List	   *colcollations = NIL;
	List	   *scan_tlist = NIL;
	List	   *out_tlist = NIL;
	RangeTblEntry *rte;
	CustomScan *cs;
	ListCell   *lc;
	int			rteidx = list_length(ctx->stmt->rtable) + 1;
	int			k = 1;

	foreach(lc, tlist)
	{
		TargetEntry *te = (TargetEntry *) lfirst(lc);
		Node	   *expr = (Node *) te->expr;
		char	   *name = te->resname ? pstrdup(te->resname) : psprintf("c%d", k);
		Var		   *scanvar = makeVar(rteidx, k, exprType(expr), exprTypmod(expr),
									exprCollation(expr), 0);
		Var		   *outvar = makeVar(INDEX_VAR, k, exprType(expr), exprTypmod(expr),
								   exprCollation(expr), 0);
		Expr	   *scanexpr = (Expr *) scanvar;

		{
			Plan	   *child = NULL;
			Aggref	   *agg = find_output_aggref(root, k, &child);

			if (agg != NULL)
			{
				DisplayCtx	dctx;

				dctx.child = child;
				dctx.rtable = ctx->stmt->rtable;
				dctx.rteidx = rteidx;
				dctx.colnames = &colnames;
				dctx.coltypes = &coltypes;
				dctx.coltypmods = &coltypmods;
				dctx.colcollations = &colcollations;
				scanexpr = (Expr *) display_var_mutator((Node *) copyObject(agg), &dctx);
			}
		}

		colnames = lappend(colnames, makeString(name));
		coltypes = lappend_oid(coltypes, exprType(expr));
		coltypmods = lappend_int(coltypmods, exprTypmod(expr));
		colcollations = lappend_oid(colcollations, exprCollation(expr));
		scan_tlist = lappend(scan_tlist,
							 makeTargetEntry(scanexpr, k, name, te->resjunk));
		{
			TargetEntry *out_te =
				makeTargetEntry((Expr *) outvar, k, name, te->resjunk);

			/*
			 * A parent that matches its child's output by sortgroupref
			 * (TupleSplit of a multi-stage distinct aggregate does) must
			 * still find the entry after the wrap.
			 */
			out_te->ressortgroupref = te->ressortgroupref;
			out_tlist = lappend(out_tlist, out_te);
		}
		k++;
	}

	rte = makeNode(RangeTblEntry);
	rte->rtekind = RTE_NAMEDTUPLESTORE;
	rte->enrname = "vector_region";
	rte->enrtuples = root->plan_rows > (double) INT_MAX ?
		INT_MAX : (int) root->plan_rows;
	rte->eref = makeAlias("vector_region", colnames);
	rte->coltypes = coltypes;
	rte->coltypmods = coltypmods;
	rte->colcollations = colcollations;
	rte->inFromCl = false;
	rte->lateral = false;
	rte->inh = false;
	rte->requiredPerms = 0;
	ctx->stmt->rtable = lappend(ctx->stmt->rtable, rte);

	cs = makeNode(CustomScan);
	cs->custom_plans = list_make1(root);
	cs->custom_scan_tlist = scan_tlist;
	cs->custom_relids = bms_make_singleton(rteidx);
	cs->methods = GetVectorRegionScanMethods();
	cs->scan.scanrelid = 0;
	cs->scan.plan.targetlist = out_tlist;
	cs->scan.plan.startup_cost = root->startup_cost;
	cs->scan.plan.total_cost = root->total_cost;
	cs->scan.plan.plan_rows = root->plan_rows;
	cs->scan.plan.plan_width = root->plan_width;
	cs->scan.plan.plan_node_id = ctx->next_plan_node_id++;
	cs->scan.plan.parallel_aware = root->parallel_aware;
	cs->scan.plan.parallel_safe = root->parallel_safe;
	cs->scan.plan.flow = root->flow;
	/*
	 * Shared, not transferred, ownership: the wrapped subtree keeps its
	 * own copies of these lists.  That is safe today because subplan ids
	 * are unique and initPlans execute once, but walkers that descend
	 * into initPlans (unlike planstate_walk_kids with PSW_IGNORE_INITPLAN)
	 * will see each subplan twice, and future code that executes over
	 * PlanState->initPlan would run volatile subplans twice.
	 */
	cs->scan.plan.initPlan = root->initPlan;
	cs->scan.plan.extParam = root->extParam;
	cs->scan.plan.allParam = root->allParam;
	cs->scan.plan.operatorMemKB = memory_quota_kb(root);
	/*
	 * Carry the replaced node's blocking/memory-intensive classification
	 * onto the wrapper, mirroring IsAggBlockingOperator/IsAggMemoryIntensive
	 * in memquota.c, so the memory quota walkers see the same shape they
	 * would without vectorization.  CUSTOMPATH_GP_MEMORY_OVERLAPS_CHILDREN
	 * holds the blocking case (the region takes its memory while the
	 * operators under it run, as a Hash does beside its outer side);
	 * CUSTOMPATH_GP_MEMORY_INTENSIVE alone is the in-turn case.
	 */
	if (IsA(root, Agg))
	{
		Agg	   *agg = (Agg *) root;

		if (agg->aggstrategy == AGG_PLAIN ||
			(agg->aggstrategy == AGG_HASHED && !agg->streaming))
			cs->flags |= CUSTOMPATH_GP_MEMORY_INTENSIVE |
					 CUSTOMPATH_GP_BLOCKING;
		else if (agg->aggstrategy == AGG_HASHED || agg->aggstrategy == AGG_MIXED ||
				 vectorize_has_ordered_aggs((Node *) agg->plan.targetlist) ||
				 vectorize_has_ordered_aggs((Node *) agg->plan.qual))
			cs->flags |= CUSTOMPATH_GP_MEMORY_INTENSIVE;
	}
	else if (IsA(root, HashJoin) || IsA(root, Sort) || IsA(root, Unique) ||
			 IsA(root, MergeJoin) || IsA(root, Material) ||
			 IsA(root, WindowAgg))
		cs->flags |= CUSTOMPATH_GP_MEMORY_INTENSIVE |
				 CUSTOMPATH_GP_BLOCKING;

	ctx->wrapped++;
	return (Plan *) cs;
}

/*
 * Capturing a region swallows the whole subtree below its root, so Motion
 * producer subtrees hanging inside it never reach the top-down mutator.
 * Vectorize them first: each Motion switches to its producer slice and the
 * mutator wraps eligible joins and scans there as sibling regions under the
 * Motion (initialized and executed by the Motion's own gang, exactly like
 * the scan regions that already appear under Motions).
 */
static void
vectorize_motion_subtrees(VectorizeContext *ctx, Plan *plan)
{
	if (plan == NULL || IsA(plan, CustomScan))
		return;
	if (IsA(plan, Motion))
	{
		Motion	   *motion = (Motion *) plan;
		int			saved_slice = ctx->slice;

		ctx->slice = motion->motionID;
		outerPlan(motion) = (Plan *) vectorize_mutator((Node *) outerPlan(motion),
													   ctx);
		ctx->slice = saved_slice;
		return;
	}
	vectorize_motion_subtrees(ctx, outerPlan(plan));
	vectorize_motion_subtrees(ctx, innerPlan(plan));
}

/*
 * Walk a join chain's probe side and vectorize a leaf the chain builder
 * cannot consume natively (an aggregate over a flattened EXISTS subquery,
 * a Result, ...).  Capture swallows the whole subtree, so without this the
 * leaf never reaches the top-down mutator and stays row-wise inside the
 * region.  SeqScan stays native; Motions vectorize their producer
 * subtrees; a pass-through Sort belongs to the region's own Sort driver,
 * so the walk continues below it.
 */
static void
vectorize_chain_leaves(VectorizeContext *ctx, Plan **link)
{
	Plan	   *plan = *link;

	while (plan != NULL)
	{
		if (IsA(plan, SeqScan) || IsA(plan, CustomScan))
			return;
		if (IsA(plan, Motion))
		{
			vectorize_motion_subtrees(ctx, plan);
			return;
		}
		if (IsA(plan, Sort))
		{
			link = &outerPlan(plan);
			plan = *link;
			continue;
		}
		if (!IsA(plan, HashJoin))
		{
			/* replace the parent's pointer, never the leaf's own outer */
			*link = (Plan *) vectorize_mutator((Node *) plan, ctx);
			return;
		}
		link = &outerPlan(plan);
		plan = *link;
	}
}

static Node *
vectorize_mutator(Node *node, VectorizeContext *ctx)
{
	if (node == NULL)
		return NULL;

	/*
	 * A captured region is frozen: the pre-processing walks
	 * (vectorize_motion_subtrees, vectorize_chain_leaves) may reach an
	 * already-built region through plan_tree_mutator's descent into
	 * custom_plans, and re-wrapping nodes inside it would nest regions
	 * within regions the executor cannot initialize.
	 */
	if (IsA(node, CustomScan))
		return node;

	/*
	 * Inside a share producer arm nothing captures (see the
	 * ShareInputScan case below), except under a cross-slice share:
	 * there the arm's own scans and joins may capture, and only a
	 * nested cross-slice share keeps the row executor - the producer
	 * arm feeds the tuplestore and does not drain the handshake (see
	 * the cross-slice note above).
	 */
	if (ctx->suppress_capture && is_plan_node(node) &&
		(!ctx->has_cross_slice_share ||
			plan_subtree_has_cross_slice_share(ctx, node)))
		return plan_tree_mutator(node, vectorize_mutator, ctx, false);

	if (IsA(node, ShareInputScan))
	{
		bool		saved = ctx->suppress_capture;

		/*
		 * The producer arm fills the share's tuplestore and consumers
		 * drain it row-wise: a region under the arm pays the
		 * batch-to-row conversion per pull, whatever the share's slice
		 * scope.  Cross-slice shares carry the stronger deadlock guard
		 * above; this closes the producer arm for every share.
		 */
		if (outerPlan(node) != NULL)
			ctx->suppress_capture = true;
		node = plan_tree_mutator(node, vectorize_mutator, ctx, false);
		ctx->suppress_capture = saved;
		return node;
	}

	if (IsA(node, Motion))
	{
		Motion	   *motion = (Motion *) node;
		int			saved_slice = ctx->slice;
		Node	   *result;

		if (ctx->suppress_motion)
			return node;
		ctx->slice = motion->motionID;
		result = plan_tree_mutator(node, vectorize_mutator, ctx, false);
		ctx->slice = saved_slice;
		return result;
	}

	/* Prefer a hashed aggregate below a plain partial/final aggregate. */
	if (IsA(node, Agg) && ((Agg *) node)->aggstrategy == AGG_PLAIN &&
		IsA(outerPlan(node), Agg))
		return plan_tree_mutator(node, vectorize_mutator, ctx, false);

	/*
	 * Under a cross-slice share a region may not re-export share data
	 * through a Motion: the consumer would drain the reader's
	 * tuplestore through the motion's sender, the pull reordering that
	 * deadlocks the share handshake (see the cross-slice share note
	 * above).  Subtrees whose share reads terminate inside them capture
	 * with the readers as batch leaves; everything else keeps the row
	 * executor.
	 */
	if (ctx->has_cross_slice_share && is_plan_node(node) &&
		(ctx->suppress_capture
			? plan_subtree_has_cross_slice_share(ctx, node)
			: plan_subtree_forwards_share(ctx, node)))
		return plan_tree_mutator(node, vectorize_mutator, ctx, false);

	if (IsA(node, HashJoin))
	{
		if (ctx->suppress_all)
			/*
			 * The walk re-enters this node from the decline path below:
			 * copy it and keep descending row-wise, without re-running
			 * the gates (and without re-capturing).
			 */
			return plan_tree_mutator(node, vectorize_mutator, ctx, false);
		const char *why = slice_runs_on_segments(ctx)
			? VectorHashJoinPlanDeclineReason((HashJoin *) node)
			: "the slice does not run on segments";
		Plan	   *probe = outerPlan(node);
		Plan	   *hash;

		/*
		 * The probe side may be a nested hash-join chain: the executor
		 * init recurses through such chains (VectorRegionCreateJoinChain)
		 * and drives every level from batches, so the capture accepts the
		 * whole chain as long as each join in it passes the per-join
		 * checks and the chain bottoms out at a leaf the chain machinery
		 * can feed from.
		 */
		while (why == NULL && IsA(probe, HashJoin))
		{
			why = VectorHashJoinPlanDeclineReason((HashJoin *) probe);
			probe = outerPlan(probe);
		}
		if (why == NULL)
		{
			if (IsA(probe, SeqScan))
			{
				if (!is_simple_scan(ctx, (SeqScan *) probe))
					why = "the probe scan is not simple";
			}
			else if (IsA(probe, Motion))
			{
				if (!motion_probe_tlist_is_simple(probe))
					why = "the motion probe targetlist is not a plain projection";
				else if (gp_vectorized_chain_max_growth > 0 &&
						 ((Plan *) node)->plan_rows >
						 probe->plan_rows * gp_vectorized_chain_max_growth)
					why = "the chain join multiplies the batched rows beyond "
						  "gp_vectorized_chain_max_growth";
			}
			else if (IsA(probe, CustomScan))
			{
				/*
				 * A region captured on this walk below the chain: the
				 * executor consumes it as a batch handout when it can
				 * hand out batches, or as a row leaf otherwise.
				 */
			}
			else if (IsA(probe, ShareInputScan))
			{
				/*
				 * A share reader as the probe leaf: the region drains
				 * the share's tuplestore in batches through
				 * ShareInputScanPullSlot; the reader's own handshake
				 * and squelch rules stay untouched.
				 */
			}
			else
			{
				/*
				 * Capture the probe subtree first: it may wrap its own
				 * regions (an aggregate over a motion, a join chain of
				 * its own), and a join over such a region runs batched
				 * through the handout feed.  Re-walk the chain after;
				 * what still does not bottom at a leaf keeps the row
				 * executor, with whatever the capture wrapped below.
				 */
				outerPlan(node) = (Plan *)
					vectorize_mutator((Node *) outerPlan(node), ctx);
				probe = outerPlan(node);
				while (why == NULL && IsA(probe, HashJoin))
				{
					why = VectorHashJoinPlanDeclineReason((HashJoin *) probe);
					probe = outerPlan(probe);
				}
				/*
				 * A flattened subquery leaves a Result above the leaf: a
				 * plain projection the row-leaf machinery reads through
				 * the node's own ExecProcNode, so its output columns sit
				 * in the probe batch positionally like any row leaf.
				 */
				if (why == NULL && !IsA(probe, SeqScan) &&
					!IsA(probe, Motion) && !IsA(probe, CustomScan) &&
					!IsA(probe, Result) && !IsA(probe, ShareInputScan))
					why = psprintf("the probe side is a %s, not a simple scan, a "
								   "motion or a region",
								   plan_node_name(probe));
			}
		}
		if (why != NULL)
		{
			decision(ctx, (Plan *) node, why);
			return plan_tree_mutator(node, vectorize_mutator, ctx, false);
		}
		hash = innerPlan(node);
		/*
		 * Planner-mode force honors the two-part join gate before the
		 * pre-capture walks: a declined join keeps its whole subtree
		 * row-wise - motions included - since capturing the producer
		 * fragments would feed the row join through the region boundary
		 * per row.  ORCA-planned sub-bar regions measured net-positive
		 * (no force losses on the same sweep) and keep capturing.
		 */
		if (gp_vectorized_execution == GP_VECTORIZED_EXECUTION_FORCE &&
			!optimizer)
		{
			const char *bar_why = NULL;

			if (force_join_below_bar((HashJoin *) node, &bar_why))
			{
				Node	   *result;

				decision(ctx, (Plan *) node, bar_why);
				ctx->suppress_all = true;
				result = plan_tree_mutator((Node *) node, vectorize_mutator,
										   ctx, false);
				ctx->suppress_all = false;
				return result;
			}
		}
		/*
		 * Capture swallows the whole chain: vectorize the motion producers
		 * everywhere inside it (build sides and the probe leaf alike)
		 * before the subtree freezes.
		 */
		vectorize_motion_subtrees(ctx, (Plan *) node);
		outerPlan(hash) = (Plan *) vectorize_mutator((Node *) outerPlan(hash), ctx);
		if (auto_allowed(ctx, (Plan *) node))
			return (Node *) make_region(ctx, (Plan *) node);
		return node;
	}

	if (IsA(node, Material) && slice_runs_on_segments(ctx) &&
		VectorMaterialPlanIsSupported((Material *) node) &&
		IsA(outerPlan(node), SeqScan) &&
		is_simple_scan(ctx, (SeqScan *) outerPlan(node)) &&
		auto_allowed(ctx, (Plan *) node))
		return (Node *) make_region(ctx, (Plan *) node);
	if (IsA(node, Material) && slice_runs_on_segments(ctx) &&
		!(VectorMaterialPlanIsSupported((Material *) node) &&
		  IsA(outerPlan(node), SeqScan) &&
		  is_simple_scan(ctx, (SeqScan *) outerPlan(node))))
		decision(ctx, (Plan *) node, "the material shape is not a supported region candidate");

	if (IsA(node, NestLoop) && slice_runs_on_segments(ctx) &&
		VectorNestLoopPlanIsSupported((NestLoop *) node) &&
		IsA(outerPlan(node), SeqScan) &&
		is_simple_scan(ctx, (SeqScan *) outerPlan(node)))
	{
		innerPlan(node) = (Plan *) vectorize_mutator((Node *) innerPlan(node), ctx);
		if (auto_allowed(ctx, (Plan *) node))
			return (Node *) make_region(ctx, (Plan *) node);
		return node;
	}
	if (IsA(node, NestLoop) && slice_runs_on_segments(ctx) &&
		!(VectorNestLoopPlanIsSupported((NestLoop *) node) &&
		  IsA(outerPlan(node), SeqScan) &&
		  is_simple_scan(ctx, (SeqScan *) outerPlan(node))))
		decision(ctx, (Plan *) node, "the nestloop shape is not a supported region candidate");

	if (IsA(node, MergeJoin) && slice_runs_on_segments(ctx) &&
		VectorMergeJoinPlanIsSupported((MergeJoin *) node) &&
		IsA(outerPlan(node), Sort) &&
		VectorSortPlanIsSupported((Sort *) outerPlan(node)) &&
		IsA(outerPlan(outerPlan(node)), SeqScan) &&
		is_simple_scan(ctx, (SeqScan *) outerPlan(outerPlan(node))))
	{
		innerPlan(node) = (Plan *) vectorize_mutator((Node *) innerPlan(node), ctx);
		if (auto_allowed(ctx, (Plan *) node))
			return (Node *) make_region(ctx, (Plan *) node);
		return node;
	}

	if (IsA(node, Unique) && slice_runs_on_segments(ctx) &&
		VectorUniquePlanIsSupported((Unique *) node) &&
		IsA(outerPlan(node), Sort) &&
		VectorSortPlanIsSupported((Sort *) outerPlan(node)) &&
		IsA(outerPlan(outerPlan(node)), SeqScan) &&
		is_simple_scan(ctx, (SeqScan *) outerPlan(outerPlan(node))) &&
		auto_allowed(ctx, (Plan *) node))
		return (Node *) make_region(ctx, (Plan *) node);

	if (IsA(node, Limit) && slice_runs_on_segments(ctx) &&
		VectorLimitPlanIsSupported((Limit *) node) &&
		IsA(outerPlan(node), SeqScan) &&
		is_simple_scan(ctx, (SeqScan *) outerPlan(node)) &&
		auto_allowed(ctx, (Plan *) node))
		return (Node *) make_region(ctx, (Plan *) node);

	if (IsA(node, WindowAgg) && slice_runs_on_segments(ctx))
	{
		const char *why = VectorWindowAggPlanDeclineReason((WindowAgg *) node);

		/*
		 * The streaming window driver needs the native batch sort below
		 * and a plain-column leaf under it.  Capture swallows the whole
		 * subtree, so the shape checks run before the wrap.
		 */
		if (why == NULL)
		{
			Plan	   *sort = outerPlan(node);
			Plan	   *leaf = outerPlan(sort);

			if (!IsA(sort, Sort) || !VectorSortPlanIsSupported((Sort *) sort))
				why = "the sort below the window aggregate is not a native "
					"region candidate";
			else if (IsA(leaf, SeqScan))
			{
				if (!is_simple_scan(ctx, (SeqScan *) leaf))
					why = "the scan below the window sort is not simple";
			}
			else if (!IsA(leaf, Motion))
				why = psprintf("the leaf below the window sort is a %s",
							   plan_node_name(leaf));
		}
		if (why != NULL)
		{
			decision(ctx, (Plan *) node, why);
			return plan_tree_mutator(node, vectorize_mutator, ctx, false);
		}
		/* capture swallows the subtree: vectorize motion producers first */
		vectorize_motion_subtrees(ctx, outerPlan(node));
		if (auto_allowed(ctx, (Plan *) node))
			return (Node *) make_region(ctx, (Plan *) node);
		return node;
	}

	if (IsA(node, Sort) && slice_runs_on_segments(ctx) &&
		VectorSortPlanIsSupported((Sort *) node) &&
		IsA(outerPlan(node), SeqScan) &&
		is_simple_scan(ctx, (SeqScan *) outerPlan(node)) &&
		auto_allowed(ctx, (Plan *) node))
		return (Node *) make_region(ctx, (Plan *) node);

	if (IsA(node, Append) && slice_runs_on_segments(ctx) &&
		is_simple_append(ctx, (Append *) node) &&
		auto_allowed(ctx, (Plan *) node))
		return (Node *) make_region(ctx, (Plan *) node);

	if (IsA(node, Agg) && slice_runs_on_segments(ctx))
	{
		const char *why = NULL;

		if (!VectorAggPlanIsSupported((Agg *) node))
			why = "the aggregate shape is not supported";
		else if (((Agg *) node)->aggstrategy == AGG_HASHED &&
				 VectorAggWideGroupKeys((Agg *) node) &&
				 input_rows((Plan *) node) >= (double) gp_vectorized_min_rows)
			/*
			 * The fast-table fallback hashes every key's bytes per row
			 * over a large input (query47 measured a 1.52x force-mode
			 * loss at 2.2M input rows).  A small filtered input pays
			 * bounded fallback cost and keeps capturing (the query12
			 * four-text-key grouping wins in-region).
			 */
			why = "the hashed aggregate group keys have no fast group table "
				  "(three or more text keys, or a wide key layout)";
		else if (IsA(outerPlan(node), Motion) &&
				 ((Agg *) node)->aggstrategy == AGG_HASHED &&
				 VectorAggWideGroupKeys((Agg *) node))
		{
			if (gp_vectorized_wide_agg_motion_max > 0 &&
				ctx->wide_motion_aggs > gp_vectorized_wide_agg_motion_max)
				why = psprintf("the hashed aggregate over a motion has no fast "
							   "group table for its keys (%d of them in the "
							   "statement)",
							   ctx->wide_motion_aggs);
		}
		else if (IsA(outerPlan(node), Append) &&
				 !is_simple_append(ctx, (Append *) outerPlan(node)))
			why = "the append below the aggregate is not simple";
		else if (IsA(outerPlan(node), SeqScan) &&
				 !is_simple_scan(ctx, (SeqScan *) outerPlan(node)))
			why = "the scan below the aggregate is not simple";
		if (why == NULL && auto_allowed(ctx, (Plan *) node))
		{
			Plan	   *hash;

			vectorize_motion_subtrees(ctx, outerPlan(node));
			vectorize_chain_leaves(ctx, &outerPlan(node));
			/*
			 * Mirror the hash-join region root: the leaf below the Hash node
			 * gets wrapped too, so an aggregate feeding the build (a CTE
			 * aggregate on the other side of a join) runs batched inside the
			 * region.  When the build region cannot hand out batches the
			 * hash build falls back to pulling its row output, which is the
			 * normal row-wise build feed.
			 */
			hash = innerPlan(outerPlan(node));
			if (hash != NULL && IsA(hash, Hash))
				outerPlan(hash) = (Plan *)
					vectorize_mutator((Node *) outerPlan(hash), ctx);
			return (Node *) make_region(ctx, (Plan *) node);
		}
		if (why != NULL)
		{
			bool		saved_suppress = ctx->suppress_motion;

			decision(ctx, (Plan *) node, why);
			/*
			 * The no-fast-keys motion gate must also leave the producer
			 * chain under its motion row-wise (see suppress_motion).
			 */
			ctx->suppress_motion =
				(IsA(outerPlan(node), Motion) &&
				 ((Agg *) node)->aggstrategy == AGG_HASHED);
			{
				Node	   *result = plan_tree_mutator(node, vectorize_mutator,
													   ctx, false);

				ctx->suppress_motion = saved_suppress;
				return result;
			}
		}
		return plan_tree_mutator(node, vectorize_mutator, ctx, false);
	}

	if (IsA(node, SeqScan) && slice_runs_on_segments(ctx) &&
		/* an empty targetlist is worth wrapping while a qual filters rows */
		(((SeqScan *) node)->plan.targetlist != NIL ||
		 ((SeqScan *) node)->plan.qual != NIL) &&
		is_projection_scan(ctx, (SeqScan *) node) &&
		auto_allowed(ctx, (Plan *) node))
		return (Node *) make_region(ctx, (Plan *) node);

	return plan_tree_mutator(node, vectorize_mutator, ctx, false);
}

PlannedStmt *
VectorizePlan(PlannedStmt *stmt)
{
	VectorizeContext ctx;

	if ((gp_vectorized_execution != GP_VECTORIZED_EXECUTION_FORCE &&
		  gp_vectorized_execution != GP_VECTORIZED_EXECUTION_AUTO) ||
		Gp_role != GP_ROLE_DISPATCH ||
		stmt == NULL || stmt->commandType != CMD_SELECT ||
		stmt->planTree == NULL)
		return stmt;

	memset(&ctx, 0, sizeof(ctx));
	exec_init_plan_tree_base(&ctx.base, stmt);
	ctx.stmt = stmt;
	ctx.next_plan_node_id = 1;
	max_plan_node_id_walker((Node *) stmt->planTree, &ctx);

	/*
	 * The wide-agg-over-motion gate needs the statement-wide count before
	 * the mutator runs: counting walks the original plan, while the gate
	 * fires during the walk below.
	 */
	{
		WideAggCountContext cctx;
		ListCell   *lc;

		memset(&cctx, 0, sizeof(cctx));
		exec_init_plan_tree_base(&cctx.base, stmt);
		cctx.stmt = stmt;
		count_wide_agg_over_motion_walker((Node *) stmt->planTree, &cctx);
		foreach(lc, stmt->subplans)
			count_wide_agg_over_motion_walker(lfirst(lc), &cctx);
		ctx.wide_motion_aggs = cctx.count;
	}

	/*
	 * Cross-slice shares deadlock under the region pull order when share
	 * data crosses a Motion: record the presence and let the mutator
	 * confine vectorization to subtrees that do not forward a share
	 * (see plan_subtree_forwards_share).
	 */
	{
		CrossSliceShareContext sharectx;

		memset(&sharectx, 0, sizeof(sharectx));
		exec_init_plan_tree_base(&sharectx.base, stmt);
		plan_has_cross_slice_share_walker((Node *) stmt->planTree, &sharectx);
		ctx.has_cross_slice_share = sharectx.has_cross_slice_share;
		if (ctx.has_cross_slice_share && gp_vectorized_explain_decisions)
			elog(DEBUG1, "vectorized execution: statement: a cross-slice "
				 "share confines vectorization to subtrees that do not "
				 "forward a share through a Motion");
	}

	/*
	 * set_plan_references assigns ids from one shared counter, main tree
	 * first and subplans after, so subplan ids start right where the main
	 * tree ends; regions must not reuse them.
	 */
	max_plan_node_id_walker((Node *) stmt->subplans, &ctx);

	if (gp_vectorized_execution == GP_VECTORIZED_EXECUTION_AUTO)
	{
		uint64		bytes = (uint64) statement_mem * 1024L;

		/*
		 * The gate below validates workset estimates against the memory
		 * the query will actually hold: PortalStart replaces query_mem
		 * with the resource manager grant before ExecutorStart re-runs
		 * this very assignment.  At plan time only the fixed-mem
		 * resource group configuration is knowable (the dynamic group
		 * cap needs the not-yet-assigned group); a dynamically capped
		 * group can still grant less, which the runtime spill then
		 * handles.
		 */
		if (IsResGroupEnabled() && gp_resgroup_memory_query_fixed_mem > 0)
			bytes = Min(bytes, (uint64) gp_resgroup_memory_query_fixed_mem * 1024L);

		if (IsResManagerMemoryPolicyAuto())
			PolicyAutoAssignOperatorMemoryKB(stmt, bytes);
		else if (IsResManagerMemoryPolicyEagerFree())
			PolicyEagerFreeAssignOperatorMemoryKB(stmt, bytes);
	}

	stmt->planTree = (Plan *) vectorize_mutator((Node *) stmt->planTree, &ctx);

	/*
	 * InitPlans and correlated subqueries are plans of their own, rooted in
	 * the slice subplan_sliceIds names (-1: never dispatched, nothing to
	 * do).  A subplan is held to its output order: its query's ORDER BY is
	 * not visible here.
	 */
	if (stmt->subplans != NIL)
	{
		ListCell   *lc;
		int			i = 0;

		foreach(lc, stmt->subplans)
		{
			Plan	   *sub = (Plan *) lfirst(lc);

			if (sub != NULL)
			{
				ctx.slice = stmt->subplan_sliceIds ?
					stmt->subplan_sliceIds[i] : -1;
				lfirst(lc) = vectorize_mutator((Node *) sub, &ctx);
			}
			i++;
		}
	}

	if (ctx.wrapped > 0)
		elog(DEBUG1, "vectorized execution: %d region(s) planned",
			 ctx.wrapped);
	return stmt;
}
