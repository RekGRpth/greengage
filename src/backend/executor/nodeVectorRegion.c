/*-------------------------------------------------------------------------
 *
 * nodeVectorRegion.c
 *	  Executor node for a segment-local vectorized plan region.
 *
 * AOCS leaves fill column batches directly from datum streams.  Heap and AO
 * row leaves use the table AM's raw scan slot and deform referenced attributes
 * into the same batch representation.  The SeqScan child retains relation
 * initialization and EXPLAIN structure, but its row-at-a-time projection and
 * qual are not executed.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/sysattr.h"
#include "access/tableam.h"
#include "access/tupdesc.h"
#include "cdb/cdbaocsam.h"
#include "cdb/cdbllize.h"
#include "executor/executor.h"
#include "optimizer/walkers.h"
#include "executor/execPartition.h"
#include "executor/nodeAppend.h"
#include "executor/nodeCustom.h"
#include "executor/nodeLimit.h"
#include "executor/nodeMaterial.h"
#include "executor/nodeMergejoin.h"
#include "executor/nodeNestloop.h"
#include "executor/nodeSeqscan.h"
#include "executor/nodeSort.h"
#include "executor/nodeUnique.h"
#include "executor/nodeVectorRegion.h"
#include "executor/vectorAgg.h"
#include "executor/vectorBatch.h"
#include "executor/vectorExpr.h"
#include "executor/vectorHashJoin.h"
#include "executor/vectorWindowAgg.h"
#include "executor/nodeMotion.h"
#include "executor/nodeShareInputScan.h"
#include "nodes/extensible.h"
#include "nodes/nodeFuncs.h"	/* exprType */
#include "optimizer/optimizer.h"
#include "utils/rel.h"
#include "utils/lsyscache.h"	/* get_typlenbyval, exprType via nodes */

#define VECTOR_REGION_NAME "VectorRegion"

/*
 * Batch-leaf for the build side of a nested join chain: a second scan whose
 * batches feed the hash build, independent of the region's own leaf.
 */
typedef struct VectorBuildScanState
{
	MemoryContext context;		/* owns batch, qual, read_attrs */
	SeqScanState *scan;
	VectorBatch *batch;
	VectorExprState *qual;
	bool	   *read_attrs;
	bool		eof;
} VectorBuildScanState;

/*
 * Probe-leaf source for a join chain whose leaf is a row producer (a Motion
 * receiver or a nested region's output): rows convert into batches through
 * the same deform-and-copy loop as the region's input adapter.
 */
typedef struct VectorRowLeafState
{
	PlanState  *input;
	VectorBatch *batch;
	bool		eof;
} VectorRowLeafState;

/*
 * Adaptive leaf over a Motion receiver: the first pull decides whether
 * the stream carries columnar batches (batch interconnect) or plain
 * tuples; tuples fall back to the embedded row adapter, which picks up
 * exactly the tuples the probe already saw.
 */
typedef struct VectorMotionLeafState
{
	MotionState *motion;
	VectorRowLeafState row;		/* row.input == (PlanState *) motion */
	int			decided;		/* 0 = first pull, 1 = batch, 2 = rows, 3 = eos */
	int		   *identity;		/* aggregate-input adoption map, lazily built */
	VectorBatch *current;		/* handed out; destroyed on replace/EOF */
} VectorMotionLeafState;

/*
 * Batch leaf over a ShareInputScan: the region drains the share's
 * tuplestore directly, batch by batch, instead of pulling the node
 * row-wise through ExecProcNode.  All the reader's own state machine
 * (init, pointer selection, squelch, alien-slice guard) stays inside
 * ShareInputScanPullSlot.
 */
typedef struct VectorShareLeafState
{
	ShareInputScanState *sis;
	VectorBatch *current;
	bool		eof;
} VectorShareLeafState;

typedef struct VectorRegionState
{
	CustomScanState css;
	SeqScanState *scan;
	/*
	 * Row source feeding a join chain's probe side when the leaf is not a
	 * scan: a Motion receiver or a nested region's row output, converted to
	 * batches by the row adapter.
	 */
	struct VectorRowLeafState *row_leaf;
	struct VectorMotionLeafState *motion_leaf;
	/*
	 * Adaptive input over a Motion receiver for an aggregate region:
	 * batch interconnect frames hand over as batches directly, plain
	 * tuple streams fall back to the row adapter through state->input.
	 */
	struct VectorMotionLeafState *motion_input;
	AppendState *append;
	int			append_index;
	VectorExprState **append_quals;
	PlanState  *input;
	AggState   *agg;
	SortState  *sort;
	LimitState *limit;
	UniqueState *unique;
	MergeJoinState *mergejoin;
	MaterialState *material;
	PlanState  *mat_proxy;
	PlanState  *mat_outer;
	TupleTableSlot *mat_slot;
	NestLoopState *nestloop;
	PlanState  *nl_proxy;
	PlanState  *nl_outer;
	TupleTableSlot *nl_slot;
	HashJoinState *hj;
	VectorAggState *vagg;
	/*
	 * Streaming WindowAgg root: the wrapped row node (never executed) and
	 * its batch driver.  The input leaf sits below the region's own sort.
	 */
	WindowAggState *wagg;
	VectorWindowAggState *vwin;
	bool		vwin_started;
	/*
	 * The aggregate driver drained the chain into the region's sort and
	 * the sort handed out its last batch: from here on every consumer
	 * pull goes straight to VectorAggNext, whose multi-phase machinery
	 * resumes its spool batches in this region's batch.  Re-running the
	 * drain or the sort read would reset that batch under the resume
	 * cursor and drop the rows a pending spool phase has not replayed.
	 */
	bool		sort_emptied;
	VectorHashJoinState *vhj;
	VectorHashJoinState *build_vhj;
	VectorBuildScanState *build_scan;
	/*
	 * Row source feeding a build chain whose leaf is neither a scan nor a
	 * join: a Motion or a nested region's row output, converted to batches
	 * by the row adapter (e.g. the NOT IN anti-semi leaf of q16-like
	 * shapes).
	 */
	struct VectorRowLeafState *build_row_leaf;
	/*
	 * Adaptive leaf over a Motion receiver feeding a build chain: batch
	 * interconnect frames hand over as batches directly, plain tuple
	 * streams fall back to the embedded row adapter (kept in sync with
	 * build_row_leaf above so a chain never carries both).  Kept at the
	 * struct end: ABI-stable extension like the other build fields.
	 */
	struct VectorMotionLeafState *build_motion_leaf;
	VectorBatch *batch;
	VectorBatch *join_batch;
	bool		nested_batches;
	int			join_position;	/* output cursor within join_batch */
	VectorExprState **proj;		/* per output column; NULL for plain columns */
	VectorExprState *qual;
	int		   *output_attnos;
	int		   *sort_attnos;	/* identity column map for a region-driven Sort */
	bool	   *read_attrs;
	int			output_ncols;
	int			position;
	bool		eof;
	bool		packed_i32;
	/*
	 * Rows to fill a scan batch with when the region's projection computes
	 * pass-by-reference values: a full 2048-row batch of 5MB projected
	 * values allocates ten gigabytes in the batch's varlena context before
	 * anyone consumes a row.  Starts small and doubles while the batch
	 * payload stays under VECTOR_BATCH_VARLENA_CAP; flat without such a
	 * projection (fill_rows == 0 means capacity).
	 */
	int			fill_rows;
	bool		fill_adaptive;
	uint64		proj_gen;	/* batch generation the projection last ran for */
	/* Per-child layout remap for a divergent Append child (NULL arrays
	 * for children laid out like the first one). */
	AttrNumber **append_remaps;	/* child attno (1-based) -> batch attno, or 0 */
	int		   **append_dstcols;	/* child column -> batch column, or -1 */
	VectorBatch **append_batches;	/* per child: private fill batch */
	bool	   **append_read_attrs;	/* per child: row-reader deform set */
	bool		explain_only;	/* EXPLAIN_ONLY init: no batch was created */
	bool		agg_out_ready;	/* agg input fully driven, groups ready */
	bool		agg_out_done;	/* group iterator exhausted */
	/*
	 * The agg-root region's output batch, shaped by the aggregate's
	 * result tupdesc (state->batch carries the input columns instead,
	 * whose count and types a projection like count(*) does not match).
	 */
	VectorBatch *agg_out_batch;
	/*
	 * Direct reader over a ShareInputScan probe leaf: the region drains
	 * the share's tuplestore in batches instead of the per-row
	 * ExecProcNode hop.
	 */
	struct VectorShareLeafState *share_leaf;
	/* Same, on the build side of a build chain. */
	struct VectorShareLeafState *build_share_leaf;
} VectorRegionState;

typedef struct VectorNestLoopProxy
{
	PlanState	ps;
	VectorRegionState *region;
} VectorNestLoopProxy;

static TupleTableSlot *VectorRegionNestLoopOuter(PlanState *pstate);
static TupleTableSlot *VectorRegionMaterialOuter(PlanState *pstate);
static bool VectorRegionInitJoinChain(VectorRegionState *state,
									  bool detach_inplace_source);
static void VectorRowLeafDestroy(VectorRowLeafState *leaf);
static void VectorShareLeafDestroy(VectorShareLeafState *leaf);
static bool VectorRegionSortIsPassthrough(SortState *sort);
static void VectorRegionInitBuildChain(VectorRegionState *state);
static bool VectorRegionNextScanBatch(VectorRegionState *state);
static bool vector_region_pull_output_batch_impl(PlanState *ps,
												 VectorBatch **batch);
static bool VectorRegionMotionInputNext(VectorRegionState *state);
static bool VectorMotionLeafNext(void *arg);
static VectorBatch *VectorRegionInputBatch(VectorRegionState *state);
static bool VectorRegionOutputBatchable(VectorRegionState *state);
static bool VectorRegionProbeBatches(VectorRegionState *state);
static bool VectorRegionAggOutputBatch(VectorRegionState *state, VectorBatch **batch);
static bool VectorRegionProbeSourceFeed(void *arg, VectorBatch **batch);
static Node *VectorRegionCreateState(CustomScan *cscan);
static void VectorRegionBegin(CustomScanState *node, EState *estate, int eflags);
/* Byte budget for one region batch's varlena payload (fill + projection). */
#define VECTOR_BATCH_VARLENA_CAP	(256L * 1024 * 1024)

static TupleTableSlot *VectorRegionExec(CustomScanState *node);
static void VectorRegionEnd(CustomScanState *node);
static void VectorRegionRescan(CustomScanState *node);
static void VectorRegionMarkPos(CustomScanState *node);
static void VectorRegionRestrPos(CustomScanState *node);

static const CustomScanMethods vector_region_scan_methods = {
	VECTOR_REGION_NAME,
	VectorRegionCreateState
};

static const CustomExecMethods vector_region_exec_methods = {
	VECTOR_REGION_NAME,
	VectorRegionBegin,
	VectorRegionExec,
	VectorRegionEnd,
	VectorRegionRescan,
	VectorRegionMarkPos,
	VectorRegionRestrPos,
	NULL,						/* EstimateDSM */
	NULL,						/* InitializeDSM */
	NULL,						/* ReInitializeDSM */
	NULL,						/* InitializeWorker */
	NULL,						/* Shutdown */
	NULL						/* Explain */
};

static bool vector_region_registered = false;

const CustomScanMethods *
GetVectorRegionScanMethods(void)
{
	return &vector_region_scan_methods;
}

void
RegisterVectorRegionScanMethods(void)
{
	if (vector_region_registered)
		return;

	RegisterCustomScanMethods(&vector_region_scan_methods);
	vector_region_registered = true;
}

static Node *
VectorRegionCreateState(CustomScan *cscan)
{
	VectorRegionState *state = palloc0(sizeof(VectorRegionState));

	NodeSetTag(state, T_CustomScanState);
	state->css.methods = &vector_region_exec_methods;
	return (Node *) state;
}

static bool
packed_i32_targetlist(List *targetlist)
{
	ListCell   *lc;

	foreach(lc, targetlist)
		if (!VectorExprPackedI32IsSupported(((TargetEntry *) lfirst(lc))->expr))
			return false;
	return true;
}

/*
 * The eager-free assignment walks through the wrapper and splits the
 * subtree's budget across the extra operator-group layer the wrapper
 * introduces, so a swallowed Hash can be granted a fraction of what the
 * same Hash gets in the row plan, and the batch join starts
 * multi-batching where the row join does not.  The region is the group
 * the resource manager actually pinned: hand the statement grant to the
 * subtree's blocking operators, divided among those that hold memory at
 * the same time.  The hash machinery starts optimistic and grows
 * batches on demand, so the raised ceiling only prevents premature
 * spilling; GPDB's runaway machinery still polices real overuse.
 */
typedef struct RegionMemoryBumpContext
{
	/* Required prefix for plan_tree_walker: resolves SubPlan references
	 * without descending into their plans (recurse flag false below). */
	plan_tree_base_prefix base;
	uint64		shareKB;
	int			nblocking;
} RegionMemoryBumpContext;

static bool
VectorRegionCountBlockingWalker(Node *node, void *context)
{
	RegionMemoryBumpContext *ctx = (RegionMemoryBumpContext *) context;

	if (node == NULL)
		return false;
	if (is_plan_node(node))
	{
		switch (nodeTag(node))
		{
			case T_Hash:
			case T_Sort:
			case T_Agg:
			case T_WindowAgg:
			case T_Material:
				ctx->nblocking++;
				break;
			default:
				break;
		}
	}
	return plan_tree_walker(node, VectorRegionCountBlockingWalker, context,
							false);
}

static bool
VectorRegionBumpMemoryWalker(Node *node, void *context)
{
	RegionMemoryBumpContext *ctx = (RegionMemoryBumpContext *) context;

	if (node == NULL)
		return false;
	if (is_plan_node(node))
	{
		Plan	   *planNode = (Plan *) node;

		switch (nodeTag(node))
		{
			case T_Hash:
			case T_Sort:
			case T_Agg:
			case T_WindowAgg:
			case T_Material:
				if (ctx->shareKB > planNode->operatorMemKB)
					planNode->operatorMemKB = ctx->shareKB;
				break;
			default:
				break;
		}
	}
	return plan_tree_walker(node, VectorRegionBumpMemoryWalker, context,
							false);
}

static void
VectorRegionBegin(CustomScanState *node, EState *estate, int eflags)
{
	VectorRegionState *state = (VectorRegionState *) node;
	CustomScan *cscan = (CustomScan *) node->ss.ps.plan;
	PlanState  *child;
	SeqScan	   *scan = NULL;
	Relation	relation = NULL;
	bool		needs_row_reader = false;
	ListCell   *lc;
	int			col = 0;

	/*
	 * An EXPLAIN_ONLY init (the coordinator's EXPLAIN walk) creates no
	 * batch, so the batch-output gates below must not promise anything:
	 * with the flag set they decline before touching state->batch.
	 */
	state->explain_only = (eflags & EXEC_FLAG_EXPLAIN_ONLY) != 0;

	foreach(lc, cscan->custom_plans)
	{
		Plan	   *plan = (Plan *) lfirst(lc);
		int			child_eflags = eflags & ~EXEC_FLAG_BACKWARD;
		PlanState  *childstate;

		if (!IsA(plan, Sort) && !IsA(plan, Material))
			child_eflags &= ~EXEC_FLAG_MARK;
		childstate = ExecInitNode(plan, estate, child_eflags);

		node->custom_ps = lappend(node->custom_ps, childstate);
	}

	if (list_length(node->custom_ps) != 1)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("vector region expects one plan child")));
	child = (PlanState *) linitial(node->custom_ps);
	if (IsA(child, AggState))
	{
		PlanState  *outer;

		state->agg = (AggState *) child;
		outer = outerPlanState(state->agg);
		/*
		 * A pass-through Sort below the aggregate (the sorted-aggregate plan
		 * shape) is driven by the region: the join chain or the motion
		 * adapter feeds the native batch sort, and the aggregate reads
		 * sorted batches from it.  Anything else keeps the row-wise input
		 * adapter over the Sort.
		 */
		if (IsA(outer, SortState) &&
			VectorRegionSortIsPassthrough((SortState *) outer) &&
			(IsA(outerPlanState((SortState *) outer), HashJoinState) ||
			 IsA(outerPlanState((SortState *) outer), MotionState)))
		{
			state->sort = (SortState *) outer;
			outer = outerPlanState(state->sort);
		}
		if (IsA(outer, SeqScanState))
			state->scan = (SeqScanState *) outer;
		else if (IsA(outer, AppendState))
			state->append = (AppendState *) outer;
		else if (IsA(outer, HashJoinState))
			state->hj = (HashJoinState *) outer;
		else if (IsA(outer, MotionState))
		{
			/*
			 * Adaptive input: a batch interconnect stream hands over as
			 * batches directly; a plain tuple stream falls back to the
			 * leaf's embedded row adapter.
			 */
			state->input = (PlanState *) outer;
			state->motion_input = MemoryContextAllocZero(
				node->ss.ps.state->es_query_cxt,
				sizeof(VectorMotionLeafState));
			state->motion_input->motion = (MotionState *) outer;
			state->motion_input->row.input = (PlanState *) outer;
			state->motion_input->row.batch = VectorBatchCreate(
				node->ss.ps.state->es_query_cxt,
				ExecGetResultType(outer),
				VECTOR_BATCH_DEFAULT_CAPACITY,
				false);
		}
		else
			state->input = state->sort != NULL ? (PlanState *) state->sort : outer;
	}
	else if (IsA(child, MaterialState))
	{
		VectorNestLoopProxy *proxy;

		state->material = (MaterialState *) child;
		state->mat_outer = outerPlanState(state->material);
		if (!IsA(state->mat_outer, SeqScanState))
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("vector material expects a SeqScan input")));
		state->scan = (SeqScanState *) state->mat_outer;
		if ((eflags & EXEC_FLAG_EXPLAIN_ONLY) == 0)
		{
			proxy = MemoryContextAllocZero(estate->es_query_cxt,
										   sizeof(VectorNestLoopProxy));
			NodeSetTag(&proxy->ps, T_SeqScanState);
			proxy->ps.plan = state->mat_outer->plan;
			proxy->ps.state = estate;
			proxy->ps.ExecProcNode = VectorRegionMaterialOuter;
			proxy->region = state;
			/* the stat walkers visit this hand-made state; give it stats */
			if (estate->es_instrument)
				proxy->ps.instrument = GpInstrAlloc(proxy->ps.plan,
													estate->es_instrument);
			state->mat_proxy = &proxy->ps;
			state->mat_slot = ExecInitExtraTupleSlot(estate,
										  state->mat_outer->ps_ResultTupleDesc,
										  &TTSOpsVirtual);
			outerPlanState(state->material) = state->mat_proxy;
		}
	}
	else if (IsA(child, NestLoopState))
	{
		VectorNestLoopProxy *proxy;

		state->nestloop = (NestLoopState *) child;
		state->nl_outer = outerPlanState(state->nestloop);
		if (!IsA(state->nl_outer, SeqScanState))
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("vector nest loop expects a SeqScan outer input")));
		state->scan = (SeqScanState *) state->nl_outer;
		if ((eflags & EXEC_FLAG_EXPLAIN_ONLY) == 0)
		{
			proxy = MemoryContextAllocZero(estate->es_query_cxt,
										   sizeof(VectorNestLoopProxy));
			NodeSetTag(&proxy->ps, T_SeqScanState);
			proxy->ps.plan = state->nl_outer->plan;
			proxy->ps.state = estate;
			proxy->ps.ExecProcNode = VectorRegionNestLoopOuter;
			proxy->region = state;
			/* the stat walkers visit this hand-made state; give it stats */
			if (estate->es_instrument)
				proxy->ps.instrument = GpInstrAlloc(proxy->ps.plan,
													estate->es_instrument);
			state->nl_proxy = &proxy->ps;
			state->nl_slot = ExecInitExtraTupleSlot(estate,
										 state->nl_outer->ps_ResultTupleDesc,
										 &TTSOpsVirtual);
			outerPlanState(state->nestloop) = state->nl_proxy;
		}
	}
	else if (IsA(child, MergeJoinState))
	{
		PlanState  *outer;

		state->mergejoin = (MergeJoinState *) child;
		outer = outerPlanState(state->mergejoin);
		if (!IsA(outer, SortState))
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("vector merge join expects a Sort outer input")));
		state->sort = (SortState *) outer;
		outer = outerPlanState(state->sort);
		if (IsA(outer, SeqScanState))
			state->scan = (SeqScanState *) outer;
		else
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("vector merge join expects a SeqScan below Sort")));
	}
	else if (IsA(child, UniqueState))
	{
		PlanState  *outer;

		state->unique = (UniqueState *) child;
		outer = outerPlanState(state->unique);
		if (!IsA(outer, SortState))
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("vector unique expects a Sort input")));
		state->sort = (SortState *) outer;
		outer = outerPlanState(state->sort);
		if (IsA(outer, SeqScanState))
			state->scan = (SeqScanState *) outer;
		else
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("vector unique expects a SeqScan below Sort")));
	}
	else if (IsA(child, LimitState))
	{
		PlanState  *outer;

		state->limit = (LimitState *) child;
		outer = outerPlanState(state->limit);
		if (IsA(outer, SeqScanState))
			state->scan = (SeqScanState *) outer;
		else
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("vector limit expects a SeqScan input")));
	}
	else if (IsA(child, SortState))
	{
		PlanState  *outer;

		state->sort = (SortState *) child;
		outer = outerPlanState(state->sort);
		if (IsA(outer, SeqScanState))
			state->scan = (SeqScanState *) outer;
		else
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("vector sort expects a SeqScan input")));
	}
	else if (IsA(child, WindowAggState))
	{
		PlanState  *outer;

		state->wagg = (WindowAggState *) child;
		outer = outerPlanState(state->wagg);
		if (!IsA(outer, SortState))
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("vector window agg expects a Sort input")));
		state->sort = (SortState *) outer;
		outer = outerPlanState(state->sort);
		if (IsA(outer, SeqScanState))
		{
			SeqScan    *scan = (SeqScan *) ((SeqScanState *) outer)->ss.ps.plan;
			ListCell   *lc;
			int			i = 0;

			state->scan = (SeqScanState *) outer;
			/*
			 * Map the sort's output targetlist positions onto the batch
			 * columns (relation attnos): both the sort refill and the
			 * window key/argument reads go through this map.
			 */
			state->sort_attnos = MemoryContextAlloc(estate->es_query_cxt,
										sizeof(int) *
										Max(list_length(scan->plan.targetlist), 1));
			foreach(lc, scan->plan.targetlist)
			{
				TargetEntry *te = (TargetEntry *) lfirst(lc);
				Var		   *var;

				if (!IsA(te->expr, Var))
					ereport(ERROR,
							(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							 errmsg("vector window agg expects a plain scan targetlist")));
				var = (Var *) te->expr;
				state->sort_attnos[i++] = var->varattno - 1;
			}
		}
		else if (IsA(outer, MotionState))
		{
			int			ncols = ExecGetResultType(outer)->natts;
			int			i;

			/*
			 * Adaptive input: a batch interconnect stream hands over as
			 * batches directly; a plain tuple stream falls back to the
			 * leaf's embedded row adapter (same as the aggregate region).
			 */
			state->input = outer;
			state->motion_input = MemoryContextAllocZero(
				node->ss.ps.state->es_query_cxt,
				sizeof(VectorMotionLeafState));
			state->motion_input->motion = (MotionState *) outer;
			state->motion_input->row.input = outer;
			state->motion_input->row.batch = VectorBatchCreate(
				node->ss.ps.state->es_query_cxt,
				ExecGetResultType(outer),
				VECTOR_BATCH_DEFAULT_CAPACITY,
				false);
			state->sort_attnos = MemoryContextAlloc(estate->es_query_cxt,
										sizeof(int) * Max(ncols, 1));
			for (i = 0; i < ncols; i++)
				state->sort_attnos[i] = i;
		}
		else
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("vector window agg expects a SeqScan or Motion leaf")));
	}
	else if (IsA(child, HashJoinState))
	{
		state->hj = (HashJoinState *) child;
		/*
		 * A Motion probe leaf (a producer join on another slice feeding this
		 * join) is consumed through the row adapter: received rows convert
		 * into the probe batches of the join chain.
		 */
		if (IsA(outerPlanState(state->hj), SeqScanState))
			state->scan = (SeqScanState *) outerPlanState(state->hj);
		else
			state->input = outerPlanState(state->hj);
	}
	else if (IsA(child, AppendState))
		state->append = (AppendState *) child;
	else if (IsA(child, SeqScanState))
		state->scan = (SeqScanState *) child;
	else
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("vector region expects a scan, append, aggregate, sort, limit, unique, merge join, nest loop, material or hash join")));

	/*
	 * An aggregate over a hash join chain consumes join output batches;
	 * an unsupported chain falls back to the row-wise input adapter.
	 */
	if (state->agg != NULL && state->hj != NULL &&
		!VectorRegionInitJoinChain(state, false))
	{
		state->scan = NULL;
		state->hj = NULL;
		state->sort = NULL;
		VectorRowLeafDestroy(state->row_leaf);
		state->row_leaf = NULL;
		state->input = outerPlanState(state->agg);
	}
	else if (state->nested_batches)
		VectorRegionInitBuildChain(state);

	if (state->append != NULL)
	{
		TupleDesc	firstdesc;
		int			i;

		if (state->append->as_nplans <= 0)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("vector append expects at least one input")));
		state->append_index = -1;
		state->scan = (SeqScanState *) state->append->appendplans[0];
		if (!IsA(state->scan, SeqScanState))
			elog(ERROR, "vector append child is not a SeqScan");
		firstdesc = RelationGetDescr(state->scan->ss.ss_currentRelation);
		needs_row_reader = !RelationIsAoCols(state->scan->ss.ss_currentRelation);

		/*
		 * Children laid out like the first one fill the shared batch
		 * directly; a divergent child (UNION ALL over independently
		 * created relations) fills a private batch of its own shape and
		 * the columns move over at the batch boundary.  The planner
		 * verified position-wise type equality and that every referenced
		 * attribute is covered by the targetlist mapping.
		 */
		state->append_remaps = MemoryContextAllocZero(estate->es_query_cxt,
											  sizeof(AttrNumber *) * state->append->as_nplans);
		state->append_dstcols = MemoryContextAllocZero(estate->es_query_cxt,
											  sizeof(int *) * state->append->as_nplans);
		state->append_batches = MemoryContextAllocZero(estate->es_query_cxt,
											  sizeof(VectorBatch *) * state->append->as_nplans);
		state->append_read_attrs = MemoryContextAllocZero(estate->es_query_cxt,
											  sizeof(bool *) * state->append->as_nplans);
		for (i = 1; i < state->append->as_nplans; i++)
		{
			SeqScanState *childscan = (SeqScanState *) state->append->appendplans[i];
			Relation	childrel = childscan->ss.ss_currentRelation;
			Relation	firstrel = state->scan->ss.ss_currentRelation;
			SeqScan   *childplan = (SeqScan *) childscan->ss.ps.plan;
			SeqScan   *firstplan = (SeqScan *) state->scan->ss.ps.plan;
			int			natts = RelationGetNumberOfAttributes(childrel);
			AttrNumber *remap;
			int		   *dstcol;
			ListCell   *firstlc,
					   *scanlc;

			if (!IsA(childscan, SeqScanState))
				elog(ERROR, "vector append child is not a SeqScan");
			if (!RelationIsAoCols(childrel))
				needs_row_reader = true;
			{
				/*
				 * Equal physical layouts share the batch only when the
				 * children's scan targetlists also agree column by column:
				 * a UNION branch projecting (b, a) over the same (a, b)
				 * relation must be remapped, not read positionally.
				 */
				bool		tlist_same =
					list_length(firstplan->plan.targetlist) ==
					list_length(childplan->plan.targetlist);
				ListCell   *tflc,
						   *tslc;

				if (tlist_same)
					forboth(tflc, firstplan->plan.targetlist,
							tslc, childplan->plan.targetlist)
					{
						TargetEntry *fte = (TargetEntry *) lfirst(tflc);
						TargetEntry *ste = (TargetEntry *) lfirst(tslc);

						if (!IsA(fte->expr, Var) || !IsA(ste->expr, Var) ||
							((Var *) fte->expr)->varattno !=
							((Var *) ste->expr)->varattno)
						{
							tlist_same = false;
							break;
						}
					}

				if (tlist_same &&
					equalTupleDescs(RelationGetDescr(firstrel),
									RelationGetDescr(childrel), false))
				{
				/*
				 * Identical layout: shared batch.  A non-AO child still
				 * gets its own row-reader deform set so it does not pay
				 * for columns only its siblings reference.
				 */
				if (!RelationIsAoCols(childrel))
				{
					Bitmapset *attrs = NULL;
					bool	   *read_attrs = MemoryContextAllocZero(estate->es_query_cxt,
														   sizeof(bool) * natts);
					int			a;

					pull_varattnos((Node *) childplan->plan.targetlist,
								   childplan->scanrelid, &attrs);
					pull_varattnos((Node *) childplan->plan.qual,
								   childplan->scanrelid, &attrs);
					while ((a = bms_first_member(attrs)) > 0)
					{
						a += FirstLowInvalidHeapAttributeNumber;
						if (a > 0 && a <= natts)
							read_attrs[a - 1] = true;
					}
					bms_free(attrs);
					state->append_read_attrs[i] = read_attrs;
				}
				continue;
				}
			}

			remap = MemoryContextAllocZero(estate->es_query_cxt,
										   sizeof(AttrNumber) * natts);
			dstcol = MemoryContextAlloc(estate->es_query_cxt,
										sizeof(int) * natts);
			MemSet(dstcol, -1, sizeof(int) * natts);
			forboth(firstlc, firstplan->plan.targetlist,
					scanlc, childplan->plan.targetlist)
			{
				TargetEntry *firstte = (TargetEntry *) lfirst(firstlc);
				TargetEntry *scante = (TargetEntry *) lfirst(scanlc);
				AttrNumber	a0 = ((Var *) firstte->expr)->varattno;
				AttrNumber	ai = ((Var *) scante->expr)->varattno;

				if (ai <= 0 || ai > natts)
					elog(ERROR, "vector append child column is out of range");
				if (TupleDescAttr(firstdesc, a0 - 1)->atttypid !=
					TupleDescAttr(RelationGetDescr(childrel), ai - 1)->atttypid)
					elog(ERROR,
						 "vector append children have incompatible tuple descriptors");
				remap[ai - 1] = a0;
				dstcol[ai - 1] = a0 - 1;
			}
			state->append_remaps[i] = remap;
			state->append_dstcols[i] = dstcol;
			state->append_batches[i] = VectorBatchCreate(estate->es_query_cxt,
														 RelationGetDescr(childrel),
														 VECTOR_BATCH_DEFAULT_CAPACITY,
													 state->packed_i32);
			if (!RelationIsAoCols(childrel))
			{
				Bitmapset *attrs = NULL;
				bool	   *read_attrs = MemoryContextAllocZero(estate->es_query_cxt,
													   sizeof(bool) * natts);
				int			a;

				pull_varattnos((Node *) childplan->plan.targetlist,
							   childplan->scanrelid, &attrs);
				pull_varattnos((Node *) childplan->plan.qual,
							   childplan->scanrelid, &attrs);
				while ((a = bms_first_member(attrs)) > 0)
				{
					a += FirstLowInvalidHeapAttributeNumber;
					if (a > 0 && a <= natts && remap[a - 1] != 0)
						read_attrs[a - 1] = true;
				}
				bms_free(attrs);
				state->append_read_attrs[i] = read_attrs;
			}
		}
	}

	if (state->scan != NULL)
	{
		if (!IsA(state->scan, SeqScanState))
			elog(ERROR, "vector region leaf is not a SeqScan");
		scan = (SeqScan *) state->scan->ss.ps.plan;
		relation = state->scan->ss.ss_currentRelation;
	}

	if (state->agg != NULL && state->scan != NULL && state->append == NULL &&
		(scan->plan.qual == NIL ||
		 VectorExprPackedI32QualIsSupported((Expr *) scan->plan.qual)))
	{
		if (state->nested_batches)
		{
			/*
			 * The join consumes the scan batch through widening accessors
			 * and the aggregate consumes the (unpacked) join output, so
			 * only the batch qual must be packed-capable; the scan
			 * targetlist may hold any column types.
			 */
			state->packed_i32 = true;
		}
		else if (VectorAggPackedI32IsSupported(state->agg) &&
				 packed_i32_targetlist(scan->plan.targetlist))
			state->packed_i32 = true;
	}
	else if (state->sort != NULL && state->scan != NULL && state->append == NULL &&
			 (scan->plan.qual == NIL ||
			  VectorExprPackedI32QualIsSupported((Expr *) scan->plan.qual)) &&
			 packed_i32_targetlist(scan->plan.targetlist))
		state->packed_i32 = true;

	if (state->agg == NULL && state->hj == NULL && state->wagg == NULL)
	{
		state->output_ncols = list_length(scan->plan.targetlist);
		if (state->mergejoin == NULL && state->nestloop == NULL &&
			state->output_ncols != node->ss.ss_ScanTupleSlot->tts_tupleDescriptor->natts)
			elog(ERROR, "vector region output shape does not match its scan");

		state->output_attnos = MemoryContextAlloc(estate->es_query_cxt,
										 sizeof(int) * state->output_ncols);
		foreach(lc, scan->plan.targetlist)
		{
			TargetEntry *te = (TargetEntry *) lfirst(lc);
			Var		   *var;

			/* plain column: read straight from the batch column */
			if (IsA(te->expr, Var) &&
				(var = (Var *) te->expr, true) &&
				var->varattno > 0 &&
				var->varattno <= RelationGetNumberOfAttributes(relation))
			{
				state->output_attnos[col++] = var->varattno - 1;
				continue;
			}
			state->output_attnos[col++] = -1;	/* compiled projection */
		}
	}

	if (state->wagg != NULL)
	{
		/*
		 * The window driver fills every output column of its own batch,
		 * so the region reads them positionally.
		 */
		state->output_ncols = list_length(state->wagg->ss.ps.plan->targetlist);
		if (state->output_ncols !=
			node->ss.ss_ScanTupleSlot->tts_tupleDescriptor->natts)
			elog(ERROR, "vector region output shape does not match its window");
		state->output_attnos = MemoryContextAlloc(estate->es_query_cxt,
										sizeof(int) * state->output_ncols);
		for (col = 0; col < state->output_ncols; col++)
			state->output_attnos[col] = col;
	}

	/*
	 * The chain init must run BEFORE the region batch is created: it
	 * identifies the chain's leaf, whose output shape the batch must
	 * carry - the leaf fills the batch, and for a multi-level chain the
	 * top join's output shape is different from the leaf's.
	 */
	if (state->hj != NULL && !state->nested_batches)
	{
		if (VectorRegionInitJoinChain(state, true))
		{
			state->output_ncols = state->join_batch->ncols;
			state->output_attnos = MemoryContextAlloc(estate->es_query_cxt,
												sizeof(int) * state->output_ncols);
			for (col = 0; col < state->output_ncols; col++)
				state->output_attnos[col] = col;
			VectorRegionInitBuildChain(state);
		}
		else
		{
			state->vhj = VectorHashJoinCreate(estate->es_query_cxt, state->hj);
			if (state->vhj == NULL)
				elog(ERROR, "vector region could not initialize its hash join");
			/*
			 * The build side may itself be a join chain (e.g. a NOT IN
			 * anti-semi leaf); feed the hash build from its output batches
			 * when it batch-probes.  On any failure the build stays with
			 * the row-wise MultiExecHash pull.
			 */
			VectorRegionInitBuildChain(state);
		}
	}
	/*
	 * The chain init may have replaced state->scan with the chain's leaf
	 * (found below the top join), so re-extract the scan plan and its
	 * relation: the extraction above ran before the leaf was known and
	 * left them stale.
	 */
	if (state->scan != NULL)
	{
		if (!IsA(state->scan, SeqScanState))
			elog(ERROR, "vector region leaf is not a SeqScan");
		scan = (SeqScan *) state->scan->ss.ps.plan;
		relation = state->scan->ss.ss_currentRelation;
	}
	if ((eflags & EXEC_FLAG_EXPLAIN_ONLY) == 0)
	{
		state->batch = VectorBatchCreate(estate->es_query_cxt,
										 state->nested_batches && state->agg == NULL ?
										 /* a join-chain root fills its batch
										  * from the chain's leaf.  A scan
										  * leaf feeds relation-width batches
										  * (the AOCS reader asserts the
										  * relation's width); a motion leaf
										  * delivers its producer's result
										  * columns as-is.  An aggregate over
										  * a join chain also sets
										  * nested_batches, but keeps its
										  * batch keyed to the aggregate's
										  * scan slot below.  The leaf is
										  * found after the relation
										  * extraction above ran, so the
										  * local `relation` is stale there -
										  * the chain arm must come first. */
										 state->scan != NULL ?
										 RelationGetDescr(relation) :
										 state->motion_leaf != NULL ?
										 ExecGetResultType((PlanState *) state->motion_leaf->motion) :
										 state->input != NULL ?
										 ExecGetResultType(state->input) :
										 ExecGetResultType(outerPlanState(state->hj)) :
										 state->scan != NULL ?
										 RelationGetDescr(relation) :
										 state->agg != NULL ?
										 state->agg->ss.ss_ScanTupleSlot->tts_tupleDescriptor :
										 state->wagg != NULL ?
										 /* the sort's output columns as-is */
										 ExecGetResultType((PlanState *) state->sort) :
										 /* a Motion probe leaf delivers its
										  * producer's output columns as-is */
										 ExecGetResultType(outerPlanState(state->hj)),
										 VECTOR_BATCH_DEFAULT_CAPACITY,
										 state->packed_i32);
		if (state->scan != NULL &&
			(needs_row_reader || !RelationIsAoCols(relation)))
		{
			Bitmapset  *attrs = NULL;
			int			natts = RelationGetNumberOfAttributes(relation);

			/* A row slot is reused on every fetch: deform only referenced attrs. */
			state->read_attrs = MemoryContextAllocZero(estate->es_query_cxt,
											 sizeof(bool) * natts);
			pull_varattnos((Node *) scan->plan.targetlist, scan->scanrelid, &attrs);
			pull_varattnos((Node *) scan->plan.qual, scan->scanrelid, &attrs);
			/*
			 * A whole-row var arrives as attno 0 in the pulled set and reads
			 * every attribute; without this no column would be deformed and
			 * the whole-row expression would assemble an all-zero tuple.
			 */
			if (bms_is_member(0 - FirstLowInvalidHeapAttributeNumber, attrs))
			{
				for (col = 0; col < natts; col++)
					state->read_attrs[col] = true;
				bms_free(attrs);
			}
			else
			{
				/*
				 * Siblings carry their own deform sets (append_read_attrs);
				 * only this child's referenced attributes belong here.
				 */
				for (col = 0; col < natts; col++)
					state->read_attrs[col] =
						bms_is_member(col + 1 - FirstLowInvalidHeapAttributeNumber, attrs);
				bms_free(attrs);
			}
		}
		if (state->append != NULL)
		{
			int			i;

			state->append_quals = MemoryContextAllocZero(estate->es_query_cxt,
										   sizeof(VectorExprState *) * state->append->as_nplans);
			for (i = 0; i < state->append->as_nplans; i++)
			{
				SeqScanState *childscan = (SeqScanState *) state->append->appendplans[i];
				SeqScan   *childplan = (SeqScan *) childscan->ss.ps.plan;

				if (childplan->plan.qual == NIL)
					continue;
				{
					VectorExprVarMap vars = {childplan->scanrelid, NULL, 0, estate,
											 state->append_remaps != NULL ?
											 state->append_remaps[i] : NULL};

					vars.parent = &childscan->ss.ps;
					vars.allow_correlated = true;
					state->append_quals[i] = VectorExprCompile(estate->es_query_cxt,
															(Expr *) childplan->plan.qual,
															state->batch, &vars);
					if (state->append_quals[i] == NULL)
						elog(ERROR, "vector region could not compile its append qual");
				}
			}
			state->qual = state->append_quals[0];
		}
		else if (state->scan != NULL && scan->plan.qual != NIL)
		{
			VectorExprVarMap vars = {scan->scanrelid, NULL, 0, estate};

			vars.parent = &state->css.ss.ps;
			vars.allow_correlated = (state->append == NULL);
			state->qual = VectorExprCompile(estate->es_query_cxt,
											(Expr *) scan->plan.qual,
											state->batch, &vars);
			if (state->qual == NULL)
				elog(ERROR, "vector region could not compile its scan qual");
		}
		/*
		 * Projection entries of the scan targetlist (ORCA keeps computed
		 * expressions there): one compiled step per output column, NULL for
		 * plain columns.
		 */
		if (state->scan != NULL && state->agg == NULL &&
			state->hj == NULL && state->wagg == NULL)
		{
			VectorExprVarMap vars = {scan->scanrelid, NULL, 0, estate};

			vars.parent = &state->css.ss.ps;
			vars.allow_correlated = true;
			col = 0;
			foreach(lc, scan->plan.targetlist)
			{
				TargetEntry *te = (TargetEntry *) lfirst(lc);

				if (state->output_attnos[col] == -1)
				{
					int16		typlen;
					bool		typbyval;

					if (state->proj == NULL)
						state->proj = MemoryContextAllocZero(estate->es_query_cxt,
											  sizeof(VectorExprState *) * state->output_ncols);
					state->proj[col] = VectorExprCompile(estate->es_query_cxt,
														 te->expr,
														 state->batch, &vars);
					if (state->proj[col] == NULL)
						elog(ERROR, "vector region could not compile its projection");
					/* a computed by-ref output can balloon the batch's
					 * varlena payload: fill adaptively (see fill_rows) */
					get_typlenbyval(exprType((Node *) te->expr),
									&typlen, &typbyval);
					if (!typbyval)
						state->fill_adaptive = true;
				}
				col++;
			}
			if (state->fill_adaptive)
				state->fill_rows = Min(VECTOR_BATCH_DEFAULT_CAPACITY, 32);
		}
		if (state->sort != NULL && state->wagg == NULL)
		{
			/* the sort consumes and produces the join output columns as-is */
			int			ncols = ExecGetResultType(outerPlanState(state->sort))->natts;
			int			i;

			state->sort_attnos = MemoryContextAlloc(estate->es_query_cxt,
											 sizeof(int) * Max(ncols, 1));
			for (i = 0; i < ncols; i++)
				state->sort_attnos[i] = i;
		}
		if (state->agg != NULL)
		{
			/*
			 * A NULL batch aggregate is not fatal: the argument
			 * expressions of some shapes (an aggregate nested in a
			 * correlated-subquery build chain) pass the plan-time
			 * acceptance but not the batch compiler.  The region then
			 * runs the standard aggregate executor row-wise (see
			 * VectorRegionExec and VectorRegionAggOutputBatch).  The same
			 * holds for a region whose input the region itself drives
			 * row-wise - a nestloop, a merge join, a material: their
			 * input batch is never filled, so the batch aggregate stays
			 * NULL and the standard executor drives the child.
			 */
			bool		rowwise_input = state->nestloop != NULL ||
				state->mergejoin != NULL ||
				state->material != NULL || state->unique != NULL ||
				state->nl_proxy != NULL ||
				/* a declined sorted-aggregate shape leaves the native
				 * Sort node as the row-wise input: its sort keys are
				 * expressions the batch feed cannot re-sort by */
				(state->input != NULL && IsA(state->input, SortState)) ||
				/* a sorted aggregate whose Sort the region did not take
				 * (a non-pass-through sort over a motion leaf) must not
				 * read the raw motion order: the grouping and the ordered
				 * gather above both rely on sorted input */
				(state->sort == NULL &&
				 ((Agg *) state->agg->ss.ps.plan)->aggstrategy == AGG_SORTED &&
				 state->input != NULL && IsA(state->input, MotionState)) ||
				/* the taken sorted-aggregate shape whose sort keys are
				 * expressions (a grouping key like s.id % 3): the batch
				 * feed sorts by region columns, the sorted grouping
				 * needs the key expression materialized - every row
				 * would compare as a new group */
				(state->sort != NULL &&
				 !VectorRegionSortIsPassthrough(state->sort));

			if (!rowwise_input)
				state->vagg = VectorAggCreate(estate->es_query_cxt, state->agg,
											  VectorRegionInputBatch(state));

			{
				uint64		grantKB = estate->es_plannedstmt != NULL &&
					estate->es_plannedstmt->query_mem > 0 ?
					estate->es_plannedstmt->query_mem / 1024 : 0;

				if (grantKB > 0)
				{
					RegionMemoryBumpContext ctx;

					exec_init_plan_tree_base(&ctx.base, estate->es_plannedstmt);
					ctx.nblocking = 0;
					VectorRegionCountBlockingWalker(
						(Node *) linitial(cscan->custom_plans), &ctx);
					ctx.shareKB = grantKB / Max(1, ctx.nblocking);
					VectorRegionBumpMemoryWalker(
						(Node *) linitial(cscan->custom_plans), &ctx);
				}
			}
		}
		if (state->wagg != NULL)
		{
			/*
			 * NULL is legitimate: a shape the plan gate accepted but the
			 * batch machinery cannot cover (an argument expression or
			 * output column with no batch source).  The executor then
			 * drives the wrapped window node row-wise.
			 */
			state->vwin = VectorWindowAggCreate(estate->es_query_cxt,
												state->wagg, state->sort,
												state->batch,
												state->sort_attnos);
		}

	}
}

static bool
VectorRegionReadAdapter(VectorRegionState *state)
{
	VectorBatch *batch = state->batch;
	int			nrows = 0;
	bool		exhausted = false;

	if (state->eof)
		return false;
	VectorBatchReset(batch);
	while (nrows < batch->capacity)
	{
		TupleTableSlot *slot = ExecProcNode(state->input);
		MemoryContext oldcontext;
		int			col;

		if (TupIsNull(slot))
		{
			exhausted = true;
			break;
		}
		slot_getallattrs(slot);
		if (slot->tts_nvalid != batch->ncols)
			elog(ERROR, "vector region input shape changed during execution");
		/*
		 * One context switch per row instead of one per by-ref value: the
		 * copies land in the batch's varlena context either way.
		 */
		oldcontext = MemoryContextSwitchTo(batch->varlena_context);
		for (col = 0; col < batch->ncols; col++)
		{
			Datum		value = slot->tts_values[col];
			bool		isnull = slot->tts_isnull[col];

			value = VectorBatchCopyDatumInContext(batch, col, value, isnull);
			VectorBatchSetValue(batch, col, nrows, value, isnull);
		}
		MemoryContextSwitchTo(oldcontext);
		nrows++;
		/*
		 * Lossless early stop: the unread rows stay with the child, and
		 * oversized by-ref rows (a row-executor sibling feeding huge
		 * values through) cannot push one batch past the byte budget.
		 */
		if (MemoryContextMemAllocated(batch->varlena_context, true) >
			VECTOR_BATCH_VARLENA_CAP)
			break;
	}
	VectorBatchSetRowCount(batch, nrows);
	state->position = 0;
	state->eof = exhausted;
	if (nrows == 0)
		return false;
	return true;
}

/*
 * Adaptive input over a Motion receiver for an aggregate region: batch
 * interconnect frames hand over as batches directly (VectorMotionLeafNext
 * also falls back to its embedded row adapter for plain tuple streams).
 * The source batch is stolen into the region's own batch, whose pointer
 * identity the consumption loops rely on; by-ref values keep referencing
 * the source batch's storage, which stays alive until the next pull.
 */
static bool
VectorRegionMotionInputNext(VectorRegionState *state)
{
	VectorMotionLeafState *leaf = state->motion_input;
	VectorBatch *batch;
	int			c;

	if (!VectorMotionLeafNext(leaf))
		return false;

	batch = leaf->decided == 1 ? leaf->current : leaf->row.batch;

	if (batch->nrows > state->batch->capacity)
		elog(ERROR, "vector region input batch exceeds its capacity");

	if (leaf->identity == NULL)
	{
		leaf->identity = palloc(sizeof(int) * state->batch->ncols);
		for (c = 0; c < state->batch->ncols; c++)
			leaf->identity[c] = c;
	}
	VectorBatchReset(state->batch);
	VectorBatchCopyColumns(state->batch, batch, leaf->identity);
	state->position = 0;
	return true;
}

/*
 * Read a heap or AO row scan without executing its row-at-a-time projection
 * and qual.  The table AM fills the raw scan slot; referenced attributes are
 * deformed into columns and by-ref datums are copied before the slot is reused.
 */
/* Fill a batch from a row slot stream; shared by region and build leaves. */
static bool
VectorScanRowsToBatch(VectorBatch *batch, TupleTableSlot *slot,
					  TableScanDesc scandesc, ScanDirection dir,
					  bool *read_attrs, bool *eof, int maxrows)
{
	int			nrows = 0;
	int			col;

	VectorBatchReset(batch);
	while (nrows < maxrows)
	{
		MemoryContext oldcontext;

		if (!table_scan_getnextslot(scandesc, dir, slot))
		{
			*eof = true;
			break;
		}

		/* one context switch per row instead of one per by-ref value */
		oldcontext = MemoryContextSwitchTo(batch->varlena_context);
		for (col = 0; col < batch->ncols; col++)
		{
			Datum		value;
			bool		isnull;

			if (!read_attrs[col])
				continue;
			value = slot_getattr(slot, col + 1, &isnull);
			value = VectorBatchCopyDatumInContext(batch, col, value, isnull);
			VectorBatchSetValue(batch, col, nrows, value, isnull);
		}
		MemoryContextSwitchTo(oldcontext);
		nrows++;
	}

	VectorBatchSetRowCount(batch, nrows);
	return nrows > 0;
}

static bool
VectorRegionReadRowScan(VectorRegionState *state, TableScanDesc scandesc,
						VectorBatch *batch)
{
	TupleTableSlot *slot = state->scan->ss.ss_ScanTupleSlot;
	bool	   *read_attrs = state->read_attrs;

	/* an append child with its own attribute set deforms only those */
	if (state->append != NULL &&
		state->append_read_attrs[state->append_index] != NULL)
		read_attrs = state->append_read_attrs[state->append_index];

	return VectorScanRowsToBatch(batch, slot, scandesc,
								 state->scan->ss.ps.state->es_direction,
								 read_attrs, &state->eof,
								 state->fill_rows > 0 ?
								 state->fill_rows : batch->capacity);
}

/*
 * Choose the first child to scan.  Exec pruning parameters are available
 * only at execution time, so the valid set is computed on first use (and
 * recomputed by VectorRegionRescan for nested-loop rescans).  Returns false
 * when no subplan survives pruning.
 */
static bool
append_first_valid(VectorRegionState *state)
{
	AppendState *append = state->append;
	Append	   *plan = (Append *) append->ps.plan;
	int			idx;

	if (append->as_prune_state != NULL && append->as_valid_subplans == NULL)
		append->as_valid_subplans = ExecFindMatchingSubPlans(
			append->as_prune_state, state->css.ss.ps.state,
			list_length(plan->appendplans), plan->join_prune_paramids);

	if (append->as_valid_subplans != NULL)
		idx = bms_next_member(append->as_valid_subplans, -1);
	else
		idx = 0;
	if (idx < 0)
		return false;
	state->append_index = idx;
	state->scan = (SeqScanState *) append->appendplans[idx];
	state->qual = state->append_quals[idx];
	state->eof = false;
	return true;
}

static bool
VectorRegionLeafSource(void *arg, VectorBatch **batch)
{
	VectorRegionState *state = (VectorRegionState *) arg;

	*batch = state->batch;
	if (!VectorRegionNextScanBatch(state))
		return false;
	/* the join driver walks rows itself: mark the batch fully consumed */
	state->position = state->batch->nselected;
	return true;
}

static bool
VectorHashJoinSourceNextBatch(void *arg, VectorBatch **batch)
{
	VectorHashJoinState *state = (VectorHashJoinState *) arg;

	/* NextBatch flips its shells before the fill: the post-call lookup
	 * names the shell just filled. */
	if (!VectorHashJoinNextBatch(state))
		return false;
	*batch = VectorHashJoinOutput(state);
	return true;
}

static void
VectorRowLeafDestroy(VectorRowLeafState *leaf)
{
	if (leaf == NULL)
		return;
	if (leaf->batch != NULL)
		VectorBatchDestroy(leaf->batch);
	pfree(leaf);
}

/* Free a batch share leaf and its fill batch. */
static void
VectorShareLeafDestroy(VectorShareLeafState *leaf)
{
	if (leaf == NULL)
		return;
	if (leaf->current != NULL)
		VectorBatchDestroy(leaf->current);
	pfree(leaf);
}

/* Free an adaptive motion leaf and whichever of its two paths holds data. */
static void
VectorMotionLeafDestroy(VectorMotionLeafState *leaf)
{
	if (leaf == NULL)
		return;
	if (leaf->current != NULL)
		VectorBatchDestroy(leaf->current);
	if (leaf->row.batch != NULL)
		VectorBatchDestroy(leaf->row.batch);
	pfree(leaf);
}

static bool
VectorRowLeafNext(VectorRowLeafState *leaf)
{
	VectorBatch *batch = leaf->batch;
	int			nrows = 0;
	int			col;

	if (leaf->eof)
		return false;
	VectorBatchReset(batch);
	while (nrows < batch->capacity)
	{
		TupleTableSlot *slot = ExecProcNode(leaf->input);

		if (TupIsNull(slot))
		{
			leaf->eof = true;
			break;
		}
		slot_getallattrs(slot);
		if (slot->tts_nvalid != batch->ncols)
			elog(ERROR, "vector region input shape changed during execution");
		for (col = 0; col < batch->ncols; col++)
		{
			Datum		value = slot->tts_values[col];
			bool		isnull = slot->tts_isnull[col];

			value = VectorBatchCopyDatum(batch, col, value, isnull);
			VectorBatchSetValue(batch, col, nrows, value, isnull);
		}
		nrows++;
	}
	VectorBatchSetRowCount(batch, nrows);
	return nrows > 0;
}

static bool
VectorRowLeafSource(void *arg, VectorBatch **batch)
{
	VectorRowLeafState *leaf = (VectorRowLeafState *) arg;

	*batch = leaf->batch;
	/* every call hands out one fresh batch from the row source */
	return VectorRowLeafNext(leaf);
}

static bool
VectorMotionLeafNext(void *arg)
{
	VectorMotionLeafState *leaf = (VectorMotionLeafState *) arg;

	if (leaf->decided == 2)
		return VectorRowLeafNext(&leaf->row);

	if (leaf->decided == 3)
		return false;

	{
		bool		tuples_only = false;
		Instrumentation *instr = leaf->motion->ps.instrument;
		bool		opened = false;
		VectorBatch *batch;

		/*
		 * The region drains the motion directly, so ExecProcNode's
		 * wrapper never runs; open the node's instrument here.  The
		 * per-batch windows accumulate into one cycle, so the reported
		 * loops count stays 1 (see InstrEndLoop).
		 */
		if (instr && INSTR_TIME_IS_ZERO(instr->starttime))
		{
			InstrStartNode(instr);
			opened = true;
		}
		batch = MotionStateRecvBatch(leaf->motion, &tuples_only);
		if (opened)
			InstrStopNode(instr, batch != NULL ? (uint64) batch->nrows : 0);

		if (batch == NULL)
		{
			leaf->decided = tuples_only ? 2 : 3;
			if (leaf->current != NULL)
			{
				VectorBatchDestroy(leaf->current);
				leaf->current = NULL;
			}
			return leaf->decided == 2 ? VectorRowLeafNext(&leaf->row) : false;
		}

		leaf->decided = 1;
		if (leaf->current != NULL)
			VectorBatchDestroy(leaf->current);
		leaf->current = batch;
		return true;
	}
}

/*
 * Fill the leaf's batch from the share's tuplestore.  The region
 * drains the reader directly, so ExecProcNode's wrapper never runs;
 * open the node's instrument here, with the same re-entrancy guard
 * as the other batch-node windows.  Per-batch windows accumulate
 * into one cycle, so the reported loops count stays 1.
 */
static bool
VectorShareLeafNext(void *arg)
{
	VectorShareLeafState *leaf = (VectorShareLeafState *) arg;
	VectorBatch *batch = leaf->current;
	Instrumentation *instr = leaf->sis->ss.ps.instrument;
	bool		opened = false;
	int			nrows = 0;
	int			col;

	if (leaf->eof)
		return false;
	VectorBatchReset(batch);

	if (instr && INSTR_TIME_IS_ZERO(instr->starttime))
	{
		InstrStartNode(instr);
		opened = true;
	}

	while (nrows < batch->capacity)
	{
		TupleTableSlot *slot = leaf->sis->ss.ps.ps_ResultTupleSlot;

		if (!ShareInputScanPullSlot(leaf->sis, slot))
		{
			leaf->eof = true;
			break;
		}
		slot_getallattrs(slot);
		if (slot->tts_nvalid != batch->ncols)
			elog(ERROR, "vector region input shape changed during execution");
		for (col = 0; col < batch->ncols; col++)
		{
			Datum		value = slot->tts_values[col];
			bool		isnull = slot->tts_isnull[col];

			value = VectorBatchCopyDatum(batch, col, value, isnull);
			VectorBatchSetValue(batch, col, nrows, value, isnull);
		}
		nrows++;
	}
	if (opened)
		InstrStopNode(instr, (uint64) nrows);
	VectorBatchSetRowCount(batch, nrows);
	return nrows > 0;
}

static bool
VectorShareLeafSource(void *arg, VectorBatch **batch)
{
	VectorShareLeafState *leaf = (VectorShareLeafState *) arg;

	*batch = leaf->current;
	return VectorShareLeafNext(leaf);
}

static bool
VectorMotionLeafSource(void *arg, VectorBatch **batch)
{
	VectorMotionLeafState *leaf = (VectorMotionLeafState *) arg;

	if (leaf->decided == 2)
	{
		*batch = leaf->row.batch;
		return VectorRowLeafNext(&leaf->row);
	}

	if (!VectorMotionLeafNext(arg))
		return false;
	*batch = leaf->decided == 1 ? leaf->current : leaf->row.batch;
	return true;
}

/*
 * The probe feed state for a batchable child region: the child's pulled
 * batch plus our own detached copy of it.
 */
typedef struct VectorRegionProbeFeed
{
	PlanState   *child;			/* the nested region pulled for probe batches */
	VectorBatch *copy;			/* our own batch; values stolen from the child */
	int		   *identity;		/* dstcol map for VectorBatchCopyColumns */
	MemoryContext context;		/* where the copy batch is allocated */
} VectorRegionProbeFeed;

/*
 * Pull-convention probe feed over a child region's output batches.  Each
 * pull detaches the child's batch into our own storage: the child resets
 * its batch on its next pull, and a chained region's rows reference the
 * grandchild's storage two stolen-by-reference hops deep, so handing the
 * child's batch out directly leaves the probe reading recycled memory
 * (SIGSEGV on an -O2 build; at -O0 the recycled bytes happen to stay
 * intact, which masked this in early testing).
 */
static bool
VectorRegionProbeSourceFeed(void *arg, VectorBatch **batch)
{
	VectorRegionProbeFeed *feed = (VectorRegionProbeFeed *) arg;
	VectorBatch  *src;

	/*
	 * The pull returns true with a NULL batch at the child's EOF: that is
	 * this feed's EOF too.
	 */
	if (!VectorRegionPullOutputBatch(feed->child, &src) || src == NULL)
		return false;

	if (feed->copy == NULL)
	{
		int			c;

		feed->copy = VectorBatchCreate(feed->context, src->tupdesc,
									   src->capacity, false);
		feed->identity = palloc(sizeof(int) * src->ncols);
		for (c = 0; c < src->ncols; c++)
			feed->identity[c] = c;
	}

	VectorBatchReset(feed->copy);

	/*
	 * Steal the values wholesale (VectorBatchCopyColumns memcpys the flat
	 * by-value arrays and the by-reference datum pointers): the child's
	 * storage stays put until the child's next reset, and this feed's
	 * consumer drains the copy before feeding pulls again.
	 */
	VectorBatchCopyColumns(feed->copy, src, feed->identity);

	feed->copy->nrows = src->nrows;
	feed->copy->nselected = src->nselected;
	*batch = feed->copy;
	return true;
}

static VectorHashJoinState *
VectorRegionCreateJoinChain(VectorRegionState *region, HashJoinState *hj,
							bool detach_inplace_source)
{
	PlanState  *outer = outerPlanState(hj);
	VectorHashJoinState *outer_join = NULL;
	VectorHashJoinSourceNext source = VectorRegionLeafSource;
	void	   *source_arg = region;
	VectorHashJoinState *vhj;

	if (!VectorHashJoinPlanIsSupported((HashJoin *) hj->js.ps.plan))
		return NULL;
	if (IsA(outer, HashJoinState))
	{
		outer_join = VectorRegionCreateJoinChain(region, (HashJoinState *) outer,
												 detach_inplace_source);
		if (outer_join == NULL)
			return NULL;
		source = VectorHashJoinSourceNextBatch;
		source_arg = outer_join;
	}
	else if (IsA(outer, SeqScanState))
		region->scan = (SeqScanState *) outer;
	else if (IsA(outer, MotionState))
	{
		region->motion_leaf = MemoryContextAllocZero(region->css.ss.ps.state->es_query_cxt,
													 sizeof(VectorMotionLeafState));
		region->motion_leaf->motion = (MotionState *) outer;
		region->motion_leaf->row.input = outer;
		region->motion_leaf->row.batch = VectorBatchCreate(region->css.ss.ps.state->es_query_cxt,
														   ExecGetResultType(outer),
														   VECTOR_BATCH_DEFAULT_CAPACITY,
														   false);
		source = VectorMotionLeafSource;
		source_arg = region->motion_leaf;
	}
	else if (IsA(outer, ShareInputScanState))
	{
		/*
		 * A share reader as the probe leaf: drain its tuplestore in
		 * batches through ShareInputScanPullSlot.  The reader's own
		 * handshake and squelch rules stay untouched.
		 */
		region->share_leaf = MemoryContextAllocZero(region->css.ss.ps.state->es_query_cxt,
													sizeof(VectorShareLeafState));
		region->share_leaf->sis = (ShareInputScanState *) outer;
		region->share_leaf->current = VectorBatchCreate(region->css.ss.ps.state->es_query_cxt,
														ExecGetResultType(outer),
														VECTOR_BATCH_DEFAULT_CAPACITY,
														false);
		source = VectorShareLeafSource;
		source_arg = region->share_leaf;
	}
	else if (IsA(outer, CustomScanState) &&
			 VectorRegionProbeBatches((VectorRegionState *) outer))
	{
		/*
		 * A child region that hands out batches (a scan root or a nested
		 * join chain) feeds the probe directly.  The feed keeps its own
		 * detached copy: the child recycles its batch on its next pull,
		 * and a chained region's output references the grandchild's
		 * storage through stolen-by-reference hops, so handing the
		 * child's batch out directly would leave the parent's probe
		 * reading recycled memory.
		 */
		VectorRegionProbeFeed *feed = MemoryContextAllocZero(
			region->css.ss.ps.state->es_query_cxt,
			sizeof(VectorRegionProbeFeed));
		feed->child = outer;
		feed->context = region->css.ss.ps.state->es_query_cxt;
		source = VectorRegionProbeSourceFeed;
		source_arg = feed;
	}
	else if (IsA(outer, CustomScanState))
	{
		region->row_leaf = MemoryContextAllocZero(region->css.ss.ps.state->es_query_cxt,
												  sizeof(VectorRowLeafState));
		region->row_leaf->input = outer;
		region->row_leaf->batch = VectorBatchCreate(region->css.ss.ps.state->es_query_cxt,
													ExecGetResultType(outer),
													VECTOR_BATCH_DEFAULT_CAPACITY,
													false);
		source = VectorRowLeafSource;
		source_arg = region->row_leaf;
	}
	else
		return NULL;
	vhj = VectorHashJoinCreateBatch(region->css.ss.ps.state->es_query_cxt,
									hj, source, source_arg, outer_join,
									true,
									detach_inplace_source);
	if (vhj == NULL)
	{
		VectorHashJoinDestroy(outer_join);
		VectorRowLeafDestroy(region->row_leaf);
		region->row_leaf = NULL;
		if (region->motion_leaf != NULL)
		{
			if (region->motion_leaf->current != NULL)
				VectorBatchDestroy(region->motion_leaf->current);
			VectorBatchDestroy(region->motion_leaf->row.batch);
			pfree(region->motion_leaf);
			region->motion_leaf = NULL;
		}
	}
	return vhj;
}

static bool
VectorRegionInitJoinChain(VectorRegionState *state,
						  bool detach_inplace_source)
{
	VectorHashJoinState *vhj =
		VectorRegionCreateJoinChain(state, state->hj, detach_inplace_source);

	if (vhj == NULL)
		return false;
	state->join_batch = VectorHashJoinOutput(vhj);
	state->nested_batches = true;
	state->vhj = vhj;
	return true;
}

/*
 * A Sort the region may drive itself between the aggregate and the join
 * chain: a plain pass-through of its input, so the aggregate reads the join
 * output columns unchanged.  Junk entries (sort keys) are fine; anything
 * computed in the targetlist is not.
 */
static bool
VectorRegionSortIsPassthrough(SortState *sort)
{
	Sort	   *plan = (Sort *) sort->ss.ps.plan;
	ListCell   *lc;
	int			ncols = 0;
	int			i;
	bool		result;

	if (plan->plan.qual != NIL)
		return false;

	/*
	 * Every sort key must land on a real output column: the region sorts
	 * its batch by column numbers, and a key the planner parked in a
	 * resjunk entry (a grouping expression like c1 % 3) has no batch
	 * column behind it - the input would reach a sorted aggregate
	 * ungrouped, every row its own group.
	 */
	for (i = 0; i < plan->numCols; i++)
	{
		AttrNumber	resno = plan->sortColIdx[i];
		TargetEntry *te = NULL;
		ListCell   *tlc;

		foreach(tlc, plan->plan.targetlist)
		{
			te = lfirst_node(TargetEntry, tlc);

			if (te->resno == resno)
				break;
			te = NULL;
		}
		if (te == NULL || te->resjunk)
			return false;
		/*
		 * The sort key must be a plain output column, not an expression
		 * computed on the fly (a grouping key like c1 % 3): the region
		 * sorts its batch by column numbers, and a sorted aggregate fed
		 * from such a sort would see its grouping key unmaterialized -
		 * the boundary check reads a stale slot column and splits every
		 * row into its own group.
		 */
		if (!IsA(te->expr, Var))
			return false;
	}

	foreach(lc, plan->plan.targetlist)
	{
		TargetEntry *te = lfirst_node(TargetEntry, lc);
		Var		   *var;

		if (te->resjunk)
			continue;
		if (!IsA(te->expr, Var))
			return false;
		var = (Var *) te->expr;
		if (var->varno != OUTER_VAR || var->varattno != te->resno)
			return false;
		ncols++;
	}
	result = ncols == ExecGetResultType(outerPlanState(sort))->natts;
	return result;
}

static void
VectorBuildScanDestroy(VectorBuildScanState *vs)
{
	if (vs == NULL)
		return;
	if (vs->qual != NULL)
		VectorExprDestroy(vs->qual);
	if (vs->context != NULL)
		MemoryContextDelete(vs->context);	/* owns batch and read_attrs */
	pfree(vs);
}

static VectorBuildScanState *
VectorBuildScanCreate(VectorRegionState *region, SeqScanState *scan,
					  EState *estate)
{
	VectorBuildScanState *vs;
	Relation	relation = scan->ss.ss_currentRelation;
	SeqScan    *plan = (SeqScan *) scan->ss.ps.plan;
	MemoryContext oldcontext;
	Bitmapset  *attrs = NULL;
	int			natts = RelationGetNumberOfAttributes(relation);
	int			a;

	if (!RelationIsAoCols(relation))
		return NULL;			/* batch reads only for AOCS in the build leaf */

	vs = MemoryContextAllocZero(estate->es_query_cxt, sizeof(VectorBuildScanState));
	vs->context = AllocSetContextCreate(estate->es_query_cxt,
										"Vector Build Scan",
										ALLOCSET_DEFAULT_MINSIZE,
										ALLOCSET_DEFAULT_INITSIZE,
										ALLOCSET_DEFAULT_MAXSIZE);
	vs->scan = scan;
	oldcontext = MemoryContextSwitchTo(vs->context);
	vs->batch = VectorBatchCreate(vs->context, RelationGetDescr(relation),
								  VECTOR_BATCH_DEFAULT_CAPACITY,
								  plan->plan.qual == NIL ||
								  VectorExprPackedI32QualIsSupported(
									  (Expr *) plan->plan.qual));

	vs->read_attrs = MemoryContextAllocZero(vs->context, sizeof(bool) * natts);
	pull_varattnos((Node *) plan->plan.targetlist, plan->scanrelid, &attrs);
	pull_varattnos((Node *) plan->plan.qual, plan->scanrelid, &attrs);
	while ((a = bms_first_member(attrs)) > 0)
	{
		a += FirstLowInvalidHeapAttributeNumber;
		if (a > 0 && a <= natts)
			vs->read_attrs[a - 1] = true;
	}
	bms_free(attrs);

	if (plan->plan.qual != NIL)
	{
		VectorExprVarMap vars = {plan->scanrelid, NULL, 0, estate};

		vars.parent = &scan->ss.ps;
		vars.allow_correlated = false;
		vs->qual = VectorExprCompile(vs->context, (Expr *) plan->plan.qual,
									 vs->batch, &vars);
		if (vs->qual == NULL)
		{
			MemoryContextSwitchTo(oldcontext);
			VectorBuildScanDestroy(vs);
			return NULL;
		}
	}

	MemoryContextSwitchTo(oldcontext);
	return vs;
}

static bool
VectorBuildScanNext(VectorBuildScanState *vs)
{
	TableScanDesc scandesc;

	for (;;)
	{
		if (vs->eof)
			return false;
		scandesc = vs->scan->ss.ss_currentScanDesc;
		if (scandesc == NULL)
		{
			MemoryContext oldcontext = MemoryContextSwitchTo(vs->context);

			scandesc = table_beginscan_es(vs->scan->ss.ss_currentRelation,
										  vs->scan->ss.ps.state->es_snapshot,
										  ((SeqScan *) vs->scan->ss.ps.plan)->plan.targetlist,
										  ((SeqScan *) vs->scan->ss.ps.plan)->plan.qual,
										  NULL, NULL);
			vs->scan->ss.ss_currentScanDesc = scandesc;
			MemoryContextSwitchTo(oldcontext);
		}
		{
			bool		got;
			Instrumentation *instr = vs->scan->ss.ps.instrument;

			if (instr)
				InstrStartNode(instr);
			got = aocs_getnext_batch((AOCSScanDesc) scandesc, vs->batch);
			if (instr)
				InstrStopNode(instr, got ? (uint64) vs->batch->nrows : 0);
			if (!got)
			{
				vs->eof = true;
				return false;
			}
		}
		VectorExprFilter(vs->batch, vs->qual);
		if (vs->batch->nselected > 0)
			return true;
	}
}

static bool
VectorBuildLeafSource(void *arg, VectorBatch **batch)
{
	VectorBuildScanState *vs = (VectorBuildScanState *) arg;

	*batch = vs->batch;
	/* every call hands out one fresh scan batch */
	return VectorBuildScanNext(vs);
}

/*
 * The build side of the top join is a Hash over a join chain; when that
 * chain's probe side is batchable, run it batch-wise and feed the hash build
 * from its output batches instead of MultiExecHash's row-wise pull.
 */
/*
 * Whether a child region hands its output to the parent as batches: true
 * for a nested join chain (its join batches are the region output) and
 * for a scan root whose output columns map as-is; false for everything
 * the executor's pull declines to the row-wise adapter.  This mirrors
 * VectorRegionPullOutputBatch's own acceptance, minus the node-type
 * checks, so the two can never disagree mid-stream.
 */
static bool
VectorRegionProbeBatches(VectorRegionState *state)
{
	int			col;

	/*
	 * An EXPLAIN_ONLY init creates no batch; decline before any of the
	 * checks below could dereference state->batch.
	 */
	if (state->explain_only)
		return false;
	/*
	 * A hashed (non-sorted) aggregate hands its groups out batch-wise
	 * through VectorAggNext's projection: the probe feed of a parent
	 * region stays batched end to end.  Sorted aggregates drive their
	 * sorted input row by row and stay declined.
	 */
	if (state->agg != NULL && state->vagg != NULL &&
		state->agg->aggstrategy != AGG_SORTED)
		return true;
	/*
	 * An aggregate or sort consumes the join batches and outputs rows: the
	 * region hands no batches out.  This check must stay ahead of the
	 * nested_batches shortcut to mirror VectorRegionPullOutputBatch, whose
	 * own aggregate check precedes its nested_batches branch: an agg-root
	 * join chain (an aggregate over a hash join as a probe leaf) accepted
	 * here sent the probe feed into a false (no-batch-region) return that
	 * the feed reads as EOF, dropping the whole probe side.
	 */
	if (state->agg != NULL || state->sort != NULL)
		return false;
	if (state->nested_batches)
		return true;
	if (state->hj != NULL || state->nestloop != NULL ||
		state->mergejoin != NULL || state->material != NULL ||
		state->unique != NULL ||
		state->scan == NULL || state->append != NULL ||
		state->limit != NULL || state->packed_i32 ||
		state->motion_leaf != NULL || state->row_leaf != NULL)
		return false;
	if (state->proj != NULL)
		return false;
	if (state->output_ncols > state->batch->ncols)
		return false;
	for (col = 0; col < state->output_ncols; col++)
	{
		if (state->output_attnos[col] != col)
			return false;
	}
	return true;
}

static bool
VectorRegionOutputBatchable(VectorRegionState *state)
{
	int			col;

	/*
	 * An EXPLAIN_ONLY init creates no batch; decline before any of the
	 * checks below could dereference state->batch.
	 */
	if (state->explain_only)
		return false;
	/*
	 * A fast-table aggregate hands its groups out batch-wise through
	 * VectorRegionAggOutputBatch: the hash build feeds from its batches
	 * instead of pulling row output one slot at a time.
	 */
	if (state->agg != NULL && state->vagg != NULL &&
		VectorAggFastTableActive(state->vagg))
		return true;
	/* an aggregate or sort consumes the join batches: row-wise output */
	if (state->agg != NULL || state->sort != NULL)
		return false;
	if (state->nested_batches)
		return true;
	if (state->hj != NULL || state->nestloop != NULL ||
		state->mergejoin != NULL || state->material != NULL ||
		state->unique != NULL ||
		state->scan == NULL || state->append != NULL ||
		state->limit != NULL || state->packed_i32 ||
		state->motion_leaf != NULL || state->row_leaf != NULL)
		return false;
	/* computed projections do not materialize into batch columns */
	if (state->proj != NULL)
		return false;
	/* the motion output columns must be the batch columns as-is; a batch
	 * wider than the output is a fine prefix, but an output column with no
	 * batch column behind it (e.g. a void column from a nested-loop inner)
	 * must fall back to the row-wise output */
	if (state->output_ncols > state->batch->ncols)
		return false;
	/* the output columns must be the batch columns as-is */
	for (col = 0; col < state->output_ncols; col++)
	{
		if (state->output_attnos[col] != col)
			return false;
	}
	return true;
}

/* Pull-convention feed over a nested build join's output batches. */
static bool
VectorBuildChainSourceNext(void *arg, VectorBatch **batch)
{
	VectorHashJoinState *state = (VectorHashJoinState *) arg;

	if (!VectorHashJoinNextBatch(state))
	{
		*batch = NULL;
		return true;
	}
	*batch = VectorHashJoinOutput(state);
	return true;
}

/* Pull-convention feed straight from a region's native output batches. */
static bool
VectorRegionBuildSourceNext(void *arg, VectorBatch **batch)
{
	(void) VectorRegionPullOutputBatch((PlanState *) arg, batch);
	return *batch != NULL;
}

static VectorHashJoinState *
VectorRegionCreateBuildChain(VectorRegionState *region, HashJoinState *hj)
{
	PlanState  *outer = outerPlanState(hj);
	VectorHashJoinState *outer_join = NULL;
	VectorHashJoinSourceNext source;
	void	   *source_arg;
	VectorHashJoinState *vhj;

	if (!VectorHashJoinPlanIsSupported((HashJoin *) hj->js.ps.plan))
		return NULL;
	if (IsA(outer, HashJoinState))
	{
		outer_join = VectorRegionCreateBuildChain(region, (HashJoinState *) outer);
		if (outer_join == NULL)
			return NULL;
		source = VectorHashJoinSourceNextBatch;
		source_arg = outer_join;
	}
	else if (IsA(outer, SeqScanState))
	{
		region->build_scan = VectorBuildScanCreate(region, (SeqScanState *) outer,
												   region->css.ss.ps.state);
		if (region->build_scan == NULL)
			return NULL;
		source = VectorBuildLeafSource;
		source_arg = region->build_scan;
	}
	else if (IsA(outer, MotionState))
	{
		/*
		 * Adaptive leaf: the sender above the child region ships batch
		 * interconnect frames when it can and plain tuples otherwise;
		 * VectorMotionLeafSource decodes either.  A row-only leaf here
		 * would silently drop a sender's whole batch stream.
		 */
		region->build_motion_leaf = MemoryContextAllocZero(
			region->css.ss.ps.state->es_query_cxt,
			sizeof(VectorMotionLeafState));
		region->build_motion_leaf->motion = (MotionState *) outer;
		region->build_motion_leaf->row.input = outer;
		region->build_motion_leaf->row.batch = VectorBatchCreate(
			region->css.ss.ps.state->es_query_cxt,
			ExecGetResultType(outer),
			VECTOR_BATCH_DEFAULT_CAPACITY,
			false);
		source = VectorMotionLeafSource;
		source_arg = region->build_motion_leaf;
	}
	else if (IsA(outer, ShareInputScanState))
	{
		/*
		 * A share reader as the build leaf: same batch drain as the
		 * probe side.
		 */
		region->build_share_leaf = MemoryContextAllocZero(
			region->css.ss.ps.state->es_query_cxt,
			sizeof(VectorShareLeafState));
		region->build_share_leaf->sis = (ShareInputScanState *) outer;
		region->build_share_leaf->current = VectorBatchCreate(
			region->css.ss.ps.state->es_query_cxt,
			ExecGetResultType(outer),
			VECTOR_BATCH_DEFAULT_CAPACITY,
			false);
		source = VectorShareLeafSource;
		source_arg = region->build_share_leaf;
	}
	else if (IsA(outer, CustomScanState))
	{
		region->build_row_leaf = MemoryContextAllocZero(
			region->css.ss.ps.state->es_query_cxt,
			sizeof(VectorRowLeafState));
		region->build_row_leaf->input = outer;
		region->build_row_leaf->batch = VectorBatchCreate(
			region->css.ss.ps.state->es_query_cxt,
			ExecGetResultType(outer),
			VECTOR_BATCH_DEFAULT_CAPACITY,
			false);
		source = VectorRowLeafSource;
		source_arg = region->build_row_leaf;
	}
	else
		return NULL;
	vhj = VectorHashJoinCreateBatch(region->css.ss.ps.state->es_query_cxt,
									hj, source, source_arg, outer_join,
									false, false);
	if (vhj == NULL)
	{
		VectorHashJoinDestroy(outer_join);
		VectorBuildScanDestroy(region->build_scan);
		region->build_scan = NULL;
		VectorRowLeafDestroy(region->build_row_leaf);
		region->build_row_leaf = NULL;
		VectorShareLeafDestroy(region->build_share_leaf);
		region->build_share_leaf = NULL;
	}
	return vhj;
}

static void
VectorRegionInitBuildChain(VectorRegionState *state)
{
	PlanState  *hash = innerPlanState(state->hj);
	PlanState  *child;
	VectorHashJoinState *build;

	if (!IsA(hash, HashState))
		return;
	child = outerPlanState(hash);
	if (IsA(child, HashJoinState))
	{
		build = VectorRegionCreateBuildChain(state, (HashJoinState *) child);
		if (build == NULL)
		{
			/* the leaf may have been created before a deeper failure */
			VectorBuildScanDestroy(state->build_scan);
			state->build_scan = NULL;
			VectorRowLeafDestroy(state->build_row_leaf);
			state->build_row_leaf = NULL;
			VectorMotionLeafDestroy(state->build_motion_leaf);
			state->build_motion_leaf = NULL;
			VectorShareLeafDestroy(state->build_share_leaf);
			state->build_share_leaf = NULL;
			return;
		}
		VectorHashJoinSetBuildSource(state->vhj,
									 VectorBuildChainSourceNext, build);
		state->build_vhj = build;
	}
	else if (IsA(child, MotionState))
	{
		/*
		 * The build side is a Motion receiver: use the adaptive leaf, the
		 * same one the probe chain uses.  A batch interconnect stream hands
		 * over as batches (the wire's columns are the motion's output as-is,
		 * which VectorHashBuildFromBatches reads directly); a plain tuple
		 * stream falls back to the embedded row adapter.
		 */
		state->build_motion_leaf = MemoryContextAllocZero(
			state->css.ss.ps.state->es_query_cxt,
			sizeof(VectorMotionLeafState));
		state->build_motion_leaf->motion = (MotionState *) child;
		state->build_motion_leaf->row.input = child;
		state->build_motion_leaf->row.batch = VectorBatchCreate(
			state->css.ss.ps.state->es_query_cxt,
			ExecGetResultType(child),
			VECTOR_BATCH_DEFAULT_CAPACITY,
			false);
		VectorHashJoinSetBuildSource(state->vhj,
									 VectorMotionLeafSource,
									 state->build_motion_leaf);
	}
	else if (IsA(child, CustomScanState) &&
			 ((CustomScanState *) child)->methods == &vector_region_exec_methods &&
			 VectorRegionOutputBatchable((VectorRegionState *) child))
	{
		/*
		 * The build side is a region that produces output batches
		 * natively: feed the hash build straight from them instead of
		 * MultiExecHash pulling the region's row output one slot at a
		 * time.  The batchable gate must match VectorRegionPullOutput-
		 * Batch's own decline conditions, or a mid-stream decline would
		 * end the feed as an empty build.
		 */
		VectorHashJoinSetBuildSource(state->vhj,
									 VectorRegionBuildSourceNext, child);
	}
}

static VectorBatch *
VectorRegionInputBatch(VectorRegionState *state)
{
	return state->nested_batches ? state->join_batch : state->batch;
}

static bool
VectorRegionNextBatch(VectorRegionState *state)
{
	if (state->nested_batches)
	{
		if (state->join_position < state->join_batch->nselected)
			return true;
		/*
		 * Reset the cursor only after a successful pull: the join chain has
		 * reached EOF, and a stale zero cursor would replay the final batch
		 * once per output row.
		 */
		if (!VectorHashJoinNextBatch(state->vhj))
			return false;
		/* the machine flips its shells before the fill, so the post-call
		 * lookup names the shell just filled */
		state->join_batch = VectorHashJoinOutput(state->vhj);
		state->join_position = 0;
		return true;
	}
	return VectorRegionNextScanBatch(state);
}

static bool
VectorRegionNextScanBatch(VectorRegionState *state)
{
	CustomScanState *node = &state->css;

	/*
	 * A batch already in hand must be finished first: the row-wise consumers
	 * (the hash join driver) call this per row, and the adapter path must
	 * not pull fresh input while rows of the current batch remain.
	 */
	if (state->position < state->batch->nselected)
		return true;

	/*
	 * A nested join chain never pulls the row adapter: its Begin-time input
	 * pointer (the top join's outer child) is stale once the chain init
	 * succeeded - the chain's true leaf is state->scan below (a scan-leaf
	 * chain is the only shape that reaches this point nested; the motion,
	 * row-leaf and child-region leaf sources bypass this function).  Letting
	 * the adapter see the stale pointer re-executed the whole chain row-wise
	 * from the top join while the vector machine probed its output.
	 */
	if (state->input != NULL && !state->nested_batches)
	{
		if (state->motion_input != NULL)
			return VectorRegionMotionInputNext(state);
		return VectorRegionReadAdapter(state);
	}

	for (;;)
	{
		if (state->append != NULL && state->append_index < 0 &&
			!append_first_valid(state))
			return false;
		while (!state->eof)
		{
			TableScanDesc scandesc;
			VectorBatch *fill = state->batch;
			bool		remapped = false;

			scandesc = state->scan->ss.ss_currentScanDesc;
			if (scandesc == NULL)
			{
				MemoryContext oldcontext = MemoryContextSwitchTo(node->ss.ps.state->es_query_cxt);

				scandesc = table_beginscan_es(state->scan->ss.ss_currentRelation,
											  node->ss.ps.state->es_snapshot,
											  state->scan->ss.ps.plan->targetlist,
											  state->scan->ss.ps.plan->qual,
											  NULL, NULL);
				state->scan->ss.ss_currentScanDesc = scandesc;
				MemoryContextSwitchTo(oldcontext);
			}

			if (state->append_dstcols != NULL &&
				state->append_dstcols[state->append_index] != NULL)
			{
				/* a divergent child fills its own batch; columns move over */
				fill = state->append_batches[state->append_index];
				remapped = true;
			}

			if (RelationIsAoCols(state->scan->ss.ss_currentRelation))
			{
				bool		got;
				Instrumentation *instr = state->scan->ss.ps.instrument;

				/* the region drives the leaf directly, so ExecProcNode's
				 * instrumentation never runs; approximate it per batch */
				if (instr)
					InstrStartNode(instr);
				got = aocs_getnext_batch((AOCSScanDesc) scandesc, fill);
				if (instr)
					InstrStopNode(instr, got ? (uint64) fill->nrows : 0);
				if (!got)
				{
					state->eof = true;
					break;
				}
			}
			else if (!VectorRegionReadRowScan(state, scandesc, fill))
				break;
			if (remapped)
			{
				VectorBatchReset(state->batch);
				VectorBatchCopyColumns(state->batch, fill,
									   state->append_dstcols[state->append_index]);
			}
			state->position = 0;
			VectorExprFilter(state->batch, state->qual);
			/* A row scan can discover EOF while filling its final partial batch. */
			if (state->batch->nselected > 0)
				return true;
		}

		if (state->append == NULL)
			return false;
		if (state->append->as_valid_subplans != NULL)
			state->append_index = bms_next_member(state->append->as_valid_subplans,
											  state->append_index);
		else
			state->append_index++;
		if (state->append_index < 0)
		{
			/* no more children: park at the end, do not restart the append */
			state->append_index = state->append->as_nplans;
			return false;
		}
		if (state->append_index >= state->append->as_nplans)
			return false;
		state->scan = (SeqScanState *) state->append->appendplans[state->append_index];
		state->qual = state->append_quals[state->append_index];
		state->position = 0;
		state->eof = false;
	}
}

static void
VectorRegionSortInput(VectorRegionState *state, const int *sort_attnos)
{
	ScanDirection dir = state->css.ss.ps.state->es_direction;
	VectorBatch *input = VectorRegionInputBatch(state);
	int		   *cursor = state->nested_batches ? &state->join_position : &state->position;

	if (state->sort->sort_Done)
		return;
	state->css.ss.ps.state->es_direction = ForwardScanDirection;
	/*
	 * Park the cursor at the in-hand batch's end: after a sort restart
	 * (fallback or rescan) the in-hand batch is the previous output batch,
	 * whose by-ref values point into the sort's own (recycled) storage.
	 * Leaving the cursor inside it would hand that dead batch back as
	 * sort input; the first NextBatch below must fill a fresh one.
	 */
	if (state->nested_batches)
	{
		if (state->join_batch != NULL)
			state->join_position = state->join_batch->nselected;
	}
	else
		state->position = state->batch->nselected;
	while (VectorRegionNextBatch(state))
	{
		/* re-read per iteration: the chain machine flips its ping-pong
		 * shells per call, so each handed-out batch is a new pointer */
		input = VectorRegionInputBatch(state);
		VectorSortPutBatch(state->sort, input, sort_attnos);
		*cursor = input->nselected;
	}
	VectorSortFinish(state->sort);
	state->css.ss.ps.state->es_direction = dir;
}

static TupleTableSlot *
VectorRegionMaterialOuter(PlanState *pstate)
{
	VectorNestLoopProxy *proxy = (VectorNestLoopProxy *) pstate;
	VectorRegionState *state = proxy->region;
	TupleTableSlot *slot = state->mat_slot;
	int			row;
	int			col;

	ExecClearTuple(slot);
	if (!VectorRegionNextBatch(state))
		return slot;
	row = VectorBatchSelectedRow(state->batch, state->position++);
	for (col = 0; col < state->output_ncols; col++)
	{
		int			attno = state->output_attnos[col];

		Assert(attno >= 0);	/* simple scan targetlist */
		slot->tts_values[col] = VectorBatchGetDatum(state->batch, attno, row);
		slot->tts_isnull[col] = VectorBatchIsNull(state->batch, attno, row);
	}
	slot->tts_nvalid = state->output_ncols;
	return ExecStoreVirtualTuple(slot);
}

static TupleTableSlot *
VectorRegionNestLoopOuter(PlanState *pstate)
{
	VectorNestLoopProxy *proxy = (VectorNestLoopProxy *) pstate;
	VectorRegionState *state = proxy->region;
	TupleTableSlot *slot = state->nl_slot;
	int			row;
	int			col;

	ExecClearTuple(slot);
	if (!VectorRegionNextBatch(state))
		return slot;
	row = VectorBatchSelectedRow(state->batch, state->position++);
	for (col = 0; col < state->output_ncols; col++)
	{
		int			attno = state->output_attnos[col];

		Assert(attno >= 0);	/* simple scan targetlist */
		slot->tts_values[col] = VectorBatchGetDatum(state->batch, attno, row);
		slot->tts_isnull[col] = VectorBatchIsNull(state->batch, attno, row);
	}
	slot->tts_nvalid = state->output_ncols;
	return ExecStoreVirtualTuple(slot);
}

static TupleTableSlot *
VectorRegionExec(CustomScanState *node)
{
	VectorRegionState *state = (VectorRegionState *) node;
	TupleTableSlot *slot = node->ss.ss_ScanTupleSlot;
	int			row;
	int			col;

	if (state->hj != NULL && !state->nested_batches)
	{
		for (;;)
		{
			TupleTableSlot *result;

			if (!VectorRegionNextBatch(state))
				return VectorHashJoinFinish(state->vhj);
			if (VectorHashJoinInProgress(state->vhj))
				result = VectorHashJoinContinue(state->vhj);
			else
				result = VectorHashJoinNextRow(state->vhj, state->batch,
										   state->position++);
			if (result != NULL)
				return result;
		}
	}

	if (state->material != NULL)
		return VectorMaterialNext(state->material, state->mat_proxy, state->mat_outer);

	if (state->nestloop != NULL)
		return VectorNestLoopNext(state->nestloop, state->nl_proxy, state->nl_outer);

	if (state->mergejoin != NULL)
	{
		VectorRegionSortInput(state, state->output_attnos);
		state->sort->ss.ps.ExecProcNode = VectorSortExec;
		return VectorMergeJoinNext(state->mergejoin);
	}

	if (state->unique != NULL)
	{
		VectorRegionSortInput(state, state->output_attnos);
		for (;;)
		{
			TupleTableSlot *input = VectorSortNext(state->sort);
			TupleTableSlot *result;

			if (TupIsNull(input))
				return input;
			result = VectorUniqueNext(state->unique, input);
			if (result != NULL)
				return result;
		}
	}

	/*
	 * A sort root rewinds through the random-access reader.  An aggregate
	 * or window region with a pass-through sort must NOT take this
	 * branch: its sort is fed with sort_attnos inside the driver below,
	 * and output_attnos is never built for it.
	 */
	if (state->sort != NULL && state->sort->randomAccess &&
		state->agg == NULL && state->wagg == NULL)
	{
		VectorRegionSortInput(state, state->output_attnos);
		return VectorSortNext(state->sort);
	}

	if (state->agg != NULL)
	{
		AggState   *agg = state->agg;
		VectorBatch *input = VectorRegionInputBatch(state);
		int		   *cursor = state->nested_batches ? &state->join_position : &state->position;
		/* the region drives the aggregate directly, so ExecProcNode's
		 * instrumentation never runs; approximate it per output row */
		Instrumentation *instr = agg->ss.ps.instrument;

		/*
		 * The batch machinery could not compile one of the aggregate's
		 * argument expressions for this shape (the plan-time acceptance
		 * and the batch compiler disagree, e.g. for aggregates nested in
		 * a correlated-subquery build chain).  The standard aggregate
		 * executor drives the same child row-wise.
		 */
		if (state->vagg == NULL)
			return ExecProcNode((PlanState *) agg);

		if (instr)
			InstrStartNode(instr);

		if (state->sort != NULL && !state->sort_emptied)
		{
			/*
			 * A native sort sits between the join chain and the aggregate:
			 * drain the chain into it once, then feed the aggregate sorted
			 * batches (the sorted-aggregate machinery needs group-contiguous
			 * input).
			 */
			VectorRegionSortInput(state, state->sort_attnos);
			for (;;)
			{
				/*
				 * Re-read the input accessor every iteration: the drain
				 * above flipped the chain's ping-pong shells and reassigned
				 * the join batch pointer, so the branch-entry capture names
				 * a shell whose content and row count predate the sorted
				 * batches this loop hands out.  After the drain the chain
				 * never pulls again, so every re-read returns the shell the
				 * emission below fills.
				 */
				input = VectorRegionInputBatch(state);
				if (*cursor >= input->nselected)
				{
					if (!VectorSortNextBatch(state->sort, input,
											 state->sort_attnos))
					{
						state->sort_emptied = true;
						break;
					}
					*cursor = 0;
				}
				if (agg->aggstrategy == AGG_SORTED)
				{
					TupleTableSlot *result = VectorAggProcessBatchSorted(state->vagg,
																		 input,
																		 cursor);

					if (result != NULL)
					{
						if (instr)
							InstrStopNode(instr, 1);
						return result;
					}
				}
				else
				{
					VectorAggProcessBatch(state->vagg, input);
					*cursor = input->nselected;
				}
			}
		}
		else if (agg->aggstrategy == AGG_SORTED)
		{
			while (!agg->input_done &&
				   (*cursor < input->nselected ||
					VectorRegionNextBatch(state)))
			{
				/* the chain machine flips its shells per call: re-read the
				 * input accessor after each pull */
				input = VectorRegionInputBatch(state);
				TupleTableSlot *result = VectorAggProcessBatchSorted(state->vagg,
															 input,
															 cursor);

				if (result != NULL)
				{
					if (instr)
						InstrStopNode(instr, 1);
					return result;
				}
			}
		}
		else if (!VectorAggInputDone(state->vagg))
		{
			/*
			 * A reused hash table (VectorAggReset kept the filled groups)
			 * is iterated, not refilled: its input scan was not rescanned
			 * and may legitimately be squelched.
			 */
			while (VectorRegionNextBatch(state))
			{
				/* the chain machine flips its shells per call: re-read the
				 * input accessor, a stale pointer would re-process the old
				 * shell and spin on its cursor */
				input = VectorRegionInputBatch(state);
				VectorAggProcessBatch(state->vagg, input);
				*cursor = input->nselected;
			}
		}
		VectorAggFinish(state->vagg);
		{
			TupleTableSlot *result = VectorAggNext(state->vagg);

			if (instr)
				InstrStopNode(instr, result ? 1 : 0);
			return result;
		}
	}

	/*
	 * The window driver declined this shape at init (NULL vwin): the
	 * standard executor drives the wrapped window node row-wise, like
	 * the aggregate fallback above.
	 */
	if (state->wagg != NULL && state->vwin == NULL)
		return ExecProcNode((PlanState *) state->wagg);

	if (state->vwin != NULL)
	{
		VectorBatch *out_batch = VectorWindowAggOutputBatch(state->vwin);

		if (!state->vwin_started)
		{
			/* drain the leaf into the sort once, then stream from it */
			VectorRegionSortInput(state, state->sort_attnos);
			VectorWindowAggDrained(state->vwin);
			state->vwin_started = true;
		}
		for (;;)
		{
			int			row;
			int			col;

			ExecClearTuple(slot);
			if (state->position >= out_batch->nselected)
			{
				if (!VectorWindowAggNextBatch(state->vwin))
					return slot;
				state->position = 0;
			}
			row = VectorBatchSelectedRow(out_batch, state->position++);
			for (col = 0; col < state->output_ncols; col++)
			{
				slot->tts_values[col] = VectorBatchGetDatum(out_batch, col, row);
				slot->tts_isnull[col] = VectorBatchIsNull(out_batch, col, row);
			}
			slot->tts_nvalid = state->output_ncols;
			return ExecStoreVirtualTuple(slot);
		}
	}

	if (state->limit != NULL && VectorLimitStart(state->limit))
	{
		ExecClearTuple(slot);
		return slot;
	}

	for (;;)
	{
		VectorBatch *out_batch;
		int		   *cursor;

		ExecClearTuple(slot);
		if (state->sort != NULL)
		{
			if (state->position >= state->batch->nselected)
			{
				VectorRegionSortInput(state, state->output_attnos);
				if (!VectorSortNextBatch(state->sort, state->batch,
										 state->output_attnos))
					return slot;
				state->position = 0;
			}
			out_batch = state->batch;
			cursor = &state->position;
		}
		else
		{
			if (!VectorRegionNextBatch(state))
				return slot;
			/*
			 * A batch-driven HJ-root region outputs the join batches
			 * themselves; everything else outputs the scan/adapter batch.
			 */
			out_batch = state->nested_batches ? state->join_batch : state->batch;
			cursor = state->nested_batches ? &state->join_position : &state->position;
		}

		/*
		 * Evaluate projection steps once per batch fill, after the qual
		 * filter.  The exec loop re-enters per output row; without the
		 * generation guard the sort branch (whose batch is refilled only
		 * after all its rows are consumed) re-evaluated the whole batch's
		 * pass-by-reference projections on every pull, accumulating a
		 * fresh copy of the payload in the varlena context each time.
		 */
		if (state->proj != NULL && out_batch->gen != state->proj_gen)
		{
			state->proj_gen = out_batch->gen;
			for (col = 0; col < state->output_ncols; col++)
				if (state->proj[col] != NULL)
					VectorExprEval(out_batch, state->proj[col]);
			/*
			 * Adapt the scan fill size to the batch payload this cycle
			 * actually produced (fill + projection share the varlena
			 * context).  Oversized payloads halve the next batch; cheap
			 * ones double it back toward the capacity.
			 */
			if (state->fill_adaptive)
			{
				Size		bytes = MemoryContextMemAllocated(out_batch->varlena_context,
															  true);

				if (bytes > VECTOR_BATCH_VARLENA_CAP)
					state->fill_rows = Max(1, state->fill_rows / 2);
				else if (bytes < VECTOR_BATCH_VARLENA_CAP / 4 &&
						 state->fill_rows < out_batch->capacity)
					state->fill_rows = Min(out_batch->capacity,
										   state->fill_rows * 2);
			}
		}

		while (*cursor < out_batch->nselected)
		{
			row = VectorBatchSelectedRow(out_batch, (*cursor)++);
			if (state->limit != NULL)
			{
				VectorLimitResult action = VectorLimitNext(state->limit);

				if (action == VECTOR_LIMIT_EOF)
					return slot;
				if (action == VECTOR_LIMIT_SKIP)
					continue;
			}
			for (col = 0; col < state->output_ncols; col++)
			{
				int			attno = state->output_attnos[col];

				if (attno >= 0)
				{
					slot->tts_values[col] = VectorBatchGetDatum(out_batch, attno, row);
					slot->tts_isnull[col] = VectorBatchIsNull(out_batch, attno, row);
				}
				else
				{
					slot->tts_values[col] = VectorExprGetValue(state->proj[col], row,
															   &slot->tts_isnull[col]);
				}
			}
			slot->tts_nvalid = state->output_ncols;
			return ExecStoreVirtualTuple(slot);
		}
	}
}

static void
VectorRegionEnd(CustomScanState *node)
{
	VectorRegionState *state = (VectorRegionState *) node;
	ListCell   *lc;

	if (state->nestloop != NULL)
		outerPlanState(state->nestloop) = state->nl_outer;
	if (state->material != NULL)
		outerPlanState(state->material) = state->mat_outer;
	foreach(lc, node->custom_ps)
		ExecEndNode((PlanState *) lfirst(lc));
	node->custom_ps = NIL;

	if (state->vhj != NULL)
		VectorHashJoinDestroy(state->vhj);
	if (state->build_vhj != NULL)
		VectorHashJoinDestroy(state->build_vhj);
	VectorBuildScanDestroy(state->build_scan);
	VectorRowLeafDestroy(state->row_leaf);
	VectorRowLeafDestroy(state->build_row_leaf);
	VectorMotionLeafDestroy(state->build_motion_leaf);
	VectorShareLeafDestroy(state->share_leaf);
	VectorShareLeafDestroy(state->build_share_leaf);
	if (state->motion_leaf != NULL)
		VectorMotionLeafDestroy(state->motion_leaf);
	VectorMotionLeafDestroy(state->motion_input);
	if (state->proj != NULL)
	{
		int			col;

		for (col = 0; col < state->output_ncols; col++)
			if (state->proj[col] != NULL)
				VectorExprDestroy(state->proj[col]);
		pfree(state->proj);
	}
	if (state->vagg != NULL)
		VectorAggDestroy(state->vagg);
	if (state->vwin != NULL)
		VectorWindowAggDestroy(state->vwin);
	if (state->batch != NULL)
		VectorBatchDestroy(state->batch);
	if (state->agg_out_batch != NULL)
		VectorBatchDestroy(state->agg_out_batch);
	if (state->append_quals != NULL)
	{
		int			i;

		for (i = 0; i < state->append->as_nplans; i++)
			if (state->append_quals[i] != NULL)
				VectorExprDestroy(state->append_quals[i]);
		pfree(state->append_quals);
	}
	else if (state->qual != NULL)
		VectorExprDestroy(state->qual);
	if (state->output_attnos != NULL)
		pfree(state->output_attnos);
	if (state->sort_attnos != NULL)
		pfree(state->sort_attnos);
	if (state->read_attrs != NULL)
		pfree(state->read_attrs);
	if (state->nl_proxy != NULL)
		pfree(state->nl_proxy);
	if (state->mat_proxy != NULL)
		pfree(state->mat_proxy);
}

static void
VectorRegionRescan(CustomScanState *node)
{
	VectorRegionState *state = (VectorRegionState *) node;
	ListCell   *lc;

	state->position = 0;
	state->join_position = 0;
	state->eof = false;
	/*
	 * The generic ExecReScan propagates changed-parameter marks only into
	 * lefttree/righttree, so a correlated rescan stops at the region
	 * boundary: the wrapped chain would rescan without the marks and its
	 * reuse shortcuts (a completed Sort rewinding its tuplesort, a filled
	 * hash aggregate) would serve stale rows.  Mark the wrapped children
	 * here; the marks then flow down the chain through the generic rescan
	 * entry points.
	 */
	if (node->ss.ps.chgParam != NULL)
		foreach(lc, node->custom_ps)
			UpdateChangedParamSet((PlanState *) lfirst(lc),
								  node->ss.ps.chgParam);
	if (state->nestloop != NULL)
		outerPlanState(state->nestloop) = state->nl_outer;
	if (state->material != NULL)
		outerPlanState(state->material) = state->mat_outer;
	if (state->batch != NULL)
		VectorBatchReset(state->batch);
	/*
	 * A re-pull re-decides the stream shape: batch mode resumes with a
	 * fresh recv, and a tuple stream falls back to the leaf's row adapter
	 * again (its EOF flag resets with the decision).
	 */
	if (state->motion_input != NULL)
	{
		state->motion_input->decided = 0;
		if (state->motion_input->current != NULL)
		{
			VectorBatchDestroy(state->motion_input->current);
			state->motion_input->current = NULL;
		}
		state->motion_input->row.eof = false;
	}
	if (state->scan != NULL &&
		(state->input == NULL || state->vhj != NULL) &&
		state->scan->ss.ss_currentScanDesc != NULL)
	{
		/*
		 * A rescan must re-read the leaf from the start.  The NestLoop
		 * prefetch path (any motion below the join makes it fetch one inner
		 * row under a fake outer and rescan immediately) reaches here with
		 * the current batch only partially consumed; resetting the batch
		 * cursor alone would silently drop the rest of the batch because
		 * the table scan keeps its position.  Close the scan descriptor:
		 * the next fill re-opens it from the first row.
		 */
		table_endscan(state->scan->ss.ss_currentScanDesc);
		state->scan->ss.ss_currentScanDesc = NULL;
	}
	if (state->material != NULL &&
		state->material->tuplestorestate != NULL &&
		!state->material->ts_destroyed)
	{
		/* rows cached by the previous scan iteration must not leak in */
		tuplestore_clear(state->material->tuplestorestate);
		state->material->eof_underlying = false;
	}
	if (state->sort != NULL)
	{
		/* same reset as ExecReScanSort, without recursing into the chain */
		VectorSortReset(state->sort);
		state->sort->sort_Done = false;
		if (state->sort->tuplesortstate != NULL)
		{
			tuplesort_end((Tuplesortstate *) state->sort->tuplesortstate);
			state->sort->tuplesortstate = NULL;
		}
		ExecClearTuple(state->sort->ss.ps.ps_ResultTupleSlot);
		state->sort_emptied = false;
	}
	if (state->vwin != NULL)
	{
		VectorWindowAggReset(state->vwin);
		state->vwin_started = false;
	}
	if (state->vhj != NULL)
		VectorHashJoinReset(state->vhj);
	if (state->row_leaf != NULL)
		state->row_leaf->eof = false;
	if (state->build_vhj != NULL)
	{
		VectorHashJoinReset(state->build_vhj);
		if (state->build_scan != NULL)
			state->build_scan->eof = false;
	}
	if (state->motion_leaf != NULL)
	{
		/*
		 * The adaptive Motion leaf must decide again on the first pull of
		 * the re-run chain: a stale EOS decision or a handed-out batch would
		 * make every execution after the first read an empty stream.
		 */
		state->motion_leaf->decided = 0;
		if (state->motion_leaf->current != NULL)
		{
			VectorBatchDestroy(state->motion_leaf->current);
			state->motion_leaf->current = NULL;
		}
		state->motion_leaf->row.eof = false;
	}
	if (state->build_row_leaf != NULL)
		state->build_row_leaf->eof = false;
	if (state->build_motion_leaf != NULL)
	{
		/*
		 * Same re-decision rule as the probe motion leaf: a stale EOS
		 * decision or a handed-out batch would make every execution after
		 * the first read an empty build.
		 */
		state->build_motion_leaf->decided = 0;
		if (state->build_motion_leaf->current != NULL)
		{
			VectorBatchDestroy(state->build_motion_leaf->current);
			state->build_motion_leaf->current = NULL;
		}
		state->build_motion_leaf->row.eof = false;
	}
	if (state->vagg != NULL)
	{
		VectorAggReset(state->vagg);
		state->agg_out_ready = false;
		state->agg_out_done = false;
	}
	else if (state->vhj == NULL)
	{
		foreach(lc, node->custom_ps)
			ExecReScan((PlanState *) lfirst(lc));
	}
	if (state->append != NULL)
	{
		if (state->append->as_prune_state != NULL &&
			state->append->as_prune_state->do_exec_prune)
			state->append->as_valid_subplans = NULL;
		state->append_index = -1;
		state->scan = (SeqScanState *) state->append->appendplans[0];
		state->qual = state->append_quals[0];
		/* rewind every child scan, not only the one current at rescan time */
		for (int i = 0; i < state->append->as_nplans; i++)
		{
			SeqScanState *child = (SeqScanState *) state->append->appendplans[i];

			if (child->ss.ss_currentScanDesc != NULL)
			{
				table_endscan(child->ss.ss_currentScanDesc);
				child->ss.ss_currentScanDesc = NULL;
			}
		}
	}
	if (state->nestloop != NULL)
		outerPlanState(state->nestloop) = state->nl_proxy;
	if (state->material != NULL)
		outerPlanState(state->material) = state->mat_proxy;
}

static void
VectorRegionMarkPos(CustomScanState *node)
{
	VectorRegionState *state = (VectorRegionState *) node;

	if (state->sort != NULL && state->wagg == NULL)
		VectorSortMarkPos(state->sort);
	else if (state->material != NULL)
		ExecMaterialMarkPos(state->material);
	else
		elog(ERROR, "vector region supports MarkPos only for Sort or Material");
}

static void
VectorRegionRestrPos(CustomScanState *node)
{
	VectorRegionState *state = (VectorRegionState *) node;

	if (state->sort != NULL && state->wagg == NULL)
		VectorSortRestrPos(state->sort);
	else if (state->material != NULL)
		ExecMaterialRestrPos(state->material);
	else
		elog(ERROR, "vector region supports RestrPos only for Sort or Material");
}

/*
 * Serve a fast-table aggregate-root region's groups as output batches.
 * The first pull drives the whole input through the aggregate (the
 * aggregate is blocking anyway), afterwards VectorAggNext's projection
 * is copied row by row into the region's output batch.  This replaces
 * the row-leaf layer a parent region would otherwise run to re-batch
 * the aggregate's row output.
 */
static bool
VectorRegionAggOutputBatch(VectorRegionState *state, VectorBatch **batch)
{
	VectorBatch  *batch_out;
	TupleTableSlot *slot;
	int			n;

	if (!state->agg_out_batch)
	{
		/*
		 * The output batch must carry the aggregate's projection columns
		 * (count and types): the parent regions and the motion sender
		 * read them by the batch's own tupdesc.  state->batch holds the
		 * aggregate's input columns instead, which a projection like
		 * count(*) over a join does not match.
		 */
		state->agg_out_batch = VectorBatchCreate(
			state->css.ss.ps.state->es_query_cxt,
			ExecGetResultType(&state->agg->ss.ps),
			VECTOR_BATCH_DEFAULT_CAPACITY, false);
	}
	batch_out = state->agg_out_batch;

	int			filled = 0;

	if (!state->agg_out_ready)
	{
		VectorBatch  *input = VectorRegionInputBatch(state);
		int		   *cursor = state->nested_batches ? &state->join_position : &state->position;
		AggState    *agg = state->agg;

		/*
		 * Without a batch aggregate (its argument expressions did not
		 * compile for this shape, or the region drives its input
		 * row-wise) the standard executor drives the child row-wise
		 * below; there is nothing to feed here.
		 */
		if (state->vagg != NULL)
		{
			if (state->sort != NULL)
			{
				/*
				 * The sorted-aggregate shape: drain the join chain into
				 * the region's native sort, then drive the aggregate's
				 * sorted grouping over the sort's batches.  The driver
				 * hands back one finalized group row at a time; collect
				 * them into the output batch.  The whole input is
				 * consumed here, so the group set is complete.
				 */
				VectorRegionSortInput(state, state->sort_attnos);
				for (;;)
				{
					TupleTableSlot *rslot;

					if (*cursor >= input->nselected)
					{
						if (!VectorSortNextBatch(state->sort, input,
												 state->sort_attnos))
							break;
						*cursor = 0;
					}
					rslot = VectorAggProcessBatchSorted(state->vagg, input,
														cursor);
					if (rslot == NULL || TupIsNull(rslot))
						continue;
					if (filled >= batch_out->capacity)
						break;
					slot_getallattrs(rslot);
					for (int c2 = 0; c2 < batch_out->ncols; c2++)
					{
						Datum		v = rslot->tts_values[c2];
						bool		isnull = rslot->tts_isnull[c2];

						v = VectorBatchCopyDatumInContext(batch_out, c2, v,
														  isnull);
						VectorBatchSetValue(batch_out, c2, filled, v, isnull);
					}
					filled++;
				}
				state->agg_out_done = true;
			}
			else
			{
				while (!agg->input_done && !QueryFinishPending &&
					   (*cursor < input->nselected || VectorRegionNextBatch(state)))
				{
					/*
					 * NextBatch re-reads the input accessor: the chain machine
					 * flips its ping-pong shells per call, so the batch handed
					 * out this iteration is not the one the previous iteration
					 * held - a stale local would spin on a zero cursor.
					 */
					input = VectorRegionInputBatch(state);
					VectorAggProcessBatch(state->vagg, input);
					*cursor = input->nselected;
				}
			}
			VectorAggFinish(state->vagg);
		}
		state->agg_out_ready = true;
	}

	if (state->agg_out_done)
	{
		VectorBatchSetRowCount(batch_out, filled);
		*batch = batch_out;
		return filled > 0;
	}

	VectorBatchReset(batch_out);
	/*
	 * VectorAggNext must run in the caller's long-lived context, not the
	 * batch's varlena context: the aggregate's retrieval state (the result
	 * slot's minimal tuple, the spill batch bookkeeping) spans output
	 * batches, while varlena_context is reset by the next VectorBatchReset.
	 * The batch datums are copied into the batch explicitly by
	 * VectorBatchCopyDatumInContext below.
	 */
	for (n = 0; n < batch_out->capacity; n++)
	{
		slot = state->vagg != NULL ? VectorAggNext(state->vagg) :
			ExecProcNode((PlanState *) state->agg);

		if (slot == NULL || TupIsNull(slot))
		{
			state->agg_out_done = true;
			break;
		}
		slot_getallattrs(slot);
		for (int col = 0; col < batch_out->ncols; col++)
		{
			Datum		value = slot->tts_values[col];
			bool		isnull = slot->tts_isnull[col];

			value = VectorBatchCopyDatumInContext(batch_out, col, value,
												  isnull);
			VectorBatchSetValue(batch_out, col, n, value, isnull);
		}
	}

	if (n == 0)
		return false;
	VectorBatchSetRowCount(batch_out, n);
	*batch = batch_out;
	return true;
}

/*
 * Sender-side batch interconnect support: when this plan node is a
 * vector region whose output rows are produced natively as batches (a
 * plain scan region or a batch-driven HJ-root region, with no computed
 * projection, limit or packed layout between the batch and the
 * region's output), hand the next output batch out directly.  Returns
 * false when the node is not such a region; *batch == NULL marks EOF.
 */
bool
VectorRegionPullOutputBatch(PlanState *ps, VectorBatch **batch)
{
	Instrumentation *instr = ps->instrument;
	bool		opened = false;
	bool		found;

	/* window only around a real region: other nodes stay untouched */
	if (!IsA(ps, CustomScanState) ||
		((CustomScanState *) ps)->methods != &vector_region_exec_methods)
		return false;

	/*
	 * The direct callers (a batch-driven motion sender, a parent
	 * region's feed) bypass ExecProcNode, so the standard wrapper never
	 * opens this region's instrumentation.  Open one window per pull
	 * with the same re-entrancy guard as the round-one batch-node
	 * windows.  Per-batch windows accumulate into one cycle, so the
	 * reported loops stay 1; a declined export (sort, sorted agg) adds
	 * a zero-row window before the row-wise fallback, which ExecProcNode
	 * instruments as usual.
	 */
	if (instr && INSTR_TIME_IS_ZERO(instr->starttime))
	{
		InstrStartNode(instr);
		opened = true;
	}

	found = vector_region_pull_output_batch_impl(ps, batch);

	if (opened)
		InstrStopNode(instr,
					  found && *batch != NULL ? (uint64) (*batch)->nrows : 0);

	return found;
}

static bool
vector_region_pull_output_batch_impl(PlanState *ps, VectorBatch **batch)
{
	VectorRegionState *state;
	int			col;

	if (!IsA(ps, CustomScanState) ||
		((CustomScanState *) ps)->methods != &vector_region_exec_methods)
		return false;
	state = (VectorRegionState *) ps;

	/*
	 * During unwind (a statement error, a cancel) the executor below this
	 * motion is being torn down while this pull is still in flight: hand
	 * back EOF instead of touching the region's state.
	 */
	if (QueryFinishPending)
	{
		*batch = NULL;
		return true;
	}

	/* a sort consumes the join batches: row-wise output */
	if (state->sort != NULL)
		return false;

	/*
	 * A fast-table aggregate hands its groups out batch-wise through
	 * VectorRegionAggOutputBatch: the probe feed of a parent region stays
	 * batched end to end instead of round-tripping every group through
	 * the region's row output and the parent's row adapter.
	 */
	if (state->agg != NULL)
	{
		if (state->agg->aggstrategy != AGG_SORTED)
			return VectorRegionAggOutputBatch(state, batch);
		return false;
	}

	if (state->nested_batches)
	{
		/* HJ-root region: join output batches are the region output.  The
		 * machine flips its shells before the fill, so the post-call lookup
		 * names the shell just filled. */
		if (VectorHashJoinNextBatch(state->vhj))
		{
			state->join_batch = VectorHashJoinOutput(state->vhj);
			*batch = state->join_batch;
			return true;
		}
		*batch = NULL;
		return true;
	}

	if (state->hj != NULL || state->nestloop != NULL ||
		state->mergejoin != NULL || state->material != NULL ||
		state->unique != NULL ||
		state->scan == NULL || state->append != NULL ||
		state->limit != NULL || state->packed_i32 ||
		state->motion_leaf != NULL || state->row_leaf != NULL)
		return false;

	/* computed projections do not materialize into batch columns */
	if (state->proj != NULL)
		return false;

	/* the motion output columns must be the batch columns as-is; a batch
	 * wider than the output is a fine prefix, but an output column with no
	 * batch column behind it (e.g. a void column from a nested-loop inner)
	 * must fall back to the row-wise output */
	if (state->output_ncols > state->batch->ncols)
		return false;
	for (col = 0; col < state->output_ncols; col++)
	{
		if (state->output_attnos[col] != col)
			return false;
	}

	while (VectorRegionNextScanBatch(state))
	{
		if (state->batch->nselected > 0)
		{
			/*
			 * The motion encodes the batch before its next pull, so the
			 * batch is consumed here like the join-chain leaf does;
			 * without this NextScanBatch would keep returning it.
			 */
			state->position = state->batch->nselected;
			*batch = state->batch;
			return true;
		}
	}
	*batch = NULL;
	return true;
}
