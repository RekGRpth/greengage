/*-------------------------------------------------------------------------
 *
 * vectorWindowAgg.c
 *	  Streaming vectorized WindowAgg for cumulative frames.
 *
 * The driver replaces the row executor's partition tuplestore with a
 * scan of the sorted input batches the region's native sort emits.
 * Because the v1 frames are cumulative (UNBOUNDED PRECEDING .. CURRENT
 * ROW, ROWS or the default RANGE), transitions still advance row by row
 * through the original PostgreSQL transition functions — semantics match
 * by construction; the batch machinery removes the tuplestore traffic,
 * the per-row read-pointer juggling and the row-wise projection.
 *
 * Emission is immediate for ROWS frames and the ranking functions.  The
 * default RANGE frame is peer-inclusive: rows of the peer group are held
 * in a pending column store until the group closes, then the finalized
 * aggregate value is stamped on every row of the group and the batch
 * fill resumes.  Only the current peer group is held, never the whole
 * partition.
 *
 * Portions Copyright (c) 1996-2021, PostgreSQL Global Development Group
 * Portions Copyright (c) 2021, Greengage
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/htup_details.h"
#include "catalog/objectaccess.h"
#include "catalog/pg_aggregate.h"
#include "catalog/pg_proc.h"
#include "catalog/pg_type.h"
#include "executor/executor.h"
#include "executor/nodeSort.h"
#include "executor/vectorBatch.h"
#include "executor/vectorExpr.h"
#include "executor/vectorWindowAgg.h"
#include "miscadmin.h"
#include "nodes/nodeFuncs.h"
#include "parser/parse_agg.h"
#include "parser/parse_coerce.h"
#include "parser/parsetree.h"
#include "utils/acl.h"
#include "utils/builtins.h"
#include "utils/varlena.h"
#include "utils/datum.h"
#include "utils/expandeddatum.h"
#include "utils/fmgroids.h"
#include "utils/lsyscache.h"
#include "utils/numeric.h"
#include "utils/regproc.h"
#include "utils/syscache.h"

/*
 * The ranking window functions of windowfuncs.c (pg_proc.dat OIDs).
 * Only these are v1: they read no frame neighbors, so the streaming
 * driver computes them from the peer-group counters alone.
 */
#define VW_ROW_NUMBER_FUNCOID	3100
#define VW_RANK_FUNCOID			3101
#define VW_DENSE_RANK_FUNCOID	3102
/* lag and lead each carry three type-variant OIDs */
#define VW_LAG_FUNCOID_MIN		3106
#define VW_LAG_FUNCOID_MAX		3108
#define VW_LEAD_FUNCOID_MIN		3109
#define VW_LEAD_FUNCOID_MAX		3111
#define VW_FIRST_VALUE_FUNCOID	3112
#define VW_LAST_VALUE_FUNCOID	3113
/* exact-inverse sliding-frame aggregates */
#define VW_SUM_INT2_FUNCOID		2107
#define VW_SUM_INT4_FUNCOID		2108
#define VW_SUM_INT8_FUNCOID		2109
#define VW_AVG_INT8_FUNCOID		2100
#define VW_AVG_INT4_FUNCOID		2101
#define VW_AVG_INT2_FUNCOID		2102
#define VW_COUNT_ANY_FUNCOID	2147
#define VW_COUNT_STAR_FUNCOID	2803
#define VW_AVG_NUMERIC_FUNCOID	2103
#define VW_SUM_NUMERIC_FUNCOID	2114
#define VW_MIN_INT8_FUNCOID		2131
#define VW_MIN_INT4_FUNCOID		2132
#define VW_MIN_INT2_FUNCOID		2133
#define VW_MAX_INT8_FUNCOID		2115
#define VW_MAX_INT4_FUNCOID		2116
#define VW_MAX_INT2_FUNCOID		2117
#define VW_MIN_FLOAT4_FUNCOID	2135
#define VW_MIN_FLOAT8_FUNCOID	2136
#define VW_MAX_FLOAT4_FUNCOID	2119
#define VW_MAX_FLOAT8_FUNCOID	2120
#define VW_MIN_TEXT_FUNCOID		2145
#define VW_MAX_TEXT_FUNCOID		2129
#define VW_MIN_DATE_FUNCOID		2138
#define VW_MAX_DATE_FUNCOID		2122

/* the widest lag distance the delay line accepts at plan time */
#define VW_LAG_MAX_OFFSET		1000000

typedef enum VectorWindowFuncKind
{
	VW_ROW_NUMBER,
	VW_RANK,
	VW_DENSE_RANK,
	VW_LAG,
	VW_FIRST_VALUE,
	VW_LAST_VALUE,
	VW_LEAD,
	VW_AGG
} VectorWindowFuncKind;

typedef struct VectorWindowFuncState
{
	VectorWindowFuncKind kind;
	int			outcol;			/* output batch column of the result */
	Oid			winfnoid;		/* the window function's OID */
	/* offset-family (lag/first_value/last_value) machinery */
	Datum	   *lag_vals;		/* the delay line, in key_context */
	bool	   *lag_nulls;
	int			lag_head;		/* next write slot; the oldest value */
	int			lag_count;		/* values held, capped at the offset */
	int			lag_offset;		/* the requested distance */
	Datum		default_val;	/* lag's out-of-partition value */
	bool		default_null;
	bool		have_anchor;	/* first_value: the partition's first arg */
	Datum		anchor_val;
	bool		anchor_null;
	/* sliding ROWS-frame aggregate: exact int delay line (key_context) */
	bool		sliding;
	Datum	   *sl_vals;
	bool	   *sl_nulls;
	int			sl_head;
	int			sl_count;
	/* sliding ROWS-frame min/max: monotonic wedge of (value, seq) */
	bool		wedge;
	Datum	   *w_vals;
	int64	   *w_seqs;
	int			w_head;
	int			w_count;
	/* sliding frame with a following offset: per-row answer captures */
	Datum	   *cap_vals;
	bool	   *cap_nulls;
	int			cap_cap;
	bool	   *lead_captured;	/* lead: per arrived row, the arg was
									 * captured (bitmap, q_context) */
	Datum	   *lead_args;		/* lead: captured args, one per arrived
									 * row (q_context) */
	bool	   *lead_argnulls;
	int			lead_cap;		/* the capture arrays' allocated rows */
	/* VW_AGG machinery */
	FmgrInfo	transfn;
	FmgrInfo	finalfn;
	Oid			finalfn_oid;
	int			numArguments;
	int			numFinalArgs;
	Oid			transtype;
	int16		transtypeLen;
	bool		transtypeByVal;
	int16		resulttypeLen;
	bool		resulttypeByVal;
	int16		argtypeLen;
	bool		argtypeByVal;
	Oid			inputcollation;
	Datum		initValue;
	bool		initValueIsNull;
	/*
	 * Running transition, owned by the driver; the transition value lives
	 * in the shared aggcontext of the wrapped row node, like the row
	 * executor's.
	 */
	Datum		transValue;
	bool		transValueIsNull;
	int64		transValueCount;
	/*
	 * Finalized value of the just-closed peer group, copied into the
	 * pending store context so a partition switch can reset the shared
	 * aggcontext while the group's rows wait in pending.
	 */
	Datum		result;
	bool		result_isnull;
	VectorExprState **argexprs;
	/*
	 * numeric sum/avg accumulate through the int128 window directly,
	 * bypassing the fmgr transfn whose digit-array path has no fast
	 * window (mirrors the group aggregate driver's ladder: deferred
	 * mantissa, then decoded datum, then the generic datum path).
	 */
	bool		numeric_fast;
} VectorWindowFuncState;

typedef struct VectorWindowAggState
{
	MemoryContext context;		/* parent context of this state */
	WindowAggState *wstate;		/* wrapped row node (initialized, never
								 * executed) */
	SortState  *sort;			/* the region's native batch sort */
	VectorBatch *input;			/* input shell refilled from the sort */
	const int  *attnos;			/* sort-output targetlist position ->
								 * input batch column */
	VectorBatch *out;			/* output batch */
	int			ncols;			/* output columns */
	int		   *col_input;		/* per output column: input batch attno of
								 * a pass-through Var, else -1 */
	int		   *col_func;		/* per output column: window func index,
								 * else -1 */
	VectorWindowFuncState *funcs;
	int			nfuncs;
	bool		range_mode;		/* default RANGE frame: aggregate values
								 * are peer-inclusive */
	/* partition / order keys: input batch attnos + equality functions */
	int			part_ncols;
	int		   *part_attnos;
	FmgrInfo   *part_eq;
	Oid		   *part_collations;
	int			ord_ncols;
	int		   *ord_attnos;
	FmgrInfo   *ord_eq;
	Oid		   *ord_collations;
	/* previous row's key values, copies in key_context */
	MemoryContext key_context;
	Datum	   *prev_part;
	bool	   *prev_part_null;
	Datum	   *prev_ord;
	bool	   *prev_ord_null;
	bool		have_partition;
	/* streaming position */
	int64		rownum;			/* 1-based position within the partition */
	int64		peer_first_rownum;
	int64		dense_count;
	/* peer-group pending store (RANGE frames with aggregates) */
	bool		pend_mode;
	bool		group_closed;	/* the closed group's rows wait in pending */
	/* one-row staging for the lead delay queue */
	Datum	   *stage_vals;
	bool	   *stage_nulls;
	bool		drain_switch;	/* a partition switch waits for the queue */
	MemoryContext pend_context;
	int64		pend_capacity;
	int64		pend_nrows;
	/*
	 * The lead delay queue: finished rows wait here until their lead
	 * functions' lookahead rows have arrived.  Linear, partition-scoped,
	 * reset with q_context at the partition boundary.
	 */
	MemoryContext q_context;
	Datum	  **q_vals;			/* per column, one datum per queued row */
	bool	  **q_nulls;		/* per column null bitmaps */
	int64		q_capacity;
	int64		q_nrows;		/* rows enqueued this partition */
	int64		q_emitted;		/* rows already released to the output */
	int64		q_arrived;		/* rows consumed this partition */
	int			lead_delay;		/* max lead offset; 0 = no lead function */
	int			frame_k;		/* sliding ROWS frame depth, 0 = not sliding */
	int			frame_delay;	/* following offset: rows a frame waits for */
	int64		pend_first_rownum;	/* group context frozen at close */
	int64		pend_rowbase;		/* pend_first_rownum advanced past the
								 * rows a partial flush already emitted,
								 * so row_number keeps counting */
	int64		pend_dense;
	Datum	  **pend_vals;		/* per output column with pend_store */
	uint64	  **pend_nulls;
	bool	   *pend_store;		/* per output column: value known at row
								 * arrival (pass-through or ROWS aggregate) */
	/* batch drivers */
	uint32		args_gen;		/* batch generation the args last ran for */
	int64		input_row;		/* next selected row within input */
	bool		input_done;
	bool		eof_flushed;
	bool		done;
	MemoryContext scratch;		/* transition-call scratch, reset per batch */
} VectorWindowAggState;

static Datum vwin_finalize(VectorWindowAggState *state,
						   VectorWindowFuncState *f, bool *isnull);
static void vwin_retreat(VectorWindowAggState *state,
						  VectorWindowFuncState *f, Datum value,
						  bool isnull);
static void vwin_offset_value(VectorWindowAggState *state,
							  VectorWindowFuncState *f, VectorBatch *input,
							  int row, Datum *value, bool *isnull);
static int vwin_q_release(VectorWindowAggState *state, int out_nrows);
static void vwin_q_append_stage(VectorWindowAggState *state);

/* ---------------------------------------------------------------------
 * Plan-time eligibility
 * --------------------------------------------------------------------- */

/*
 * Build the argument expression variable map for the leaf below the
 * region's sort: the same mapping the aggregate regions use (scan Vars
 * give the batch column, anything else delivers its targetlist 1:1).
 * Returns false when the map would not be plain columns.
 */
static bool
vwin_plan_varmap(Plan *leaf, VectorExprVarMap *vars)
{
	ListCell   *lc;
	int			col = 0;

	if (leaf == NULL)
		return false;
	vars->outer_ncols = list_length(leaf->targetlist);
	vars->outer_attnos = palloc(sizeof(AttrNumber) *
								Max(vars->outer_ncols, 1));
	if (IsA(leaf, SeqScan))
	{
		SeqScan    *scan = (SeqScan *) leaf;

		vars->scanrelid = scan->scanrelid;
		foreach(lc, leaf->targetlist)
		{
			TargetEntry *te = (TargetEntry *) lfirst(lc);
			Var		   *var;

			if (te->resjunk || !IsA(te->expr, Var))
				return false;
			var = (Var *) te->expr;
			if (var->varno != scan->scanrelid || var->varattno <= 0 ||
				var->varlevelsup != 0)
				return false;
			vars->outer_attnos[col++] = var->varattno;
		}
		return true;
	}

	/* a Motion leaf delivers its producer's output columns as-is */
	vars->scanrelid = 0;
	foreach(lc, leaf->targetlist)
	{
		TargetEntry *te = (TargetEntry *) lfirst(lc);

		if (te->resjunk)
			return false;
		vars->outer_attnos[col] = col + 1;
		col++;
	}
	return true;
}

/*
 * A frame offset Const.  The parser coerces ROWS frame offsets to int8
 * (parse_clause.c, like LIMIT), so a plan-time offset is normally int8;
 * hand-built trees can still carry int4.  False for anything else.
 */
static bool
vwin_frame_offset(Const *c, int64 *value)
{
	if (c == NULL || c->constisnull)
		return false;
	if (c->consttype == INT4OID)
		*value = DatumGetInt32(c->constvalue);
	else if (c->consttype == INT8OID)
		*value = DatumGetInt64(c->constvalue);
	else
		return false;
	return true;
}

/*
 * Reasons the WindowAgg root must stay row-wise, or NULL when the
 * streaming driver covers the shape.
 */
const char *
VectorWindowAggPlanDeclineReason(WindowAgg *node)
{
	/*
	 * The frame must be cumulative with an unbounded start: the default
	 * RANGE frame or an explicit ROWS variant of it.  Every other bound,
	 * mode or exclusion forces a partition re-scan the driver does not
	 * implement.
	 */
	uint32		bad_bits = FRAMEOPTION_GROUPS |
		FRAMEOPTION_START_UNBOUNDED_FOLLOWING |
		FRAMEOPTION_END_UNBOUNDED_PRECEDING |
		FRAMEOPTION_START_CURRENT_ROW |
		FRAMEOPTION_END_UNBOUNDED_FOLLOWING |
		FRAMEOPTION_START_OFFSET |
		FRAMEOPTION_END_OFFSET |
		FRAMEOPTION_EXCLUSION;
	uint32		mode_bits = node->frameOptions &
		(FRAMEOPTION_RANGE | FRAMEOPTION_ROWS);
	VectorExprVarMap vars;
	HeapTuple	aggTuple;
	ListCell   *lc;
	bool		have_func = false;
	/*
	 * A sliding ROWS frame (k PRECEDING .. CURRENT ROW, constant k): the
	 * sum aggregates run exact int64 add/retreat over a delay line.
	 */
	bool		sliding_rows = false;

	if ((mode_bits == FRAMEOPTION_ROWS) &&
		(node->frameOptions & FRAMEOPTION_START_OFFSET) != 0 &&
		((node->frameOptions & FRAMEOPTION_END_CURRENT_ROW) != 0 ?
		 node->endOffset == NULL :
		 ((node->frameOptions & FRAMEOPTION_END_OFFSET) != 0 &&
		  node->endOffset != NULL && IsA(node->endOffset, Const))) &&
		(node->frameOptions & FRAMEOPTION_EXCLUSION) == 0 &&
		(node->frameOptions & FRAMEOPTION_END_UNBOUNDED_FOLLOWING) == 0 &&
		node->startOffset != NULL && IsA(node->startOffset, Const))
	{
		int64		start_off;

		if (vwin_frame_offset(castNode(Const, node->startOffset),
							  &start_off) &&
			start_off >= 1 && start_off <= VW_LAG_MAX_OFFSET)
		{
			sliding_rows = true;
			if ((node->frameOptions & FRAMEOPTION_END_OFFSET) != 0)
			{
				int64		end_off;

				if (!vwin_frame_offset(castNode(Const, node->endOffset),
									   &end_off) ||
					end_off < 1 || end_off > VW_LAG_MAX_OFFSET)
					sliding_rows = false;
			}
		}
	}

	if (node->plan.qual != NIL)
		return "the window aggregate carries a qual";
	if (!sliding_rows &&
		((node->frameOptions & bad_bits) != 0 ||
		 (mode_bits != FRAMEOPTION_RANGE && mode_bits != FRAMEOPTION_ROWS) ||
		 (node->frameOptions & FRAMEOPTION_START_UNBOUNDED_PRECEDING) == 0 ||
		 (node->frameOptions & FRAMEOPTION_END_CURRENT_ROW) == 0))
		return "the window frame is not cumulative UNBOUNDED PRECEDING .. "
			"CURRENT ROW";
	if (node->ordNumCols < 1)
		return "the window has no ORDER BY";
	/* the accepted sliding frame carries its offsets by design */
	if (!sliding_rows &&
		(node->startOffset != NULL || node->endOffset != NULL))
		return "the window frame carries offset bounds";
	/*
	 * The streaming driver reads its leaf through the sort two levels
	 * below.  A sibling capture (a Sort wrapped into its own region by an
	 * earlier step of this same mutation walk) leaves the wrapped node's
	 * child pointer NULL, so the chain can end short of two levels; the
	 * shape is row-wise then, and the map must not dereference it.
	 */
	if (outerPlan(node) == NULL || outerPlan(outerPlan(node)) == NULL)
		return "the window aggregate lacks the sort-and-leaf chain below";

	memset(&vars, 0, sizeof(vars));
	if (!vwin_plan_varmap(outerPlan(outerPlan(node)), &vars))
		return "the leaf below the window sort has no plain column map";

	foreach(lc, node->plan.targetlist)
	{
		TargetEntry *te = (TargetEntry *) lfirst(lc);
		WindowFunc *wfunc;
		ListCell   *arglc;

		if (IsA(te->expr, Var))
		{
			/* pass-through output: must read a sort-output column */
			Var		   *var = (Var *) te->expr;

			if (var->varno != OUTER_VAR || var->varattno < 1 ||
				var->varlevelsup != 0)
				return "the window targetlist carries a non-output variable";
			continue;
		}
		if (!IsA(te->expr, WindowFunc))
		{
			/*
			 * A computed expression or a planner-replaced Const (the
			 * unused-subquery-column rewrite): the batch machinery has
			 * no source for it, so the window stays row-wise.
			 */
			return "the window targetlist carries a non-column expression";
		}
		wfunc = (WindowFunc *) te->expr;
		have_func = true;
		if (wfunc->windistinct)
			return "DISTINCT window aggregates are not supported";
		if (wfunc->aggfilter != NULL)
			return "window aggregates with FILTER are not supported";
		if (!wfunc->winagg)
		{
			/* ranking functions take no arguments and read no neighbors */
			if (wfunc->winfnoid == VW_ROW_NUMBER_FUNCOID ||
				wfunc->winfnoid == VW_RANK_FUNCOID ||
				wfunc->winfnoid == VW_DENSE_RANK_FUNCOID)
			{
				if (wfunc->args != NIL)
					return "the window function carries arguments";
				continue;
			}
			/*
			 * Offset-family functions read their own argument column:
			 * first_value/last_value anchor on the partition, lag walks
			 * a delay line.  The argument must be a plain leaf column,
			 * the lag offset a constant, the default a constant.
			 */
			if (wfunc->winfnoid == VW_FIRST_VALUE_FUNCOID ||
				wfunc->winfnoid == VW_LAST_VALUE_FUNCOID)
			{
				if (list_length(wfunc->args) != 1 ||
					!VectorExprIsSupported(lfirst(list_head(wfunc->args)),
										   &vars))
					return "first_value/last_value argument is not a "
						"plain column";
				continue;
			}
			if (wfunc->winfnoid >= VW_LAG_FUNCOID_MIN &&
				wfunc->winfnoid <= VW_LAG_FUNCOID_MAX)
			{
				Node	   *offnode;
				Const	   *off;

				if (list_length(wfunc->args) < 2 ||
					list_length(wfunc->args) > 3 ||
					!VectorExprIsSupported(lfirst(list_head(wfunc->args)),
										   &vars))
					return "lag needs a plain column argument, a constant "
						"offset and an optional constant default";
				offnode = lsecond(wfunc->args);
				if (!IsA(offnode, Const))
					return "lag offset is not a constant within 1 .. "
						"1000000";
				off = castNode(Const, offnode);
				if (off->constisnull || off->consttype != INT4OID ||
					DatumGetInt32(off->constvalue) < 1 ||
					DatumGetInt32(off->constvalue) > VW_LAG_MAX_OFFSET)
					return "lag offset is not a constant within 1 .. "
						"1000000";
				if (list_length(wfunc->args) == 3 &&
					!IsA(lthird(wfunc->args), Const))
					return "lag default is not a constant";
				continue;
			}
			if (wfunc->winfnoid >= VW_LEAD_FUNCOID_MIN &&
				wfunc->winfnoid <= VW_LEAD_FUNCOID_MAX)
			{
				Node	   *offnode;
				Const	   *off;

				if (list_length(wfunc->args) < 2 ||
					list_length(wfunc->args) > 3 ||
					!VectorExprIsSupported(lfirst(list_head(wfunc->args)),
										   &vars))
					return "lead needs a plain column argument, a constant "
						"offset and an optional constant default";
				offnode = lsecond(wfunc->args);
				if (!IsA(offnode, Const))
					return "lead offset is not a constant within 1 .. "
						"1000000";
				off = castNode(Const, offnode);
				if (off->constisnull || off->consttype != INT4OID ||
					DatumGetInt32(off->constvalue) < 1 ||
					DatumGetInt32(off->constvalue) > VW_LAG_MAX_OFFSET)
					return "lead offset is not a constant within 1 .. "
						"1000000";
				if (list_length(wfunc->args) == 3 &&
					!IsA(lthird(wfunc->args), Const))
					return "lead default is not a constant";
				continue;
			}
			return "the window function is neither rank-family nor a "
				"plain aggregate";
		}
		if (sliding_rows &&
			wfunc->winfnoid != VW_SUM_INT2_FUNCOID &&
			wfunc->winfnoid != VW_SUM_INT4_FUNCOID &&
			wfunc->winfnoid != VW_SUM_INT8_FUNCOID &&
			wfunc->winfnoid != VW_AVG_INT8_FUNCOID &&
			wfunc->winfnoid != VW_AVG_INT4_FUNCOID &&
			wfunc->winfnoid != VW_AVG_INT2_FUNCOID &&
			wfunc->winfnoid != VW_COUNT_ANY_FUNCOID &&
			wfunc->winfnoid != VW_COUNT_STAR_FUNCOID &&
			wfunc->winfnoid != VW_AVG_NUMERIC_FUNCOID &&
			wfunc->winfnoid != VW_SUM_NUMERIC_FUNCOID &&
			wfunc->winfnoid != VW_MIN_INT8_FUNCOID &&
			wfunc->winfnoid != VW_MIN_INT4_FUNCOID &&
			wfunc->winfnoid != VW_MIN_INT2_FUNCOID &&
			wfunc->winfnoid != VW_MAX_INT8_FUNCOID &&
			wfunc->winfnoid != VW_MAX_INT4_FUNCOID &&
			wfunc->winfnoid != VW_MAX_INT2_FUNCOID &&
			wfunc->winfnoid != VW_MIN_DATE_FUNCOID &&
			wfunc->winfnoid != VW_MAX_DATE_FUNCOID &&
			wfunc->winfnoid != VW_MIN_FLOAT4_FUNCOID &&
			wfunc->winfnoid != VW_MIN_FLOAT8_FUNCOID &&
			wfunc->winfnoid != VW_MAX_FLOAT4_FUNCOID &&
			wfunc->winfnoid != VW_MAX_FLOAT8_FUNCOID &&
			wfunc->winfnoid != VW_MIN_TEXT_FUNCOID &&
			wfunc->winfnoid != VW_MAX_TEXT_FUNCOID)
			return "the sliding-frame aggregate has no exact inverse";
		aggTuple = SearchSysCache1(AGGFNOID, ObjectIdGetDatum(wfunc->winfnoid));
		if (!HeapTupleIsValid(aggTuple))
			elog(ERROR, "cache lookup failed for aggregate %u",
				 wfunc->winfnoid);
		if (IsPolymorphicType(((Form_pg_aggregate) GETSTRUCT(aggTuple))->aggtranstype))
		{
			ReleaseSysCache(aggTuple);
			return "the aggregate has a polymorphic transition state";
		}
		ReleaseSysCache(aggTuple);
		foreach(arglc, wfunc->args)
		{
			if (!VectorExprIsSupported((Expr *) lfirst(arglc), &vars))
				return "the window aggregate argument is not a batch "
					"expression";
		}
	}
	if (!have_func)
		return "the window aggregate carries no window functions";
	return NULL;
}

/* ---------------------------------------------------------------------
 * Aggregates: per-agg catalog setup.  The wrapped row node prepared the
 * same data privately at init (WindowStatePerAggData is file-local to
 * nodeWindowAgg.c), so the driver re-derives its own copies.
 * --------------------------------------------------------------------- */

static Datum
vwin_get_agg_initval(Datum textInitVal, Oid transtype)
{
	Oid			typinput,
				typioparam;
	char	   *strInitVal;
	Datum		initVal;

	getTypeInputInfo(transtype, &typinput, &typioparam);
	strInitVal = TextDatumGetCString(textInitVal);
	initVal = OidInputFunctionCall(typinput, strInitVal, typioparam, -1);
	pfree(strInitVal);
	return initVal;
}

static void
vwin_init_peragg(VectorWindowFuncState *f, WindowFunc *wfunc)
{
	Oid			inputTypes[FUNC_MAX_ARGS];
	int			numArguments;
	HeapTuple	aggTuple;
	Form_pg_aggregate aggform;
	Oid			aggtranstype;
	Oid			transfn_oid,
				finalfn_oid;
	bool		finalextra;
	char		finalmodify;
	HeapTuple	procTuple;
	Oid			aggOwner;
	AclResult	aclresult;
	Expr	   *transfnexpr,
			   *finalfnexpr;
	Datum		textInitVal;
	int			i;
	ListCell   *lc;

	numArguments = list_length(wfunc->args);
	i = 0;
	foreach(lc, wfunc->args)
		inputTypes[i++] = exprType((Node *) lfirst(lc));

	aggTuple = SearchSysCache1(AGGFNOID, ObjectIdGetDatum(wfunc->winfnoid));
	if (!HeapTupleIsValid(aggTuple))
		elog(ERROR, "cache lookup failed for aggregate %u", wfunc->winfnoid);
	aggform = (Form_pg_aggregate) GETSTRUCT(aggTuple);

	/*
	 * The frame start is UNBOUNDED PRECEDING, so the plain (non-moving)
	 * implementation is what the row executor would pick; the driver
	 * never calls the inverse transition.
	 */
	transfn_oid = aggform->aggtransfn;
	f->finalfn_oid = finalfn_oid = aggform->aggfinalfn;
	finalextra = aggform->aggfinalextra;
	finalmodify = aggform->aggfinalmodify;
	aggtranstype = aggform->aggtranstype;

	/*
	 * The row executor checks the component functions' ACL lazily in its
	 * own per-agg init, which never runs here — check now.
	 */
	procTuple = SearchSysCache1(PROCOID, ObjectIdGetDatum(wfunc->winfnoid));
	if (!HeapTupleIsValid(procTuple))
		elog(ERROR, "cache lookup failed for function %u", wfunc->winfnoid);
	aggOwner = ((Form_pg_proc) GETSTRUCT(procTuple))->proowner;
	ReleaseSysCache(procTuple);

	aclresult = pg_proc_aclcheck(transfn_oid, aggOwner, ACL_EXECUTE);
	if (aclresult != ACLCHECK_OK)
		aclcheck_error(aclresult, OBJECT_FUNCTION, get_func_name(transfn_oid));
	InvokeFunctionExecuteHook(transfn_oid);

	if (OidIsValid(finalfn_oid))
	{
		aclresult = pg_proc_aclcheck(finalfn_oid, aggOwner, ACL_EXECUTE);
		if (aclresult != ACLCHECK_OK)
			aclcheck_error(aclresult, OBJECT_FUNCTION,
						   get_func_name(finalfn_oid));
		InvokeFunctionExecuteHook(finalfn_oid);
	}

	if (finalmodify != AGGMODIFY_READ_ONLY)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("aggregate function %s does not support use as a window function",
						format_procedure(wfunc->winfnoid))));

	f->numFinalArgs = finalextra ? numArguments + 1 : 1;

	/* the plan gate declined declared-polymorphic transition states */
	aggtranstype = resolve_aggregate_transtype(wfunc->winfnoid, aggtranstype,
											   inputTypes, numArguments);

	build_aggregate_transfn_expr(inputTypes, numArguments, 0, false,
								 aggtranstype, wfunc->inputcollid,
								 transfn_oid, InvalidOid,
								 &transfnexpr, NULL);
	fmgr_info(transfn_oid, &f->transfn);
	fmgr_info_set_expr((Node *) transfnexpr, &f->transfn);

	if (OidIsValid(finalfn_oid))
	{
		build_aggregate_finalfn_expr(inputTypes, f->numFinalArgs,
									 aggtranstype, wfunc->wintype,
									 wfunc->inputcollid, finalfn_oid,
									 &finalfnexpr);
		fmgr_info(finalfn_oid, &f->finalfn);
		fmgr_info_set_expr((Node *) finalfnexpr, &f->finalfn);
	}

	get_typlenbyval(aggtranstype, &f->transtypeLen, &f->transtypeByVal);
	get_typlenbyval(wfunc->wintype, &f->resulttypeLen, &f->resulttypeByVal);
	if (wfunc->args != NIL)
		get_typlenbyval(exprType(linitial(wfunc->args)),
						&f->argtypeLen, &f->argtypeByVal);
	else
	{
		f->argtypeLen = 0;
		f->argtypeByVal = true;
	}

	textInitVal = SysCacheGetAttr(AGGFNOID, aggTuple,
								  Anum_pg_aggregate_agginitval,
								  &f->initValueIsNull);
	if (f->initValueIsNull)
		f->initValue = (Datum) 0;
	else
		f->initValue = vwin_get_agg_initval(textInitVal, aggtranstype);
	ReleaseSysCache(aggTuple);

	/*
	 * A strict transition function with a NULL initial value uses the
	 * first input as the initial state: the input type must then be
	 * binary-compatible with the transition state.
	 */
	if (f->transfn.fn_strict && f->initValueIsNull)
	{
		if (numArguments < 1 ||
			!IsBinaryCoercible(inputTypes[0], aggtranstype))
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_FUNCTION_DEFINITION),
					 errmsg("aggregate %u needs to have compatible input type and transition type",
							wfunc->winfnoid)));
	}

	f->numArguments = numArguments;
	f->transtype = aggtranstype;
	f->inputcollation = wfunc->inputcollid;
	f->result_isnull = true;
}

/* ---------------------------------------------------------------------
 * Pending store
 * --------------------------------------------------------------------- */

static void
vwin_pend_grow(VectorWindowAggState *state, int64 need)
{
	int64		capacity = state->pend_capacity;
	int			col;

	if (need <= capacity)
		return;
	if (capacity == 0)
		capacity = 256;
	while (capacity < need)
		capacity *= 2;

	MemoryContextSwitchTo(state->pend_context);
	if (state->pend_vals == NULL)
	{
		state->pend_vals = palloc0(sizeof(Datum *) * state->ncols);
		state->pend_nulls = palloc0(sizeof(uint64 *) * state->ncols);
	}
	for (col = 0; col < state->ncols; col++)
	{
		if (!state->pend_store[col])
			continue;
		if (state->pend_vals[col] == NULL)
		{
			state->pend_vals[col] = palloc(sizeof(Datum) * capacity);
			state->pend_nulls[col] = palloc(VECTOR_BATCH_NULLWORDS(capacity) *
											sizeof(uint64));
		}
		else
		{
			state->pend_vals[col] = repalloc(state->pend_vals[col],
											 sizeof(Datum) * capacity);
			state->pend_nulls[col] = repalloc(state->pend_nulls[col],
											  VECTOR_BATCH_NULLWORDS(capacity) *
											  sizeof(uint64));
		}
	}
	state->pend_capacity = capacity;
	MemoryContextSwitchTo(state->context);
}

/*
 * Hold one more row of the current peer group.  Only the pass-through
 * columns are stored (values known at arrival); rank-family columns and
 * deferred aggregates are computed at flush.
 */
static void
vwin_pend_append(VectorWindowAggState *state, VectorBatch *input, int row)
{
	int64		i = state->pend_nrows;
	int			col;

	Assert(state->pend_mode);
	vwin_pend_grow(state, i + 1);
	MemoryContextSwitchTo(state->pend_context);
	for (col = 0; col < state->ncols; col++)
	{
		uint64		mask = (uint64) 1 << (i % 64);
		Datum		value = (Datum) 0;
		bool		isnull;

		if (!state->pend_store[col])
			continue;
		if (state->col_input[col] < 0)
		{
			/* an offset-family column: value computed at arrival */
			vwin_offset_value(state, &state->funcs[state->col_func[col]],
							  input, row, &value, &isnull);
		}
		else
		{
			isnull = VectorBatchIsNull(input, state->col_input[col], row);
			if (!isnull)
				value = datumCopy(VectorBatchGetDatum(input,
													  state->col_input[col], row),
								  state->out->columns[col].typbyval,
								  state->out->columns[col].typlen);
		}
		state->pend_vals[col][i] = value;
		if (isnull)
			state->pend_nulls[col][i / 64] |= mask;
		else
			state->pend_nulls[col][i / 64] &= ~mask;
	}
	state->pend_nrows++;
	MemoryContextSwitchTo(state->context);
}

/*
 * Copy pending rows into the output batch.  Returns the new output row
 * count; a full batch leaves the remaining rows in pending (rebased to
 * the front, with the group's first-row counter advanced so rank values
 * stay correct).
 */
static int
vwin_pend_flush(VectorWindowAggState *state, int out_nrows)
{
	VectorBatch *out = state->out;
	int64		i;
	int			outr = out_nrows;
	int			col;

	if (state->lead_delay > 0)
	{
		/*
		 * The queue absorbs the whole pending store at once: partial
		 * flushes and the row-base bookkeeping collapse into a full
		 * drain, and the release runs as far as the lead lookahead
		 * allows.  Rank values are the group's frozen first row number,
		 * aggregate columns read the group's finalized result.
		 */
		for (i = 0; i < state->pend_nrows; i++)
		{
			for (col = 0; col < state->ncols; col++)
			{
				VectorWindowFuncState *f = state->col_func[col] >= 0 ?
					&state->funcs[state->col_func[col]] : NULL;

				if (state->col_input[col] >= 0 || state->pend_store[col])
				{
					uint64		mask = (uint64) 1 << (i % 64);

					state->stage_vals[col] = state->pend_vals[col][i];
					state->stage_nulls[col] =
						(state->pend_nulls[col][i / 64] & mask) != 0;
				}
				else if (f != NULL && f->kind == VW_ROW_NUMBER)
				{
					state->stage_vals[col] =
						Int64GetDatum(state->pend_rowbase + i);
					state->stage_nulls[col] = false;
				}
				else if (f != NULL && f->kind == VW_RANK)
				{
					state->stage_vals[col] =
						Int64GetDatum(state->pend_first_rownum);
					state->stage_nulls[col] = false;
				}
				else if (f != NULL && f->kind == VW_DENSE_RANK)
				{
					state->stage_vals[col] =
						Int64GetDatum(state->pend_dense);
					state->stage_nulls[col] = false;
				}
				else
				{
					state->stage_vals[col] = f->result;
					state->stage_nulls[col] = f->result_isnull;
				}
			}
			vwin_q_append_stage(state);
		}
		state->pend_nrows = 0;
		MemoryContextReset(state->pend_context);
		state->pend_vals = NULL;
		state->pend_nulls = NULL;
		state->pend_capacity = 0;
		return vwin_q_release(state, out_nrows);
	}

	MemoryContextSwitchTo(out->varlena_context);
	for (i = 0; i < state->pend_nrows && outr < out->capacity; i++, outr++)
	{
		for (col = 0; col < state->ncols; col++)
		{
			VectorColumn *column = &out->columns[col];
			uint64		mask = (uint64) 1 << (i % 64);
			Datum		value = (Datum) 0;
			bool		isnull = true;

			if (state->col_input[col] >= 0 || state->pend_store[col])
			{
				/* stored at arrival: pass-through or ROWS aggregate */
				value = state->pend_vals[col][i];
				isnull = (state->pend_nulls[col][i / 64] & mask) != 0;
			}
			else
			{
				VectorWindowFuncState *f = &state->funcs[state->col_func[col]];

				if (f->kind == VW_ROW_NUMBER)
				{
					value = Int64GetDatum(state->pend_rowbase + i);
					isnull = false;
				}
				else if (f->kind == VW_RANK)
				{
					value = Int64GetDatum(state->pend_first_rownum);
					isnull = false;
				}
				else if (f->kind == VW_DENSE_RANK)
				{
					value = Int64GetDatum(state->pend_dense);
					isnull = false;
				}
				else
				{
					/* deferred aggregate: finalized at group close */
					value = f->result;
					isnull = f->result_isnull;
				}
			}
			if (!isnull)
				value = VectorBatchCopyDatumInContext(out, col, value, false);
			VectorColumnSetDatum(column, outr, value, isnull);
		}
	}
	if (i < state->pend_nrows)
	{
		/*
		 * Partial flush: move the remaining rows to the front.  The
		 * null bitmaps shift row-wise (a word-wise memmove would leave
		 * the sub-word offset in place), the value arrays shift as
		 * whole rows; by-reference payloads stay put in pend_context.
		 */
		int64		remaining = state->pend_nrows - i;
		int64		r;

		MemoryContextSwitchTo(state->pend_context);
		for (col = 0; col < state->ncols; col++)
		{
			if (!state->pend_store[col])
				continue;
			memmove(state->pend_vals[col], state->pend_vals[col] + i,
					sizeof(Datum) * remaining);
			for (r = 0; r < remaining; r++)
			{
				uint64		mask = (uint64) 1 << (r % 64);

				if ((state->pend_nulls[col][(i + r) / 64] &
					 ((uint64) 1 << ((i + r) % 64))) != 0)
					state->pend_nulls[col][r / 64] |= mask;
				else
					state->pend_nulls[col][r / 64] &= ~mask;
			}
		}
		MemoryContextSwitchTo(state->context);
		state->pend_nrows = remaining;
		state->pend_rowbase += i;
	}
	else
	{
		state->pend_nrows = 0;
		MemoryContextReset(state->pend_context);
		state->pend_vals = NULL;
		state->pend_nulls = NULL;
		state->pend_capacity = 0;
	}
	MemoryContextSwitchTo(state->context);
	return outr;
}

/* ---------------------------------------------------------------------
 * Transitions and finalization
 * --------------------------------------------------------------------- */

/*
 * Finalize the aggregate from the current transition: the finalfn when
 * there is one, the raw transition value otherwise.  The result datum is
 * owned by the caller's context decision — callers copy immediately.
 */
static Datum
vwin_finalize(VectorWindowAggState *state, VectorWindowFuncState *f,
			  bool *isnull)
{
	MemoryContext oldcontext;
	Datum		result;

	oldcontext = MemoryContextSwitchTo(state->scratch);

	if (OidIsValid(f->finalfn_oid))
	{
		LOCAL_FCINFO(fcinfo, FUNC_MAX_ARGS);
		int			i;

		InitFunctionCallInfoData(*fcinfo, &f->finalfn, f->numFinalArgs,
								 f->inputcollation, (void *) state->wstate,
								 NULL);
		fcinfo->args[0].value =
			MakeExpandedObjectReadOnly(f->transValue, f->transValueIsNull,
									   f->transtypeLen);
		fcinfo->args[0].isnull = f->transValueIsNull;
		for (i = 1; i < f->numFinalArgs; i++)
		{
			fcinfo->args[i].value = (Datum) 0;
			fcinfo->args[i].isnull = true;
		}

		if (f->finalfn.fn_strict && f->transValueIsNull)
		{
			result = (Datum) 0;
			*isnull = true;
		}
		else
		{
			state->wstate->curaggcontext = state->wstate->aggcontext;
			result = FunctionCallInvoke(fcinfo);
			state->wstate->curaggcontext = NULL;
			*isnull = fcinfo->isnull;
		}
	}
	else
	{
		result = f->transValue;
		*isnull = f->transValueIsNull;
	}

	MemoryContextSwitchTo(oldcontext);
	return result;
}

/*
 * numeric sum/avg carry no exact inverse: the fast int128 window folds
 * by scale, and a folded value cannot be un-subtracted (the maxScale
 * bookkeeping makes the output dscale ambiguous).  Rebuild the
 * transition state from the delay line instead -- the row executor
 * recalculates these frames the same way, because numeric carries no
 * inverse transition function.
 */
static void
vwin_numeric_rebuild(VectorWindowAggState *state, VectorWindowFuncState *f)
{
	NumericAggState *old = (NumericAggState *) DatumGetPointer(f->transValue);
	NumericAggState *aggstate;
	MemoryContext agg_context = old->agg_context;
	MemoryContext old_context;
	int			i;

	old_context = MemoryContextSwitchTo(agg_context);

	aggstate = makeNumericAggStateCurrentContext(false);
	for (i = 0; i < f->sl_count - 1; i++)
	{
		int			slot = (f->sl_head + 1 + i) % state->frame_k;
		int64		mant;
		int			scale;
		int			dscale;
		Datum		value = f->sl_vals[slot];

		if (f->sl_nulls[slot])
			continue;
		if (numeric_decode_fast_datum(value, &mant, &scale, &dscale))
		{
			if (!numeric_agg_fast_window_add(aggstate, mant, scale, dscale))
				do_numeric_accum_fast(aggstate, mant, scale, dscale);
		}
		else
			do_numeric_accum_datum(aggstate, value);
	}

	if (old->sumX.pos_digits)
		pfree(old->sumX.pos_digits);
	if (old->sumX.neg_digits)
		pfree(old->sumX.neg_digits);
	if (old->sumX2.pos_digits)
		pfree(old->sumX2.pos_digits);
	if (old->sumX2.neg_digits)
		pfree(old->sumX2.neg_digits);
	pfree(old);

	f->transValue = PointerGetDatum(aggstate);
	f->transValueIsNull = false;
	MemoryContextSwitchTo(old_context);
}

/*
 * Remove the row leaving a sliding ROWS frame from an aggregate whose
 * transition has an exact inverse: sum(int2/4/8) subtracts the value
 * from the int64 state, count(*) drops one per row (NULL rows count),
 * count(any) drops one per non-NULL row, and avg(int2/4/8) walks the
 * Int8TransTypeData {count, sum} state backwards.  numeric sum/avg has
 * no inverse and rebuilds from the delay line instead.  NULL rows
 * never advanced a strict transition, so a NULL exit is otherwise a
 * no-op.
 */
static void
vwin_retreat(VectorWindowAggState *state, VectorWindowFuncState *f,
			 Datum value, bool isnull)
{
	Int8TransTypeData *trans;
	int64		v;

	/* count(*) carries no argument and counts every row */
	if (f->winfnoid == VW_COUNT_STAR_FUNCOID)
	{
		v = DatumGetInt64(f->transValue);
		f->transValue = Int64GetDatum(v - 1);
		return;
	}

	if (isnull || f->transValueIsNull)
		return;

	switch (f->winfnoid)
	{
		case VW_SUM_INT2_FUNCOID:
		case VW_SUM_INT4_FUNCOID:
		case VW_SUM_INT8_FUNCOID:
			v = DatumGetInt64(f->transValue);
			f->transValue = Int64GetDatum(v - DatumGetInt64(value));
			break;
		case VW_COUNT_ANY_FUNCOID:
			v = DatumGetInt64(f->transValue);
			f->transValue = Int64GetDatum(v - 1);
			break;
		case VW_AVG_INT8_FUNCOID:
		case VW_AVG_INT4_FUNCOID:
		case VW_AVG_INT2_FUNCOID:
			/*
			 * The avg(intN) transition state is a 2-element int8 array
			 * (int8_avg_accum); its payload starts behind the array
			 * header, so walk through ARR_DATA_PTR -- casting the datum
			 * pointer directly writes into the header and the final
			 * function then fails its "expected 2-element int8 array"
			 * check.
			 */
			trans = (Int8TransTypeData *)
				ARR_DATA_PTR(DatumGetArrayTypeP(f->transValue));
			trans->count--;
			if (f->winfnoid == VW_AVG_INT8_FUNCOID)
				trans->sum -= DatumGetInt64(value);
			else if (f->winfnoid == VW_AVG_INT4_FUNCOID)
				trans->sum -= (int64) DatumGetInt32(value);
			else
				trans->sum -= (int64) DatumGetInt16(value);
			break;
		case VW_AVG_NUMERIC_FUNCOID:
		case VW_SUM_NUMERIC_FUNCOID:
			vwin_numeric_rebuild(state, f);
			break;
		default:
			/* unreachable: the plan gate whitelists these only */
			break;
	}
}

/*
 * Fold one row's argument values into the transition state; the
 * strictness handling follows call_transfunc in nodeWindowAgg.c.
 */
static void
vwin_advance(VectorWindowAggState *state, VectorWindowFuncState *f, int row)
{
	LOCAL_FCINFO(fcinfo, FUNC_MAX_ARGS);
	Datum		newVal;
	int			i;
	MemoryContext oldcontext;

	/*
	 * numeric sum/avg: the fmgr transfn (numeric_avg_accum) accumulates
	 * through base-10000 digit arrays with no int128 window, so feed the
	 * state directly — deferred mantissa first, then an exactly decoded
	 * datum, then the detoast-free generic datum path (the same ladder
	 * the group aggregate driver runs).
	 */
	if (f->numeric_fast)
	{
		bool		argnull;
		Datum		value = VectorExprGetValue(f->argexprs[0], row, &argnull);
		int64		mant;
		int			scale;
		int			dscale;
		NumericAggState *aggstate;

		if (argnull)
			return;

		/* the non-strict transfn creates its state on the first call */
		if (f->transValueIsNull)
		{
			oldcontext = MemoryContextSwitchTo(state->wstate->aggcontext);
			aggstate = makeNumericAggStateCurrentContext(false);
			MemoryContextSwitchTo(oldcontext);
			f->transValue = PointerGetDatum(aggstate);
			f->transValueIsNull = false;
		}
		else
			aggstate = (NumericAggState *) DatumGetPointer(f->transValue);

		if (VectorExprGetDeferredNumeric(f->argexprs[0], row, &mant, &dscale))
		{
			/* no scratch allocations on this path */
			if (!numeric_agg_fast_window_add(aggstate, mant, dscale, dscale))
				do_numeric_accum_fast(aggstate, mant, dscale, dscale);
			return;
		}
		oldcontext = MemoryContextSwitchTo(state->scratch);
		if (numeric_decode_fast_datum(value, &mant, &scale, &dscale))
		{
			if (!numeric_agg_fast_window_add(aggstate, mant, scale, dscale))
				do_numeric_accum_fast(aggstate, mant, scale, dscale);
		}
		else
			do_numeric_accum_datum(aggstate, value);
		MemoryContextSwitchTo(oldcontext);
		return;
	}

	oldcontext = MemoryContextSwitchTo(state->scratch);

	for (i = 0; i < f->numArguments; i++)
	{
		fcinfo->args[i + 1].value = VectorExprGetValue(f->argexprs[i], row,
													   &fcinfo->args[i + 1].isnull);
	}

	if (f->transfn.fn_strict)
	{
		for (i = 0; i < f->numArguments; i++)
		{
			if (fcinfo->args[i + 1].isnull)
			{
				MemoryContextSwitchTo(oldcontext);
				return;
			}
		}

		if (f->transValueCount == 0 && f->transValueIsNull)
		{
			MemoryContextSwitchTo(state->wstate->aggcontext);
			f->transValue = datumCopy(fcinfo->args[1].value,
									  f->transtypeByVal, f->transtypeLen);
			f->transValueIsNull = false;
			f->transValueCount = 1;
			MemoryContextSwitchTo(oldcontext);
			return;
		}

		if (f->transValueIsNull)
		{
			/*
			 * A strict transition function returned NULL earlier: the
			 * NULL state propagates to the end (no inverse transition
			 * exists in the v1 frames).
			 */
			MemoryContextSwitchTo(oldcontext);
			return;
		}
	}

	InitFunctionCallInfoData(*fcinfo, &f->transfn, f->numArguments + 1,
							 f->inputcollation, (void *) state->wstate, NULL);
	fcinfo->args[0].value = f->transValue;
	fcinfo->args[0].isnull = f->transValueIsNull;
	state->wstate->curaggcontext = state->wstate->aggcontext;
	newVal = FunctionCallInvoke(fcinfo);
	state->wstate->curaggcontext = NULL;

	f->transValueCount++;

	if (!f->transtypeByVal &&
		DatumGetPointer(newVal) != DatumGetPointer(f->transValue))
	{
		if (!fcinfo->isnull)
		{
			MemoryContextSwitchTo(state->wstate->aggcontext);
			if (DatumIsReadWriteExpandedObject(newVal, false,
											   f->transtypeLen) &&
				MemoryContextGetParent(DatumGetEOHP(newVal)->eoh_context) ==
				CurrentMemoryContext)
				 /* adopt the aggcontext-owned value */ ;
			else
				newVal = datumCopy(newVal, f->transtypeByVal,
								   f->transtypeLen);
		}
		if (!f->transValueIsNull)
		{
			if (DatumIsReadWriteExpandedObject(f->transValue, false,
											   f->transtypeLen))
				DeleteExpandedObject(f->transValue);
			else
				pfree(DatumGetPointer(f->transValue));
		}
	}

	MemoryContextSwitchTo(oldcontext);
	f->transValue = newVal;
	f->transValueIsNull = fcinfo->isnull;
}

/* ---------------------------------------------------------------------
 * Partition / peer streaming
 * --------------------------------------------------------------------- */

static bool
vwin_keys_same(VectorWindowAggState *state, FmgrInfo *eqs, Oid *collations,
			   int *attnos, int ncols, Datum *prev, bool *prev_null,
			   VectorBatch *input, int row)
{
	int			i;

	for (i = 0; i < ncols; i++)
	{
		bool		isnull = VectorBatchIsNull(input, attnos[i], row);

		if (isnull != prev_null[i])
			return false;
		if (!isnull && !DatumGetBool(FunctionCall2Coll(&eqs[i], collations[i],
													   prev[i],
													   VectorBatchGetDatum(input, attnos[i], row))))
			return false;
	}
	return true;
}

static void
vwin_save_keys(VectorWindowAggState *state, VectorBatch *input, int row)
{
	MemoryContext oldcontext = MemoryContextSwitchTo(state->key_context);
	int			i;

	for (i = 0; i < state->part_ncols; i++)
	{
		int			attno = state->part_attnos[i];

		state->prev_part_null[i] = VectorBatchIsNull(input, attno, row);
		if (!state->prev_part_null[i])
			state->prev_part[i] =
				datumCopy(VectorBatchGetDatum(input, attno, row),
						  state->input->columns[attno].typbyval,
						  state->input->columns[attno].typlen);
	}
	for (i = 0; i < state->ord_ncols; i++)
	{
		int			attno = state->ord_attnos[i];

		state->prev_ord_null[i] = VectorBatchIsNull(input, attno, row);
		if (!state->prev_ord_null[i])
			state->prev_ord[i] =
				datumCopy(VectorBatchGetDatum(input, attno, row),
						  state->input->columns[attno].typbyval,
						  state->input->columns[attno].typlen);
	}
	MemoryContextSwitchTo(oldcontext);
}

/*
 * Begin a partition: reset the shared aggcontext and every transition,
 * drop the previous row's keys.
 */
static void
vwin_begin_partition(VectorWindowAggState *state)
{
	MemoryContext oldcontext;
	int			fi;

	if (state->nfuncs > 0)
	{
		/*
		 * All transitions are owned by the shared aggcontext, so one
		 * reset clears them together (the row executor does the same at
		 * its partition boundary).
		 */
		MemoryContextResetAndDeleteChildren(state->wstate->aggcontext);
	}
	for (fi = 0; fi < state->nfuncs; fi++)
	{
		VectorWindowFuncState *f = &state->funcs[fi];

		if (f->kind != VW_AGG)
		{
			/*
			 * The delay line lives in key_context, reset below: drop the
			 * stale pointers with it.
			 */
			f->lag_vals = NULL;
			f->lag_nulls = NULL;
			f->lag_head = 0;
			f->lag_count = 0;
			f->have_anchor = false;
			f->sl_vals = NULL;
			f->sl_nulls = NULL;
			f->sl_head = 0;
			f->sl_count = 0;
			f->w_vals = NULL;
			f->w_seqs = NULL;
			f->w_head = 0;
			f->w_count = 0;
			f->lead_args = NULL;
			f->lead_argnulls = NULL;
			f->lead_cap = 0;
			continue;
		}
		if (f->initValueIsNull)
			f->transValue = f->initValue;
		else
		{
			oldcontext = MemoryContextSwitchTo(state->wstate->aggcontext);
			f->transValue = datumCopy(f->initValue, f->transtypeByVal,
									  f->transtypeLen);
			MemoryContextSwitchTo(oldcontext);
		}
		f->transValueIsNull = f->initValueIsNull;
		f->transValueCount = 0;
		f->result_isnull = true;
		if (f->sliding)
		{
			/*
			 * The delay line and the wedge live in key_context, reset
			 * below: drop the stale pointers so the lazy allocators
			 * rebuild them for the new partition.
			 */
			f->sl_vals = NULL;
			f->sl_nulls = NULL;
			f->sl_head = 0;
			f->sl_count = 0;
			f->w_vals = NULL;
			f->w_seqs = NULL;
			f->w_head = 0;
			f->w_count = 0;
			f->cap_vals = NULL;
			f->cap_nulls = NULL;
			f->cap_cap = 0;
		}
	}
	state->rownum = 0;
	state->peer_first_rownum = 0;
	state->dense_count = 0;
	MemoryContextReset(state->key_context);
	if (state->lead_delay > 0)
	{
		MemoryContextReset(state->q_context);
		/*
		 * The per-column arrays died with the context reset; rebuild the
		 * pointer arrays in the fresh one (the column arrays grow lazily
		 * in vwin_q_grow).
		 */
		state->q_vals = palloc0(sizeof(Datum *) * state->ncols);
		state->q_nulls = palloc0(sizeof(bool *) * state->ncols);
		state->q_capacity = 0;
		state->q_nrows = 0;
		state->q_emitted = 0;
		state->q_arrived = 0;
	}
	state->have_partition = true;
}

/*
 * Close the current peer group: freeze the group's context (first row
 * number, dense count, finalized deferred-aggregate values copied into
 * the pending store context) before the caller moves the counters on to
 * the next group or partition.
 */
static void
vwin_close_peer(VectorWindowAggState *state)
{
	MemoryContext oldcontext;
	int			fi;

	if (!state->pend_mode)
		return;
	Assert(state->pend_nrows > 0);
	oldcontext = MemoryContextSwitchTo(state->pend_context);
	for (fi = 0; fi < state->nfuncs; fi++)
	{
		VectorWindowFuncState *f = &state->funcs[fi];

		if (f->kind != VW_AGG || !state->range_mode)
			continue;
		f->result = vwin_finalize(state, f, &f->result_isnull);
		if (!f->result_isnull)
			f->result = datumCopy(f->result, f->resulttypeByVal,
								  f->resulttypeLen);
	}
	state->pend_first_rownum = state->peer_first_rownum;
	state->pend_rowbase = state->peer_first_rownum;
	state->pend_dense = state->dense_count;
	MemoryContextSwitchTo(oldcontext);
}

/*
 * Emit one row into the output batch (stream mode: no deferred
 * aggregates).  The caller has switched to the batch's varlena context.
 */
/*
 * The offset-family value for the row being consumed: first_value
 * anchors on the partition's first argument, last_value reads the
 * current row (the accepted frame ends at CURRENT ROW), lag reads the
 * delay line and then appends the current row's argument.  The state
 * mutation happens exactly once per consumed row, here — the caller is
 * either the arrival-time pending store or the immediate emission.
 */
static void
vwin_offset_value(VectorWindowAggState *state, VectorWindowFuncState *f,
				  VectorBatch *input, int row, Datum *value, bool *isnull)
{
	Datum		arg;
	bool		argnull;

	switch (f->kind)
	{
		case VW_FIRST_VALUE:
			if (!f->have_anchor)
			{
				MemoryContext oldcontext =
					MemoryContextSwitchTo(state->key_context);

				arg = VectorExprGetValue(f->argexprs[0], row, &argnull);
				f->anchor_val = argnull ? (Datum) 0 :
					datumCopy(arg,
							  state->out->columns[f->outcol].typbyval,
							  state->out->columns[f->outcol].typlen);
				f->anchor_null = argnull;
				f->have_anchor = true;
				MemoryContextSwitchTo(oldcontext);
			}
			*value = f->anchor_val;
			*isnull = f->anchor_null;
			break;
		case VW_LAST_VALUE:
			*value = VectorExprGetValue(f->argexprs[0], row, isnull);
			break;
		case VW_LAG:
			if (f->lag_count < f->lag_offset)
			{
				*value = f->default_val;
				*isnull = f->default_null;
			}
			else
			{
				*value = f->lag_vals[f->lag_head];
				*isnull = f->lag_nulls[f->lag_head];
			}
			/* append the current row's argument to the delay line */
			arg = VectorExprGetValue(f->argexprs[0], row, &argnull);
			MemoryContextSwitchTo(state->key_context);
			if (f->lag_vals == NULL)
			{
				f->lag_vals = MemoryContextAlloc(state->key_context,
												 sizeof(Datum) * f->lag_offset);
				f->lag_nulls = MemoryContextAlloc(state->key_context,
												  sizeof(bool) * f->lag_offset);
			}
			if (!argnull)
				arg = datumCopy(arg,
								state->out->columns[f->outcol].typbyval,
								state->out->columns[f->outcol].typlen);
			f->lag_vals[f->lag_head] = arg;
			f->lag_nulls[f->lag_head] = argnull;
			f->lag_head = (f->lag_head + 1) % f->lag_offset;
			if (f->lag_count < f->lag_offset)
				f->lag_count++;
			MemoryContextSwitchTo(state->context);
			break;
		default:
			*value = (Datum) 0;
			*isnull = true;
			break;
	}
}

/* ---------------------------------------------------------------------
 * The lead delay queue
 * ---------------------------------------------------------------------
 */

/*
 * Grow the per-column queue arrays to hold at least nrows rows.  The
 * arrays are linear and append-only within one partition; both die with
 * q_context at the partition boundary.
 */
static void
vwin_q_grow(VectorWindowAggState *state, int64 nrows)
{
	int			col;
	int64		newcap = state->q_capacity ? state->q_capacity : 1024;
	MemoryContext oldcontext;

	while (newcap < nrows)
		newcap *= 2;
	if (newcap == state->q_capacity)
		return;
	oldcontext = MemoryContextSwitchTo(state->q_context);
	for (col = 0; col < state->ncols; col++)
	{
		int64		c;

		if (state->q_vals[col] == NULL)
		{
			state->q_vals[col] = palloc0(sizeof(Datum) * newcap);
			state->q_nulls[col] = palloc0(sizeof(bool) * newcap);
		}
		else
		{
			state->q_vals[col] = repalloc(state->q_vals[col],
										  sizeof(Datum) * newcap);
			state->q_nulls[col] = repalloc(state->q_nulls[col],
										   sizeof(bool) * newcap);
			for (c = state->q_capacity; c < newcap; c++)
			{
				state->q_vals[col][c] = (Datum) 0;
				state->q_nulls[col][c] = true;
			}
		}
	}
	state->q_capacity = newcap;
	MemoryContextSwitchTo(oldcontext);
}

/*
 * Append the staged row to the queue.  Lead columns are not stored:
 * their values materialize at release, from the per-lead capture.
 */
static void
vwin_q_append_stage(VectorWindowAggState *state)
{
	int			col;
	int64		i = state->q_nrows;

	vwin_q_grow(state, i + 1);
	MemoryContextSwitchTo(state->q_context);
	for (col = 0; col < state->ncols; col++)
	{
		VectorWindowFuncState *f = state->col_func[col] >= 0 ?
			&state->funcs[state->col_func[col]] : NULL;

		if (f != NULL && (f->kind == VW_LEAD ||
						  (f->kind == VW_AGG && f->sliding &&
						   state->frame_delay > 0)))
			continue;
		/*
		 * Copy by-reference values into q_context: the stage's datums
		 * point into the input batch's storage, which recycles at the
		 * next fill while the queue row lives until the partition ends.
		 */
		state->q_vals[col][i] =
			state->stage_nulls[col] ? (Datum) 0 :
			datumCopy(state->stage_vals[col],
					  state->out->columns[col].typbyval,
					  state->out->columns[col].typlen);
		state->q_nulls[col][i] = state->stage_nulls[col];
	}
	state->q_nrows++;
	MemoryContextSwitchTo(state->context);
}

/*
 * A sliding aggregate with a following offset captures its finalized
 * answer at each arrival: the transition state covers exactly the
 * completing row's frame once the row advanced.  idx numbers the
 * capture slot; tail rows of a partition capture after extra retreats
 * through the same path.
 */
static void
vwin_cap_sliding(VectorWindowAggState *state, VectorWindowFuncState *f,
				 int64 idx)
{
	if (f->cap_vals == NULL)
	{
		f->cap_vals = MemoryContextAlloc(state->q_context,
										 sizeof(Datum) * 1024);
		f->cap_nulls = MemoryContextAlloc(state->q_context,
										  sizeof(bool) * 1024);
		f->cap_cap = 1024;
	}
	else if (idx >= f->cap_cap)
	{
		while (idx >= f->cap_cap)
			f->cap_cap *= 2;
		f->cap_vals = repalloc(f->cap_vals, sizeof(Datum) * f->cap_cap);
		f->cap_nulls = repalloc(f->cap_nulls, sizeof(bool) * f->cap_cap);
	}
	if (OidIsValid(f->finalfn.fn_oid))
	{
		LOCAL_FCINFO(ffinfo, 1);
		Datum		res;

		InitFunctionCallInfoData(*ffinfo, &f->finalfn, 1,
								 f->inputcollation,
								 (void *) state->wstate, NULL);
		ffinfo->args[0].value = f->transValue;
		ffinfo->args[0].isnull = f->transValueIsNull;
		res = FunctionCallInvoke(ffinfo);
		f->cap_nulls[idx] = ffinfo->isnull;
		f->cap_vals[idx] = !ffinfo->isnull ?
			datumCopy(res, f->resulttypeByVal, f->resulttypeLen) :
			(Datum) 0;
	}
	else
	{
		f->cap_vals[idx] = f->transValue;
		f->cap_nulls[idx] = f->transValueIsNull;
	}
}

/*
 * Capture the lead functions' arguments for the row being consumed.
 * The captured values live in q_context for the rest of the partition.
 */
static void
vwin_lead_capture(VectorWindowAggState *state, VectorBatch *input, int row)
{
	int			fi;
	int			i = state->q_arrived;

	MemoryContextSwitchTo(state->q_context);
	for (fi = 0; fi < state->nfuncs; fi++)
	{
		VectorWindowFuncState *f = &state->funcs[fi];
		Datum		arg;
		bool		argnull;

		if (f->kind == VW_AGG)
		{
			/*
			 * A sliding aggregate with a following offset captures its
			 * finalized answer at each arrival: the transition state
			 * covers exactly this row's frame once the row advanced.
			 */
			if (!(f->sliding && state->frame_delay > 0))
				continue;
			vwin_cap_sliding(state, f, i);
			continue;
		}
		if (f->kind != VW_LEAD)
			continue;
		if (f->lead_args == NULL)
		{
			f->lead_args = MemoryContextAlloc(state->q_context,
											  sizeof(Datum) * 1024);
			f->lead_argnulls = MemoryContextAlloc(state->q_context,
												  sizeof(bool) * 1024);
			f->lead_cap = 1024;
		}
		else if (i >= f->lead_cap)
		{
			while (i >= f->lead_cap)
				f->lead_cap *= 2;
			f->lead_args = repalloc(f->lead_args,
									sizeof(Datum) * f->lead_cap);
			f->lead_argnulls = repalloc(f->lead_argnulls,
										sizeof(bool) * f->lead_cap);
		}
		arg = VectorExprGetValue(f->argexprs[0], row, &argnull);
		if (!argnull)
			arg = datumCopy(arg,
							state->out->columns[f->outcol].typbyval,
							state->out->columns[f->outcol].typlen);
		f->lead_args[i] = arg;
		f->lead_argnulls[i] = argnull;
	}
	state->q_arrived++;
	MemoryContextSwitchTo(state->context);
}

/*
 * Write one queued row into the output batch.  The row's absolute index
 * is q_emitted; a lead column reads the capture at q_emitted + offset,
 * or the default when that row has not arrived (partition tail).
 */
static void
vwin_q_emit_row(VectorWindowAggState *state, int outr)
{
	VectorBatch *out = state->out;
	int			i = state->q_emitted;
	int			col;

	MemoryContextSwitchTo(out->varlena_context);
	for (col = 0; col < state->ncols; col++)
	{
		VectorColumn *column = &out->columns[col];
		VectorWindowFuncState *f = state->col_func[col] >= 0 ?
			&state->funcs[state->col_func[col]] : NULL;
		Datum		value = (Datum) 0;
		bool		isnull = true;

		if (f != NULL && f->kind == VW_LEAD)
		{
			if (i + f->lag_offset < state->q_arrived)
			{
				value = f->lead_args[i + f->lag_offset];
				isnull = f->lead_argnulls[i + f->lag_offset];
			}
			else
			{
				value = f->default_val;
				isnull = f->default_null;
			}
		}
		else if (f != NULL && f->kind == VW_AGG && f->sliding &&
				 state->frame_delay > 0)
		{
			int64		idx = i + state->frame_delay;

			if (idx <= state->q_arrived - 1)
			{
				value = f->cap_vals[idx];
				isnull = f->cap_nulls[idx];
			}
			else
			{
				/*
				 * A tail row's frame clamps at the partition end.
				 * Release the entries that left the frame's front --
				 * the front row of output row i is i - k1, where
				 * k1 is the preceding offset -- then capture fresh.
				 */
				int64		front = i - (state->frame_k -
										 state->frame_delay - 1);

				if (f->wedge)
				{
					/*
					 * w_seqs holds 1-based row numbers; front is a
					 * 0-based row index, so the leave test is <=.
					 */
					while (f->w_count > 0 &&
						   f->w_seqs[f->w_head] <= front)
					{
						f->w_head = (f->w_head + 1) % state->frame_k;
						f->w_count--;
					}
					if (f->w_count > 0)
					{
						f->transValue = f->w_vals[f->w_head];
						f->transValueIsNull = false;
					}
					else
						f->transValueIsNull = true;
				}
				else
				{
					while (f->sl_count > 0 &&
						   state->q_arrived - f->sl_count < front)
					{
						vwin_retreat(state, f,
									 f->sl_vals[f->sl_head],
									 f->sl_nulls[f->sl_head]);
						f->sl_head = (f->sl_head + 1) % state->frame_k;
						f->sl_count--;
					}
				}
				vwin_cap_sliding(state, f, idx);
				value = f->cap_vals[idx];
				isnull = f->cap_nulls[idx];
			}
		}
		else
		{
			value = state->q_vals[col][i];
			isnull = state->q_nulls[col][i];
		}
		if (!isnull)
			value = VectorBatchCopyDatumInContext(out, col, value, false);
		VectorColumnSetDatum(column, outr, value, isnull);
	}
	state->q_emitted++;
	MemoryContextSwitchTo(state->context);
}

/*
 * Release queued rows into the output batch while their lead lookahead
 * has arrived.  Returns the new output row count.
 */
static int
vwin_q_release(VectorWindowAggState *state, int out_nrows)
{
	VectorBatch *out = state->out;

	while (state->q_emitted + state->lead_delay < state->q_arrived &&
		   state->q_emitted < state->q_nrows &&
		   out_nrows < out->capacity)
	{
		vwin_q_emit_row(state, out_nrows);
		out_nrows++;
	}
	return out_nrows;
}

/*
 * Partition close: release every queued row; the tail's lead columns
 * take their defaults.  Returns the new output row count.
 */
static int
vwin_q_flush_all(VectorWindowAggState *state, int out_nrows)
{
	VectorBatch *out = state->out;

	while (state->q_emitted < state->q_nrows &&
		   out_nrows < out->capacity)
	{
		vwin_q_emit_row(state, out_nrows);
		out_nrows++;
	}
	return out_nrows;
}

static int
vwin_out_row(VectorWindowAggState *state, VectorBatch *input, int row,
			 int outr)
{
	VectorBatch *out = state->out;
	int			col;

	for (col = 0; col < state->ncols; col++)
	{
		VectorWindowFuncState *f = state->col_func[col] >= 0 ?
			&state->funcs[state->col_func[col]] : NULL;
		Datum		value = (Datum) 0;
		bool		isnull = true;

		if (state->col_input[col] >= 0)
		{
			int			attno = state->col_input[col];

			isnull = VectorBatchIsNull(input, attno, row);
			if (!isnull)
				value = VectorBatchGetDatum(input, attno, row);
		}
		else
		{
			switch (f->kind)
			{
				case VW_ROW_NUMBER:
					value = Int64GetDatum(state->rownum);
					isnull = false;
					break;
				case VW_RANK:
					value = Int64GetDatum(state->peer_first_rownum);
					isnull = false;
					break;
				case VW_DENSE_RANK:
					value = Int64GetDatum(state->dense_count);
					isnull = false;
					break;
				case VW_LAG:
				case VW_FIRST_VALUE:
				case VW_LAST_VALUE:
					vwin_offset_value(state, f, input, row, &value,
									  &isnull);
					break;
				default:
					value = vwin_finalize(state, f, &isnull);
					break;
			}
		}
		state->stage_vals[col] = value;
		state->stage_nulls[col] = isnull;
	}
	if (state->lead_delay > 0)
	{
		/* the row waits in the queue for its lead lookahead */
		vwin_q_append_stage(state);
		return vwin_q_release(state, outr);
	}
	MemoryContextSwitchTo(out->varlena_context);
	for (col = 0; col < state->ncols; col++)
	{
		VectorColumn *column = &out->columns[col];

		if (!state->stage_nulls[col])
			state->stage_vals[col] =
				VectorBatchCopyDatumInContext(out, col,
											  state->stage_vals[col],
											  false);
		VectorColumnSetDatum(column, outr, state->stage_vals[col],
							 state->stage_nulls[col]);
	}
	MemoryContextSwitchTo(state->context);
	return outr + 1;
}

/*
 * The sliding-frame min/max wedge keys on the plain int64 image of the
 * argument, whatever the argument's width.
 */
static inline int64
vwin_wedge_key(VectorWindowFuncState *f, Datum d)
{
	switch (f->winfnoid)
	{
		case VW_MIN_INT8_FUNCOID:
		case VW_MAX_INT8_FUNCOID:
			return DatumGetInt64(d);
		case VW_MIN_INT4_FUNCOID:
		case VW_MAX_INT4_FUNCOID:
		case VW_MIN_DATE_FUNCOID:
		case VW_MAX_DATE_FUNCOID:
			/* date is a by-value int32 day count: signed compare */
			return DatumGetInt32(d);
		default:
			return DatumGetInt16(d);
	}
}

/*
 * Three-way compare of two wedge entries following the type's ordering.
 * Floats follow float8_cmp_internal: NaN sorts greatest and minus zero
 * equals plus zero, matching the float smaller/larger transition
 * functions; the caller pops the back on a tie, so the newest of two
 * equal values survives exactly as the row executor's chain does.
 */
static inline int
vwin_wedge_cmp(VectorWindowFuncState *f, Datum a, Datum b)
{
	switch (f->winfnoid)
	{
		case VW_MIN_FLOAT4_FUNCOID:
		case VW_MAX_FLOAT4_FUNCOID:
		case VW_MIN_FLOAT8_FUNCOID:
		case VW_MAX_FLOAT8_FUNCOID:
			{
				float8		fa = (f->winfnoid == VW_MIN_FLOAT4_FUNCOID ||
								  f->winfnoid == VW_MAX_FLOAT4_FUNCOID) ?
					(float8) DatumGetFloat4(a) : DatumGetFloat8(a);
				float8		fb = (f->winfnoid == VW_MIN_FLOAT4_FUNCOID ||
								  f->winfnoid == VW_MAX_FLOAT4_FUNCOID) ?
					(float8) DatumGetFloat4(b) : DatumGetFloat8(b);

				if (isnan(fa))
					return isnan(fb) ? 0 : 1;
				if (isnan(fb))
					return -1;
				return (fa > fb) - (fa < fb);
			}
		case VW_MIN_TEXT_FUNCOID:
		case VW_MAX_TEXT_FUNCOID:
			{
				int			c = varstr_cmp(VARDATA_ANY(DatumGetPointer(a)),
										   VARSIZE_ANY_EXHDR(DatumGetPointer(a)),
										   VARDATA_ANY(DatumGetPointer(b)),
										   VARSIZE_ANY_EXHDR(DatumGetPointer(b)),
										   f->inputcollation);

				return (c > 0) - (c < 0);
			}
		default:
		{
			int64		ka = vwin_wedge_key(f, a);
			int64		kb = vwin_wedge_key(f, b);

			return (ka > kb) - (ka < kb);
		}
	}
}

/*
 * Advance a sliding ROWS-frame min/max one row.  The wedge is a
 * monotonic deque of (value, rownum): the front holds the frame's
 * answer, the back pops while it would bury the arriving value, and
 * the front pops when its row leaves the frame.  NULL rows skip both
 * ends and read the current front unchanged.
 */
static void
vwin_wedge_step(VectorWindowAggState *state, VectorWindowFuncState *f,
				VectorBatch *input, int row)
{
	bool		is_min = f->winfnoid == VW_MIN_INT8_FUNCOID ||
		f->winfnoid == VW_MIN_INT4_FUNCOID ||
		f->winfnoid == VW_MIN_INT2_FUNCOID ||
		f->winfnoid == VW_MIN_FLOAT4_FUNCOID ||
		f->winfnoid == VW_MIN_FLOAT8_FUNCOID ||
		f->winfnoid == VW_MIN_TEXT_FUNCOID;
	bool		isnull;
	Datum		value;
	value = VectorExprGetValue(f->argexprs[0], row, &isnull);
	/* a by-reference argument is copied into key_context: the input
	 * batch recycles while the wedge holds the entry until the
	 * partition ends */
	if (!isnull && (f->winfnoid == VW_MIN_TEXT_FUNCOID ||
					f->winfnoid == VW_MAX_TEXT_FUNCOID))
	{
		MemoryContext ccxt = MemoryContextSwitchTo(state->key_context);

		value = datumCopy(value, false, -1);
		MemoryContextSwitchTo(ccxt);
	}

	if (f->w_vals == NULL)
	{
		f->w_vals = MemoryContextAlloc(state->key_context,
									   sizeof(Datum) * state->frame_k);
		f->w_seqs = MemoryContextAlloc(state->key_context,
									   sizeof(int64) * state->frame_k);
	}

	/* the row leaving the frame drops the front when it is that row */
	if (state->rownum > state->frame_k && f->w_count > 0 &&
		f->w_seqs[f->w_head] == state->rownum - state->frame_k)
	{
		f->w_head = (f->w_head + 1) % state->frame_k;
		f->w_count--;
	}

	if (!isnull)
	{
		/* pop the buried backs: a worse-or-equal tail can never win */
		while (f->w_count > 0)
		{
			int			back = (f->w_head + f->w_count - 1) % state->frame_k;
			int			cmp = vwin_wedge_cmp(f, f->w_vals[back], value);

			if (is_min ? cmp >= 0 : cmp <= 0)
				f->w_count--;
			else
				break;
		}

		f->w_vals[(f->w_head + f->w_count) % state->frame_k] = value;
		f->w_seqs[(f->w_head + f->w_count) % state->frame_k] = state->rownum;
		f->w_count++;
	}

	if (f->w_count > 0)
	{
		f->transValue = f->w_vals[f->w_head];
		f->transValueIsNull = false;
	}
	else
		f->transValueIsNull = true;
}

/*
 * Consume the next selected row of the input batch.  Returns false
 * without consuming when the row opens a new peer group while the
 * closed group's rows still wait in pending: the caller drains pending
 * into the output batch first, then calls again.
 */
static bool
vwin_process_row(VectorWindowAggState *state, int *out_nrows)
{
	VectorBatch *input = state->input;
	int			row = VectorBatchSelectedRow(input, state->input_row);
	int			fi;
	bool		new_peer = false;

	if (!state->have_partition)
	{
		vwin_begin_partition(state);
		new_peer = true;
	}
	else if (!vwin_keys_same(state, state->part_eq, state->part_collations,
							 state->part_attnos, state->part_ncols,
							 state->prev_part, state->prev_part_null,
							 input, row))
	{
		if (!state->group_closed)
		{
			vwin_close_peer(state);
			state->group_closed = true;
		}
		if (state->pend_nrows > 0)
			return false;
		if (state->lead_delay > 0 &&
			(state->q_emitted < state->q_nrows ||
			 state->q_emitted < state->q_arrived))
		{
			/*
			 * The partition's queued rows must release first, the tail
			 * with its default lead values: begin_partition resets the
			 * queue.
			 */
			state->drain_switch = true;
			return false;
		}
		vwin_begin_partition(state);
		new_peer = true;
	}
	else if (!vwin_keys_same(state, state->ord_eq, state->ord_collations,
							 state->ord_attnos, state->ord_ncols,
							 state->prev_ord, state->prev_ord_null,
							 input, row))
	{
		if (!state->group_closed)
		{
			vwin_close_peer(state);
			state->group_closed = true;
		}
		if (state->pend_nrows > 0)
			return false;
		new_peer = true;
	}

	/* the row is ours: advance the cursor and fold it in */
	state->input_row++;
	state->group_closed = false;
	state->rownum++;
	if (new_peer)
	{
		state->peer_first_rownum = state->rownum;
		state->dense_count++;
	}
	vwin_save_keys(state, input, row);

	for (fi = 0; fi < state->nfuncs; fi++)
	{
		VectorWindowFuncState *f = &state->funcs[fi];

		if (f->kind != VW_AGG)
			continue;
		if (f->wedge)
		{
			/* the wedge drives the whole frame: no transfn call */
			vwin_wedge_step(state, f, input, row);
			continue;
		}
		if (f->sliding && state->rownum > state->frame_k)
		{
			/*
			 * The row leaving the sliding frame: the delay line's oldest
			 * entry, always present once the frame has been full.  The
			 * head stays put here: the append below overwrites this slot
			 * and advances the head by exactly one per arrival, so the
			 * ring walks the frame rows one slot at a time.
			 */
			vwin_retreat(state, f,
						 f->sl_vals[f->sl_head],
						 f->sl_nulls[f->sl_head]);
		}
		vwin_advance(state, f, row);
		if (f->sliding)
		{
			Datum		arg = (Datum) 0;
			bool		argnull = false;

			if (f->sl_vals == NULL)
			{
				f->sl_vals = MemoryContextAlloc(state->key_context,
												sizeof(Datum) * state->frame_k);
				f->sl_nulls = MemoryContextAlloc(state->key_context,
												 sizeof(bool) * state->frame_k);
			}
			/* count(*) carries no argument; its retreat ignores the
			 * value and counts the row anyway.  By-ref arguments
			 * (numeric) are copied into key_context: the batch storage
			 * recycles at the next fill while the ring holds the entry
			 * until the partition ends. */
			if (f->numArguments > 0)
			{
				arg = VectorExprGetValue(f->argexprs[0], row, &argnull);
				if (!argnull && !f->argtypeByVal)
				{
					MemoryContext ccxt =
						MemoryContextSwitchTo(state->key_context);

					arg = datumCopy(arg, false, f->argtypeLen);
					MemoryContextSwitchTo(ccxt);
				}
			}
			f->sl_vals[f->sl_head] = arg;
			f->sl_nulls[f->sl_head] = argnull;
			f->sl_head = (f->sl_head + 1) % state->frame_k;
			if (f->sl_count < state->frame_k)
				f->sl_count++;
		}
	}

	/* lead functions capture their argument before anything emits */
	if (state->lead_delay > 0)
		vwin_lead_capture(state, input, row);

	if (state->pend_mode)
		vwin_pend_append(state, input, row);
	else
		*out_nrows = vwin_out_row(state, input, row, *out_nrows);
	return true;
}

/* ---------------------------------------------------------------------
 * Driver
 * --------------------------------------------------------------------- */

/*
 * Evaluate every window-function argument expression batch-wide, once
 * per input batch fill.
 */
static void
vwin_eval_args(VectorWindowAggState *state)
{
	int			fi;
	int			i;

	if (state->args_gen == state->input->gen)
		return;
	state->args_gen = state->input->gen;
	for (fi = 0; fi < state->nfuncs; fi++)
	{
		VectorWindowFuncState *f = &state->funcs[fi];

		/*
		 * Offset-family arguments need the same batch-wide evaluation:
		 * a computed expression fills the root value array here, and
		 * the per-row reads in the delay line, the lead capture and
		 * vwin_offset_value see every row.  A plain-column argument
		 * compiles to a live batch column read and needs no array, so
		 * evaluating it again is harmless.
		 */
		for (i = 0; i < f->numArguments; i++)
			VectorExprEval(state->input, f->argexprs[i]);
	}
}

bool
VectorWindowAggNextBatch(VectorWindowAggState *state)
{
	VectorBatch *out = state->out;
	Instrumentation *instr = state->wstate->ss.ps.instrument;
	int			out_nrows = 0;

	if (state->done)
		return false;
	VectorBatchReset(out);
	if (instr)
		InstrStartNode(instr);

	while (out_nrows < out->capacity)
	{
		if (state->drain_switch)
		{
			/*
			 * A partition switch waits for the queue: release the tail
			 * rows with their default lead values, then the blocked
			 * boundary check re-runs and switches.
			 */
			out_nrows = vwin_q_flush_all(state, out_nrows);
			if (state->q_emitted >= state->q_nrows)
				state->drain_switch = false;
			continue;
		}
		if (state->pend_nrows > 0 && state->group_closed)
		{
			out_nrows = vwin_pend_flush(state, out_nrows);
			continue;
		}
		if (state->input_row < state->input->nselected)
		{
			/* a blocked return re-enters after the drain above */
			vwin_process_row(state, &out_nrows);
			continue;
		}
		if (state->input_done)
			break;
		if (!VectorSortNextBatch(state->sort, state->input, state->attnos))
		{
			state->input_done = true;
			continue;
		}
		state->input_row = 0;
		MemoryContextReset(state->scratch);
		vwin_eval_args(state);
	}

	/* input exhausted: close the trailing peer group */
	if (state->input_done && !state->eof_flushed && state->have_partition)
	{
		state->eof_flushed = true;
		if (!state->group_closed)
		{
			vwin_close_peer(state);
			state->group_closed = true;
		}
		while (state->pend_nrows > 0 && out_nrows < out->capacity)
			out_nrows = vwin_pend_flush(state, out_nrows);
	}
	if (state->input_done && state->q_emitted < state->q_nrows)
		out_nrows = vwin_q_flush_all(state, out_nrows);
	state->done = state->input_done && state->eof_flushed &&
		state->pend_nrows == 0 &&
		(state->lead_delay == 0 || state->q_emitted >= state->q_nrows);

	VectorBatchSetRowCount(out, out_nrows);
	if (instr)
		InstrStopNode(instr, (double) out_nrows);
	return out->nselected > 0;
}

/* ---------------------------------------------------------------------
 * Create / Destroy / Reset
 * --------------------------------------------------------------------- */

/*
 * The region drained its leaf into the sort before the driver started:
 * the input shell still holds the final drained batch's rows, which are
 * already in the sort — park the cursor past them.
 */
void
VectorWindowAggDrained(VectorWindowAggState *state)
{
	state->input_row = state->input->nselected;
	state->args_gen = state->input->gen;
}

VectorWindowAggState *
VectorWindowAggCreate(MemoryContext parent, WindowAggState *wstate,
					  SortState *sort, VectorBatch *input,
					  const int *attnos)
{
	VectorWindowAggState *state;
	WindowAgg  *node = (WindowAgg *) wstate->ss.ps.plan;
	VectorExprVarMap vars;
	Plan	   *leaf;
	MemoryContext oldcontext;
	ListCell   *lc;
	int			col;
	int			fi = 0;

	leaf = outerPlan(sort->ss.ps.plan);
	Assert(leaf != NULL);

	oldcontext = MemoryContextSwitchTo(parent);
	state = MemoryContextAllocZero(parent, sizeof(VectorWindowAggState));
	state->context = parent;
	state->wstate = wstate;
	state->sort = sort;
	state->input = input;
	state->attnos = attnos;
	state->range_mode =
		(node->frameOptions & FRAMEOPTION_RANGE) != 0;
	state->ncols = list_length(node->plan.targetlist);
	state->out = VectorBatchCreate(parent, ExecGetResultType(&wstate->ss.ps),
								   VECTOR_BATCH_DEFAULT_CAPACITY, false);
	if (state->out->ncols != state->ncols)
	{
		VectorWindowAggDestroy(state);
		MemoryContextSwitchTo(oldcontext);
		return NULL;
	}

	state->col_input = palloc(sizeof(int) * state->ncols);
	state->stage_vals = palloc(sizeof(Datum) * state->ncols);
	state->stage_nulls = palloc(sizeof(bool) * state->ncols);
	{
		int64		off = 0;

		state->frame_k = (node->frameOptions & FRAMEOPTION_ROWS) != 0 &&
			(node->frameOptions & FRAMEOPTION_START_OFFSET) != 0 &&
			node->startOffset != NULL && IsA(node->startOffset, Const) &&
			vwin_frame_offset(castNode(Const, node->startOffset),
							  &off) ? (int) off : 0;
	}
	{
		int64		off = 0;

		state->frame_delay = (node->frameOptions & FRAMEOPTION_ROWS) != 0 &&
			(node->frameOptions & FRAMEOPTION_END_OFFSET) != 0 &&
			node->endOffset != NULL && IsA(node->endOffset, Const) &&
			vwin_frame_offset(castNode(Const, node->endOffset),
							  &off) ? (int) off : 0;
	}
	if (state->frame_k > 0)
	{
		/*
		 * The delay line spans the whole frame: k1 preceding through k2
		 * following holds k1 + k2 + 1 rows.
		 */
		state->frame_k += state->frame_delay + 1;
	}

	state->col_func = palloc(sizeof(int) * state->ncols);
	state->pend_store = palloc0(sizeof(bool) * state->ncols);
	state->funcs = palloc0(sizeof(VectorWindowFuncState) * state->ncols);
	for (col = 0; col < state->ncols; col++)
	{
		state->col_input[col] = -1;	/* no pass-through source yet */
		state->col_func[col] = -1;	/* no window function yet */
	}

	memset(&vars, 0, sizeof(vars));
	vars.estate = wstate->ss.ps.state;
	vars.parent = &wstate->ss.ps;
	vars.allow_correlated = false;
	vars.outer_ncols = list_length(leaf->targetlist);
	vars.outer_attnos = palloc(sizeof(AttrNumber) * Max(vars.outer_ncols, 1));
	{
		ListCell   *tle;

		col = 0;
		if (IsA(leaf, SeqScan))
		{
			SeqScan    *scan = (SeqScan *) leaf;

			vars.scanrelid = scan->scanrelid;
			foreach(tle, leaf->targetlist)
			{
				TargetEntry *te = (TargetEntry *) lfirst(tle);

				if (!IsA(te->expr, Var) ||
					((Var *) te->expr)->varno != scan->scanrelid)
				{
					VectorWindowAggDestroy(state);
					MemoryContextSwitchTo(oldcontext);
					return NULL;
				}
				vars.outer_attnos[col++] = ((Var *) te->expr)->varattno;
			}
		}
		else
		{
			foreach(tle, leaf->targetlist)
			{
				vars.outer_attnos[col] = col + 1;
				col++;
			}
		}
	}

	state->part_ncols = node->partNumCols;
	state->part_attnos = palloc(sizeof(int) * Max(node->partNumCols, 1));
	state->part_eq = palloc0(sizeof(FmgrInfo) * Max(node->partNumCols, 1));
	state->part_collations = palloc(sizeof(Oid) * Max(node->partNumCols, 1));
	for (col = 0; col < node->partNumCols; col++)
	{
		int			attno = attnos[node->partColIdx[col] - 1];

		if (attno < 0 || attno >= input->ncols)
			elog(ERROR, "window partition key is missing from the input "
				 "batch");
		state->part_attnos[col] = attno;
		state->part_collations[col] = node->partCollations[col];
		fmgr_info(get_opcode(node->partOperators[col]), &state->part_eq[col]);
	}
	state->ord_ncols = node->ordNumCols;
	state->ord_attnos = palloc(sizeof(int) * Max(node->ordNumCols, 1));
	state->ord_eq = palloc0(sizeof(FmgrInfo) * Max(node->ordNumCols, 1));
	state->ord_collations = palloc(sizeof(Oid) * Max(node->ordNumCols, 1));
	for (col = 0; col < node->ordNumCols; col++)
	{
		int			attno = attnos[node->ordColIdx[col] - 1];

		if (attno < 0 || attno >= input->ncols)
			elog(ERROR, "window order key is missing from the input batch");
		state->ord_attnos[col] = attno;
		state->ord_collations[col] = node->ordCollations[col];
		fmgr_info(get_opcode(node->ordOperators[col]), &state->ord_eq[col]);
	}

	/* collect window functions and pass-through columns */
	{
		bool		has_agg = false;

		col = 0;				/* the varmap block above left it at the
								 * leaf's targetlist length */
		foreach(lc, node->plan.targetlist)
		{
			TargetEntry *te = (TargetEntry *) lfirst(lc);

			if (IsA(te->expr, WindowFunc))
			{
				WindowFunc *wfunc = (WindowFunc *) te->expr;
				VectorWindowFuncState *f = &state->funcs[fi];
				ListCell   *arglc;

				f->outcol = col;	/* the output column, not the func
									 * index: the offset-family paths
									 * copy through out->columns[outcol] */
				state->col_func[col] = fi;
				if (!wfunc->winagg)
				{
					f->kind = wfunc->winfnoid == VW_ROW_NUMBER_FUNCOID ?
						VW_ROW_NUMBER :
						(wfunc->winfnoid == VW_RANK_FUNCOID ? VW_RANK :
						 VW_DENSE_RANK);
					if (wfunc->winfnoid >= VW_LAG_FUNCOID_MIN &&
						wfunc->winfnoid <= VW_LAG_FUNCOID_MAX)
					{
						Const	   *off = lsecond_node(Const, wfunc->args);

						f->kind = VW_LAG;
						f->lag_offset = DatumGetInt32(off->constvalue);
						f->default_null = true;
						if (list_length(wfunc->args) == 3)
						{
							Const	   *def = lthird_node(Const, wfunc->args);

							f->default_val = def->constvalue;
							f->default_null = def->constisnull;
						}
						f->lag_vals = NULL;
						f->lag_nulls = NULL;
						f->lag_head = 0;
						f->lag_count = 0;
					}
					else if (wfunc->winfnoid == VW_FIRST_VALUE_FUNCOID)
					{
						f->kind = VW_FIRST_VALUE;
						f->have_anchor = false;
					}
					else if (wfunc->winfnoid >= VW_LEAD_FUNCOID_MIN &&
							 wfunc->winfnoid <= VW_LEAD_FUNCOID_MAX)
					{
						Const	   *off = lsecond_node(Const, wfunc->args);

						f->kind = VW_LEAD;
						f->lag_offset = DatumGetInt32(off->constvalue);
						f->default_null = true;
						if (list_length(wfunc->args) == 3)
						{
							Const	   *def = lthird_node(Const, wfunc->args);

							f->default_val = def->constvalue;
							f->default_null = def->constisnull;
						}
					}
					else if (wfunc->winfnoid == VW_LAST_VALUE_FUNCOID)
						f->kind = VW_LAST_VALUE;
					if (f->kind == VW_LAG || f->kind == VW_FIRST_VALUE ||
						f->kind == VW_LAST_VALUE || f->kind == VW_LEAD)
					{
						/*
						 * The argument reads through the same compiled
						 * path the aggregates use; a plain column compiles
						 * to a batch column read (the gate checked it).
						 */
						f->numArguments = 1;
						f->argexprs = palloc0(sizeof(VectorExprState *));
						f->argexprs[0] = VectorExprCompile(parent,
														   linitial(wfunc->args),
														   input, &vars);
						if (f->argexprs[0] == NULL)
						{
							VectorWindowAggDestroy(state);
							MemoryContextSwitchTo(oldcontext);
							return NULL;
						}
					}
				}
				else
				{
					int			i = 0;

					f->kind = VW_AGG;
					has_agg = true;
					f->winfnoid = wfunc->winfnoid;
					vwin_init_peragg(f, wfunc);
					f->sliding = state->frame_k > 0;
					f->wedge = f->sliding &&
						(wfunc->winfnoid == VW_MIN_INT8_FUNCOID ||
						 wfunc->winfnoid == VW_MIN_INT4_FUNCOID ||
						 wfunc->winfnoid == VW_MIN_INT2_FUNCOID ||
						 wfunc->winfnoid == VW_MAX_INT8_FUNCOID ||
						 wfunc->winfnoid == VW_MAX_INT4_FUNCOID ||
						 wfunc->winfnoid == VW_MAX_INT2_FUNCOID ||
						 wfunc->winfnoid == VW_MIN_DATE_FUNCOID ||
						 wfunc->winfnoid == VW_MAX_DATE_FUNCOID ||
						 wfunc->winfnoid == VW_MIN_FLOAT4_FUNCOID ||
						 wfunc->winfnoid == VW_MIN_FLOAT8_FUNCOID ||
						 wfunc->winfnoid == VW_MAX_FLOAT4_FUNCOID ||
						 wfunc->winfnoid == VW_MAX_FLOAT8_FUNCOID ||
						 wfunc->winfnoid == VW_MIN_TEXT_FUNCOID ||
						 wfunc->winfnoid == VW_MAX_TEXT_FUNCOID);
					f->argexprs = wfunc->args != NIL ?
						palloc0(sizeof(VectorExprState *) *
								list_length(wfunc->args)) : NULL;
					foreach(arglc, wfunc->args)
					{
						f->argexprs[i] = VectorExprCompile(parent,
														   (Expr *) lfirst(arglc),
														   input, &vars);
						if (f->argexprs[i] == NULL)
						{
							VectorWindowAggDestroy(state);
							MemoryContextSwitchTo(oldcontext);
							return NULL;
						}
						i++;
					}
					/*
					 * numeric sum/avg (the aggregate OIDs, the same ones
					 * the group aggregate driver keys on): bypass the
					 * digit-array fmgr transfn with the int128 window.
					 */
					f->numeric_fast =
						(wfunc->winfnoid == VW_AVG_NUMERIC_FUNCOID ||
						 wfunc->winfnoid == VW_SUM_NUMERIC_FUNCOID) &&
						f->numArguments == 1;
				}
				fi++;
			}
			else if (IsA(te->expr, Var))
			{
				Var		   *var = (Var *) te->expr;
				int			attno;

				if (var->varno != OUTER_VAR || var->varattno < 1 ||
					var->varlevelsup != 0)
				{
					VectorWindowAggDestroy(state);
					MemoryContextSwitchTo(oldcontext);
					return NULL;
				}
				attno = attnos[var->varattno - 1];
				if (attno < 0 || attno >= input->ncols)
				{
					VectorWindowAggDestroy(state);
					MemoryContextSwitchTo(oldcontext);
					return NULL;
				}
				state->col_input[col] = attno;
			}
			else
			{
				/* e.g. a planner-replaced NULL Const for an unused
				 * subquery output: the batch machinery has no source */
				VectorWindowAggDestroy(state);
				MemoryContextSwitchTo(oldcontext);
				return NULL;
			}
			col++;
		}
		state->nfuncs = fi;

		/*
		 * The whole node carries one frame: RANGE makes every aggregate
		 * peer-deferred and holds rows in the pending store until the
		 * group closes; with ROWS (or without aggregates) every row is
		 * emitted on arrival.
		 */
		state->pend_mode = state->range_mode && has_agg;
		for (col = 0; col < state->ncols; col++)
		{
			VectorWindowFuncState *f = state->col_func[col] >= 0 ?
				&state->funcs[state->col_func[col]] : NULL;
			bool		at_arrival = state->col_input[col] >= 0 ||
				(f != NULL && (f->kind == VW_LAG ||
							   f->kind == VW_FIRST_VALUE ||
							   f->kind == VW_LAST_VALUE));

			state->pend_store[col] = state->pend_mode && at_arrival;
			if (f != NULL && f->kind == VW_LEAD &&
				f->lag_offset > state->lead_delay)
				state->lead_delay = f->lag_offset;
		}
		/* a following-offset frame completes k2 rows after its last row */
		if (state->frame_delay > state->lead_delay)
			state->lead_delay = state->frame_delay;
		if (state->lead_delay > 0)
		{
			state->q_vals = palloc0(sizeof(Datum *) * state->ncols);
			state->q_nulls = palloc0(sizeof(bool *) * state->ncols);
		}
	}

	state->key_context = AllocSetContextCreate(parent,
											   "Vector Window Keys",
											   ALLOCSET_SMALL_SIZES);
	state->pend_context = AllocSetContextCreate(parent,
												"Vector Window Pending",
												ALLOCSET_DEFAULT_SIZES);
	state->q_context = AllocSetContextCreate(parent,
											 "Vector Window Lead Queue",
											 ALLOCSET_DEFAULT_SIZES);
	state->scratch = AllocSetContextCreate(parent,
										   "Vector Window Scratch",
										   ALLOCSET_DEFAULT_SIZES);

	/*
	 * The previous row's key value copies live in key_context, the
	 * arrays holding them here; save_keys refills both per partition.
	 */
	state->prev_part = palloc(sizeof(Datum) * Max(state->part_ncols, 1));
	state->prev_part_null = palloc(sizeof(bool) * Max(state->part_ncols, 1));
	state->prev_ord = palloc(sizeof(Datum) * Max(state->ord_ncols, 1));
	state->prev_ord_null = palloc(sizeof(bool) * Max(state->ord_ncols, 1));

	MemoryContextSwitchTo(oldcontext);
	return state;
}

void
VectorWindowAggDestroy(VectorWindowAggState *state)
{
	int			i;
	int			j;

	if (state == NULL)
		return;
	for (i = 0; i < state->nfuncs; i++)
	{
		VectorWindowFuncState *f = &state->funcs[i];

		if (f->argexprs != NULL)
		{
			for (j = 0; j < f->numArguments; j++)
				if (f->argexprs[j] != NULL)
					VectorExprDestroy(f->argexprs[j]);
			pfree(f->argexprs);
		}
	}
	if (state->pend_context != NULL)
		MemoryContextDelete(state->pend_context);
	if (state->q_context != NULL)
		MemoryContextDelete(state->q_context);
	if (state->key_context != NULL)
		MemoryContextDelete(state->key_context);
	if (state->scratch != NULL)
		MemoryContextDelete(state->scratch);
	if (state->out != NULL)
		VectorBatchDestroy(state->out);
	pfree(state);
}

void
VectorWindowAggReset(VectorWindowAggState *state)
{
	state->args_gen = 0;
	state->input_row = 0;
	state->input_done = false;
	state->eof_flushed = false;
	state->done = false;
	state->have_partition = false;
	state->group_closed = false;
	state->pend_nrows = 0;
	if (state->pend_context != NULL)
		MemoryContextReset(state->pend_context);
	state->pend_vals = NULL;
	state->pend_nulls = NULL;
	state->pend_capacity = 0;
	if (state->q_context != NULL)
		MemoryContextReset(state->q_context);
	state->q_vals = NULL;
	state->q_nulls = NULL;
	state->q_capacity = 0;
	state->q_nrows = 0;
	state->q_emitted = 0;
	state->q_arrived = 0;
	if (state->scratch != NULL)
		MemoryContextReset(state->scratch);
	if (state->key_context != NULL)
		MemoryContextReset(state->key_context);
}

VectorBatch *
VectorWindowAggOutputBatch(VectorWindowAggState *state)
{
	return state->out;
}
