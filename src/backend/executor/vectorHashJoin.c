/*-------------------------------------------------------------------------
 *
 * vectorHashJoin.c
 *	  Feed batches of outer rows into the existing hash join implementation.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/htup_details.h"
#include "executor/executor.h"
#include "executor/instrument.h"
#include "executor/hashjoin.h"
#include "executor/nodeHash.h"
#include "executor/vectorHashJoin.h"
#include "fmgr.h"
#include "common/hashfn.h"
#include "miscadmin.h"
#include "nodes/nodeFuncs.h"
#include "utils/datum.h"
#include "utils/faultinjector.h"
#include "utils/builtins.h"
#include "utils/lsyscache.h"
#include "utils/fmgroids.h"
#include "utils/pg_locale.h"
#include "utils/workfile_mgr.h"
#include "storage/buffile.h"
#include "catalog/pg_collation_d.h"

/* same state-machine constants as nodeHashjoin.c */
#define HJ_NEED_NEW_OUTER		2

/* Returns true if doing null-fill on inner relation */
#define HJ_FILL_INNER(hjstate)	((hjstate)->hj_NullOuterTupleSlot != NULL)

/*
 * Uninstrumented row-state bodies: the batch driver runs them inside its
 * own open InstrStartNode window; the public entries below instrument for
 * the region's per-row driver.
 */
static TupleTableSlot *VectorHashJoinNextRowBody(VectorHashJoinState *state,
												 VectorBatch *batch, int position);
static TupleTableSlot *VectorHashJoinContinueBody(VectorHashJoinState *state);
static TupleTableSlot *VectorHashJoinFinishBody(VectorHashJoinState *state);
static void vhj_spill_free_parts(VectorHashJoinState *state);
static void vhj_spill_init(VectorHashJoinState *state,
						   HashJoinTable hashtable);
static void vhj_spill_flush(VectorHashJoinState *state, int batchno);
static void vhj_spill_append(VectorHashJoinState *state, VectorBatch *batch,
							 int row, int batchno);
static bool vhj_spill_read_next(VectorHashJoinState *state,
								VectorBatch **batch);
static bool vhj_spill_next_partition(VectorHashJoinState *state);
static bool vhj_next_outer(VectorHashJoinState *state, VectorBatch **batch);
extern bool VectorHashJoinNewBatch(HashJoinState *node);

typedef enum VectorHashJoinHashKind
{
	VH_HASH_FMGR = 0,			/* generic fmgr call */
	VH_HASH_INT2,
	VH_HASH_INT4,
	VH_HASH_INT8,
	VH_HASH_OID,
	VH_HASH_BPCHAR,
	VH_HASH_TEXT,
} VectorHashJoinHashKind;

struct VectorHashJoinState
{
	MemoryContext context;
	MemoryContext outer_values;
	HashJoinState *hj;
	AttrNumber *outer_attnos;
	int			outer_ncols;
	bool		outer_dirty;	/* outer_values holds copies since last reset */
	bool		built;
	bool		outer_in_progress;
	VectorHashJoinSourceNext next_outer;
	void	   *outer_arg;
	VectorHashJoinState *outer_join;
	VectorBatch *outer_batch;
	int			outer_position;
	bool		outer_eof;
	bool		done;
	VectorBatch *output;
	VectorHashJoinSourceNext next_build;	/* batch feed for the hash build */
	void	   *build_arg;
	/*
	 * Batch probe fast path: assemble matched rows straight into the output
	 * batch without the per-row HashJoin state machine.  The outer slot is
	 * only filled with the key columns; output columns are read from the
	 * probe batch and the stored inner tuples directly.
	 */
	bool		fast_probe;		/* plan gate passed */
	bool		fast_checked;	/* post-build gate evaluated */
	int			hash_slot_nvalid;
	TupleTableSlot *hash_slot;
	int			nkeys;
	int		   *outer_key_pos;	/* outer targetlist positions of the keys */
	int		   *inner_key_attno;	/* stored-tuple attnos of the inner keys */
	FmgrInfo   *eq_fns;
	Oid		   *eq_collations;
	int			out_ncols;
	bool	   *out_is_outer;
	int		   *out_src;		/* outer targetlist pos / inner tuple attno */
	int		   *out_batch_col;	/* probe-batch column for outer outputs */
	bool		resume_active;	/* capacity stop inside a bucket walk */
	int			resume_bucket;
	HashJoinTuple resume_cursor;
	uint32		resume_hashvalue;
	int			resume_row;
	bool		fill_outer;		/* LEFT: emit null-filled unmatched rows */
	bool		fill_inner;		/* RIGHT: mark matches for the finish phase */
	bool		row_matched;	/* current probe row already emitted a match */
	bool		semi_join;		/* SEMI: emit the outer row on the first match */
	bool		anti_join;		/* ANTI/LASJ: a matched row is never emitted */
	bool		notin_join;		/* LASJ NOTIN: null probe keys never match */
	bool		indf_join;		/* IS NOT DISTINCT clauses decide the match */
	bool		hash_direct;	/* single key: hash straight from the batch */
	/*
	 * Single-key probe hashing resolved to the standard hash function's
	 * own body (see vh_probe_hash); VH_HASH_FMGR is the generic call.
	 */
	VectorHashJoinHashKind probe_hash_kind;
	Oid			probe_hash_coll;
	/* chain ping-pong shells: see VectorHashJoinCreateBatch */
	VectorBatch *output_alt;
	bool		output_swap;
	/*
	 * The source feeding this level refills its batch in place (a scan
	 * batch or a motion leaf), so a fill detaches the output's by-
	 * reference payloads into the output shell's own varlena context:
	 * the hand-up must not reference storage the source is about to
	 * recycle.
	 */
	bool		detach_output;
	Datum		probe_key;		/* current probe key (survives a resume) */
	/*
	 * Batched fill_inner finish: a cursor over the hash table's buckets that
	 * assembles unmatched stored tuples directly into output batches.
	 */
	bool		finish_prepped; /* cursor initialized */
	bool		finish_done;	/* all buckets scanned */
	int			finish_bucket;	/* next regular bucket */
	int			finish_skew;	/* next skew bucket index */
	HashJoinTuple finish_tuple; /* last unmatched tuple returned */
	/*
	 * Vector spill: probe rows whose keys hash to future batches land in
	 * per-batch columnar partitions stored as encoded batch chunks in the
	 * hash table's own outer batch files, and the reload replays them
	 * through the same fast probe instead of the row machine.  INNER,
	 * LEFT, SEMI, ANTI and NOTIN engage; the fill_inner finish phase of
	 * RIGHT/FULL stays with the row machine.
	 */
	bool		spill_probe;	/* gate passed for this build */
	bool		spill_reading;	/* the fast probe is consuming a partition */
	int			spill_alloc;	/* partition array size */
	int			spill_batch;	/* next NewBatch call proceeds from here */
	int			spill_current;	/* partition being read back */
	int64	   *spill_nchunks;	/* per batch: chunks written */
	int64	   *spill_read_chunk;	/* per batch: chunks read back */
	VectorBatch **spill_parts;	/* per batch: open accumulation shell */
	MemoryContext *spill_ctxs;	/* per batch: copies of by-ref values */
	VectorBatch *spill_read;	/* decode shell for reload chunks */
	TupleDesc	spill_tupdesc;	/* outer row shape, set on first defer */
	int32	   *spill_rows;		/* identity row list for encoding */
};

/*
 * Return the reason the planner cannot wrap this hash join as a region
 * root, or NULL when it can.  VectorHashJoinPlanIsSupported is its boolean
 * view for the callers that only need the verdict.
 */
const char *
VectorHashJoinPlanDeclineReason(HashJoin *join)
{
	ListCell   *lc;

	if (!IsA(innerPlan(join), Hash))
		return "the build side is not a Hash";
	/*
	 * The build side is consumed row-wise through the standard Hash node,
	 * so its input may be any plan; only the probe side feeds on batches
	 * and must be a simple scan.
	 *
	 * extParam is the honest "this subtree references an external param"
	 * signal: GPDB's finalize_plan adds every initPlan's setParams to
	 * allParam of every node in the main tree, so in any query with an
	 * initPlan allParam is non-NULL everywhere (e.g. a HAVING referencing
	 * the initPlan result).  A region executes once per slice and initPlan
	 * params are fixed before dispatch, so the polluted allParam is
	 * harmless here; the agg region already runs with it.
	 */
	if (join->hashclauses == NIL)
		return "the hash clauses are missing";
	if (join->hashkeys == NIL)
		return "the hash keys are missing";
	if (join->join.plan.initPlan != NIL)
		return "the join carries an init plan";
	if (join->join.plan.extParam != NULL)
		return "the join plan carries external params";

	/*
	 * The executor maps a SeqScan probe through its targetlist columns
	 * (VectorHashJoinCreate): every entry must be a plain column
	 * reference.  A flattened subquery projection - a constant output
	 * column such as "666 as bug_field", or a NULL::int placeholder a
	 * multiply-referenced shared CTE leaves behind - fails that mapping,
	 * and the region errored at executor init, taking the whole query
	 * down.  The capture already applies this test to the scan and motion
	 * leaves (is_simple_scan, motion_probe_tlist_is_simple); this closes
	 * the same gap for the join levels of a probe chain, so the join
	 * keeps the row executor while the capture still descends and may
	 * wrap the probe chain itself.
	 *
	 * A motion or a child region probe feeds positionally, and a region
	 * evaluates computed columns inside its own batch, so its output
	 * tlist only needs to be resjunk-free.
	 */
	if (IsA(outerPlan(join), SeqScan))
	{
		foreach (lc, outerPlan(join)->targetlist)
		{
			TargetEntry *te = (TargetEntry *) lfirst(lc);

			if (te->resjunk || !IsA(te->expr, Var))
				return "the probe targetlist is not a plain column reference";
		}
	}
	else
	{
		foreach (lc, outerPlan(join)->targetlist)
		{
			TargetEntry *te = (TargetEntry *) lfirst(lc);

			if (te->resjunk)
				return "the probe targetlist carries resjunk columns";
		}
	}

	switch (join->join.jointype)
	{
		case JOIN_INNER:
		case JOIN_LEFT:
		case JOIN_RIGHT:
		case JOIN_FULL:
		case JOIN_SEMI:
		case JOIN_ANTI:
		case JOIN_LASJ_NOTIN:
			return NULL;
		default:
			return "the join type is not supported";
	}
}

bool
VectorHashJoinPlanIsSupported(HashJoin *join)
{
	return VectorHashJoinPlanDeclineReason(join) == NULL;
}

static bool VectorHashProbeFastGate(VectorHashJoinState *state);
static int VectorHashFinishBatch(VectorHashJoinState *state, int start_row);
static int VectorHashProbeBatchFast(VectorHashJoinState *state, int start_row);

static void
VectorHashJoinInitFastProbe(VectorHashJoinState *state)
{
	HashJoinState *hj = state->hj;
	int			nclauses = list_length(((HashJoin *) hj->js.ps.plan)->hashclauses);
	int			natts = hj->js.ps.ps_ResultTupleDesc->natts;

	state->hash_slot = MakeSingleTupleTableSlot(
		ExecGetResultType(outerPlanState(hj)), &TTSOpsVirtual);
	state->outer_key_pos = MemoryContextAlloc(state->context,
									   sizeof(int) * Max(nclauses, 1));
	state->inner_key_attno = MemoryContextAlloc(state->context,
									   sizeof(int) * Max(nclauses, 1));
	state->eq_fns = MemoryContextAlloc(state->context,
									   sizeof(FmgrInfo) * Max(nclauses, 1));
	state->eq_collations = MemoryContextAlloc(state->context,
									   sizeof(Oid) * Max(nclauses, 1));
	state->out_is_outer = MemoryContextAlloc(state->context,
									   sizeof(bool) * Max(natts, 1));
	state->out_src = MemoryContextAlloc(state->context,
									   sizeof(int) * Max(natts, 1));
	state->out_batch_col = MemoryContextAlloc(state->context,
									   sizeof(int) * Max(natts, 1));
	state->fast_probe = VectorHashProbeFastGate(state);
}

VectorHashJoinState *
VectorHashJoinCreate(MemoryContext parent, HashJoinState *hj)
{
	VectorHashJoinState *state;
	Plan	   *outer = outerPlan(hj->js.ps.plan);
	ListCell   *lc;
	int			col = 0;

	state = MemoryContextAllocZero(parent, sizeof(VectorHashJoinState));
	state->context = AllocSetContextCreate(parent, "Vector Hash Join",
										 ALLOCSET_DEFAULT_MINSIZE,
										 ALLOCSET_DEFAULT_INITSIZE,
										 ALLOCSET_DEFAULT_MAXSIZE);
	state->outer_values = AllocSetContextCreate(state->context,
										 "Vector Hash Join Outer Values",
										 ALLOCSET_DEFAULT_MINSIZE,
										 ALLOCSET_DEFAULT_INITSIZE,
										 ALLOCSET_DEFAULT_MAXSIZE);
	state->hj = hj;
	state->outer_ncols = list_length(outer->targetlist);
	state->outer_attnos = MemoryContextAlloc(state->context,
										  sizeof(AttrNumber) * Max(state->outer_ncols, 1));
	foreach(lc, outer->targetlist)
	{
		TargetEntry *te = (TargetEntry *) lfirst(lc);
		Var		   *var;

		if (te->resjunk)
		{
			VectorHashJoinDestroy(state);
			return NULL;
		}
		if (!IsA(outer, SeqScan))
		{
			/*
			 * A motion or a child region feeds positionally: computed
			 * columns arrive already materialized in the probe's own
			 * output (a region evaluates them in its batch), so only
			 * resjunk matters here.
			 */
			state->outer_attnos[col] = col + 1;
			col++;
			continue;
		}
		var = (Var *) te->expr;
		if (var->varno != ((SeqScan *) outer)->scanrelid || var->varattno <= 0 ||
			var->varlevelsup != 0)
		{
			VectorHashJoinDestroy(state);
			return NULL;
		}
		state->outer_attnos[col++] = var->varattno;
	}
	VectorHashJoinInitFastProbe(state);
	return state;
}

VectorHashJoinState *
VectorHashJoinCreateBatch(MemoryContext parent, HashJoinState *hj,
						  VectorHashJoinSourceNext next_outer, void *outer_arg,
							  VectorHashJoinState *outer_join, bool chain_fed,
							  bool detach_output)
{
	VectorHashJoinState *state = VectorHashJoinCreate(parent, hj);

	if (state == NULL)
		return NULL;
	state->next_outer = next_outer;
	state->outer_arg = outer_arg;
	state->outer_join = outer_join;
	state->output = VectorBatchCreate(parent,
									  hj->js.ps.ps_ResultTupleDesc,
									  VECTOR_BATCH_DEFAULT_CAPACITY, false);
	if (chain_fed)
		state->output_alt = VectorBatchCreate(parent,
											  hj->js.ps.ps_ResultTupleDesc,
											  VECTOR_BATCH_DEFAULT_CAPACITY,
											  false);
	return state;
}

VectorBatch *
VectorHashJoinOutput(VectorHashJoinState *state)
{
	return state->output_swap ? state->output_alt : state->output;
}

/*
 * Plan-time gate for the batch probe fast path.  Only the plain shape:
 * an inner join with plain equality hash clauses and a plain positional
 * targetlist over outer and inner columns, no extra quals.
 */
static bool
VectorHashProbeFastGate(VectorHashJoinState *state)
{
	HashJoin   *join = (HashJoin *) state->hj->js.ps.plan;
	ListCell   *lc;
	ListCell   *collc;
	int			nkeys = 0;
	int			out_ncols = 0;
	int			maxkey = 0;

	/*
	 * INNER is the plain case.  LEFT fills unmatched probe rows with null
	 * inner columns; RIGHT marks matched stored tuples and lets the normal
	 * finish phase emit the unmatched inner rows.  SEMI emits the outer row
	 * on the first match; ANTI and LASJ NOTIN never emit a matched row and
	 * reuse the LEFT-style fill for unmatched ones.  Residual quals are
	 * evaluated per key-equal candidate.  Anything else stays on the per-row
	 * path.
	 */
	if (join->join.jointype != JOIN_INNER &&
		join->join.jointype != JOIN_LEFT &&
		join->join.jointype != JOIN_RIGHT &&
		join->join.jointype != JOIN_FULL &&
		join->join.jointype != JOIN_SEMI &&
		join->join.jointype != JOIN_ANTI &&
		join->join.jointype != JOIN_LASJ_NOTIN)
		return false;

	forboth(lc, join->hashclauses, collc, join->hashcollations)
	{
		OpExpr	   *op = lfirst_node(OpExpr, lc);
		Var		   *ovar = NULL;
		Var		   *ivar = NULL;
		ListCell   *arglc;
		if (list_length(op->args) != 2)
			return false;
		foreach(arglc, op->args)
		{
			Node	   *arg = lfirst(arglc);
			Var		   *v;

			if (!IsA(arg, Var))
				return false;
			v = (Var *) arg;
			if (v->varno == OUTER_VAR)
				ovar = v;
			else if (v->varno == INNER_VAR)
				ivar = v;
			else
				return false;
		}
		if (ovar == NULL || ivar == NULL ||
			ovar->varattno <= 0 || ivar->varattno <= 0)
			return false;
		state->outer_key_pos[nkeys] = ovar->varattno;
		state->inner_key_attno[nkeys] = ivar->varattno;
		fmgr_info(get_opcode(op->opno), &state->eq_fns[nkeys]);
		/*
		 * The plan's hashcollations, like the standard executor's
		 * hj_Collations, not the clause's inputcollid: ORCA leaves the
		 * latter invalid on hash clauses, and the key equality would
		 * fail with "could not determine which collation".
		 */
		state->eq_collations[nkeys] = lfirst_oid(collc);
		nkeys++;
		maxkey = Max(maxkey, ovar->varattno);
	}
	if (nkeys == 0)
		return false;
	state->fill_outer = (join->join.jointype == JOIN_LEFT ||
						 join->join.jointype == JOIN_FULL ||
						 join->join.jointype == JOIN_ANTI ||
						 join->join.jointype == JOIN_LASJ_NOTIN);
	state->fill_inner = (join->join.jointype == JOIN_RIGHT ||
						 join->join.jointype == JOIN_FULL);
	state->semi_join = (join->join.jointype == JOIN_SEMI);
	state->anti_join = (join->join.jointype == JOIN_ANTI ||
						join->join.jointype == JOIN_LASJ_NOTIN);
	state->notin_join = (join->join.jointype == JOIN_LASJ_NOTIN);
	state->indf_join = (join->hashqualclauses != NIL);

	foreach(lc, join->join.plan.targetlist)
	{
		TargetEntry *te = lfirst_node(TargetEntry, lc);
		Var		   *v = (Var *) te->expr;

		if (te->resjunk)
			continue;
		if (!IsA(te->expr, Var))
			return false;
		if (v->varno == OUTER_VAR)
		{
			if (v->varattno > state->outer_ncols)
				return false;
			state->out_is_outer[out_ncols] = true;
			state->out_src[out_ncols] = v->varattno;
			state->out_batch_col[out_ncols] =
				state->outer_attnos[v->varattno - 1] - 1;
		}
		else if (v->varno == INNER_VAR)
		{
			state->out_is_outer[out_ncols] = false;
			state->out_src[out_ncols] = v->varattno;
		}
		else
			return false;
		out_ncols++;
	}
	if (out_ncols != state->hj->js.ps.ps_ResultTupleDesc->natts ||
		state->hash_slot->tts_tupleDescriptor->natts < maxkey)
		return false;
	state->nkeys = nkeys;
	/*
	 * A single hash clause hashes straight from the batch column: with one
	 * key the combine is just hashfn(key), so neither the slot nor the
	 * expression interpreter is needed.
	 */
	state->hash_direct = (nkeys == 1);
	state->out_ncols = out_ncols;
	state->hash_slot_nvalid = maxkey;
	return true;
}

/*
 * Batch probe: consume probe rows from state->outer_batch starting at
 * state->outer_position, assemble matched rows directly into the output
 * batch, and return the number of output rows produced.  May stop early on
 * output capacity, leaving a resume cursor inside the current bucket walk.
 */
/*
 * The standard single-key hash functions' own bodies, inlined into the
 * probe loop: the fmgr wrapper showed as FunctionCall1Coll in profiles
 * of join-heavy plans.  Varlena types take the deterministic-collation
 * branch (hash_any over the packed payload); anything else - a
 * non-deterministic collation or an unrecognized function - keeps the
 * generic fmgr call with its exact semantics, including the
 * indeterminate-collation error.
 */
static inline uint32
vh_probe_hash(VectorHashJoinState *state, Datum keyval)
{
	HashJoinTable hashtable = state->hj->hj_HashTable;

	switch (state->probe_hash_kind)
	{
		case VH_HASH_INT2:
			return hash_uint32((int32) DatumGetInt16(keyval));
		case VH_HASH_INT4:
			return hash_uint32(DatumGetInt32(keyval));
		case VH_HASH_INT8:
			{
				int64		val = DatumGetInt64(keyval);
				uint32		lohalf = (uint32) val;
				uint32		hihalf = (uint32) (val >> 32);

				lohalf ^= (val >= 0) ? hihalf : ~hihalf;
				return hash_uint32(lohalf);
			}
		case VH_HASH_OID:
			return hash_uint32((uint32) DatumGetObjectId(keyval));
		case VH_HASH_BPCHAR:
		case VH_HASH_TEXT:
			{
				struct varlena *detowed = PG_DETOAST_DATUM_PACKED(keyval);
				Oid			collid = state->probe_hash_coll;
				uint32		result;

				if (collid == InvalidOid)
					return DatumGetUInt32(FunctionCall1Coll(
											 &hashtable->outer_hashfunctions[0],
											 collid, keyval));
				if (!lc_collate_is_c(collid) &&
					collid != DEFAULT_COLLATION_OID)
					return DatumGetUInt32(FunctionCall1Coll(
											 &hashtable->outer_hashfunctions[0],
											 collid, keyval));
				result = hash_any((unsigned char *) VARDATA_ANY(detowed),
								  state->probe_hash_kind == VH_HASH_BPCHAR ?
								  bpchartruelen(VARDATA_ANY(detowed),
												VARSIZE_ANY_EXHDR(detowed)) :
								  VARSIZE_ANY_EXHDR(detowed));
				if ((Pointer) detowed != DatumGetPointer(keyval))
					pfree(detowed);
				return result;
			}
		default:
			return DatumGetUInt32(FunctionCall1Coll(
									 &hashtable->outer_hashfunctions[0],
									 state->probe_hash_coll, keyval));
	}
}

static int
VectorHashProbeBatchFast(VectorHashJoinState *state, int start_row)
{
	HashJoinState *hj = state->hj;
	HashJoinTable hashtable = hj->hj_HashTable;
	HashState  *hashNode = castNode(HashState, innerPlanState(hj));
	VectorBatch *batch = state->outer_batch;
	VectorBatch *out = VectorHashJoinOutput(state);
	ExprContext *econtext = hj->js.ps.ps_ExprContext;
	int			nrows = start_row;
	int			row = 0;
	int			k;
	MemoryContext oldcontext;

	if (hashtable == NULL || hashtable->eagerlyReleased)
		return nrows;

	while (nrows < out->capacity)
	{
		uint32		hashvalue;
		bool		hashkeys_null = false;
		int			bucketno;
		int			batchno;
		HashJoinTuple cursor;
		bool		resume_stopped = false;

		/* resume an unfinished bucket walk for the current probe row */
		if (!state->resume_active)
		{
			if (state->outer_position >= batch->nselected)
				break;
			state->row_matched = false;
			row = VectorBatchSelectedRow(batch, state->outer_position);
			state->outer_position++;

			if (state->hash_direct)
			{
				/*
				 * Single key: with one clause the combine is hashfn(key),
				 * so hash straight from the batch column.  Null semantics
				 * follow ExecHashGetHashValue (strict keys reject the row
				 * unless the table keeps nulls).
				 */
				int			bcol = state->outer_attnos[state->outer_key_pos[0] - 1] - 1;
				Datum		keyval = VectorBatchGetDatum(batch, bcol, row);

				state->probe_key = keyval;
				if (VectorBatchIsNull(batch, bcol, row))
				{
					if (state->notin_join)
					{
						/*
						 * OPT-3325: a null probe key drops the row when the
						 * build is not empty and passes as unmatched when it
						 * is (x NOT IN (empty) is true), like the standard
						 * executor.  This must come before the strict-null
						 * shortcut: NOT IN never emits a matched-or-null
						 * row the way LEFT/ANTI do.
						 */
						if (hashtable->totalTuples > 0)
							continue;
						goto emit_unmatched;
					}
					if (hashtable->hashStrict[0] && !hashtable->keepNulls)
					{
						/*
						 * A strict null probe key never matches: INNER and
						 * SEMI drop the row, LEFT/ANTI emit it like any
						 * unmatched row.
						 */
						if (state->fill_outer)
							goto emit_unmatched;
						continue;
					}
					hashvalue = 0;	/* null hashes as zero, like the interp */
				}
				else
					hashvalue = vh_probe_hash(state, keyval);
			}
			else
			{
				/* fill the hash slot with key columns only */
				ExecClearTuple(state->hash_slot);
				for (k = 0; k < state->nkeys; k++)
				{
					int			bcol = state->outer_attnos[state->outer_key_pos[k] - 1] - 1;

					state->hash_slot->tts_values[state->outer_key_pos[k] - 1] =
						VectorBatchGetDatum(batch, bcol, row);
					state->hash_slot->tts_isnull[state->outer_key_pos[k] - 1] =
						VectorBatchIsNull(batch, bcol, row);
				}
				state->hash_slot->tts_nvalid = state->hash_slot_nvalid;
				ExecStoreVirtualTuple(state->hash_slot);

				if (state->notin_join)
				{
					/* OPT-3325, same drop rule as the direct path */
					bool		keynull = false;

					for (k = 0; k < state->nkeys; k++)
					{
						if (state->hash_slot->tts_isnull[state->outer_key_pos[k] - 1])
						{
							keynull = true;
							break;
						}
					}
					if (keynull)
					{
						/* OPT-3325, same drop/pass rule as the direct path */
						if (hashtable->totalTuples > 0)
							continue;
						goto emit_unmatched;
					}
				}

				econtext->ecxt_outertuple = state->hash_slot;
				if (!ExecHashGetHashValue(hashNode, hashtable, econtext,
										  hj->hj_OuterHashKeys, true,
										  hashtable->keepNulls,
										  &hashvalue, &hashkeys_null))
				{
					/* null keys never match; LEFT/ANTI still emit the row */
					if (state->fill_outer)
						goto emit_unmatched;
					continue;
				}
			}
			ExecHashGetBucketAndBatch(hashtable, hashvalue, &bucketno, &batchno);
			if (batchno != hashtable->curbatch)
			{
				if (batchno < hashtable->curbatch)
				{
					/*
					 * A batch the reload already passed: with a fixed
					 * nbatch a deferred row can only re-hash forward,
					 * so this is defensive.  It cannot match anything;
					 * LEFT/ANTI still emit the row.
					 */
					if (state->fill_outer)
						goto emit_unmatched;
					continue;
				}
				if (state->spill_probe)
				{
					/* deferred to its own batch's reload */
					vhj_spill_append(state, batch, row, batchno);
					continue;
				}
				/* spilled to another batch: fall back to the row path */
				state->fast_probe = false;
				break;
			}
			{
				int			skewno = ExecHashGetSkewBucket(hashtable, hashvalue);

				if (skewno == INVALID_SKEW_BUCKET_NO)
					cursor = hashtable->buckets.unshared[bucketno];
				else
					cursor = hashtable->skewBucket[skewno]->tuples;
			}
		}
		else
		{
			row = state->resume_row;
			hashvalue = state->resume_hashvalue;
			bucketno = state->resume_bucket;
			cursor = state->resume_cursor;
		}

		for (; cursor != NULL; cursor = cursor->next.unshared)
		{
			bool		matched = true;
			int			c;
			TupleTableSlot *hslot = hj->hj_HashTupleSlot;

			if (cursor->hashvalue != hashvalue)
				continue;

			if (nrows >= out->capacity)
			{
				state->resume_active = true;
				state->resume_bucket = bucketno;
				state->resume_cursor = cursor;
				state->resume_hashvalue = hashvalue;
				state->resume_row = row;
				resume_stopped = true;
				break;
			}

			ExecStoreMinimalTuple(HJTUPLE_MINTUPLE(cursor), hslot, false);
			if (state->indf_join)
			{
				/*
				 * IS NOT DISTINCT join: the clauses decide the match,
				 * like ExecScanHashBucket.  They read the probe row
				 * through the outer slot and the stored tuple through
				 * the inner slot; the strict key comparison above
				 * cannot see null-safe matches, so it does not run.
				 */
				TupleTableSlot *oslot = hj->hj_OuterTupleSlot;

				ExecClearTuple(oslot);
				for (k = 0; k < state->outer_ncols; k++)
				{
					AttrNumber	attno = state->outer_attnos[k];

					oslot->tts_values[k] = VectorBatchGetDatum(batch, attno - 1, row);
					oslot->tts_isnull[k] = VectorBatchIsNull(batch, attno - 1, row);
				}
				oslot->tts_nvalid = state->outer_ncols;
				ExecStoreVirtualTuple(oslot);
				slot_getallattrs(hslot);

				ResetExprContext(econtext);
				econtext->ecxt_outertuple = oslot;
				econtext->ecxt_innertuple = hslot;
				matched = ExecQual(hj->hashqualclauses, econtext);
			}
			else
			{
				for (k = 0; k < state->nkeys; k++)
				{
					bool		inner_null;
					Datum		ival = slot_getattr(hslot,
												   state->inner_key_attno[k],
												   &inner_null);
					Datum		oval = state->hash_direct
						? state->probe_key
						: state->hash_slot->tts_values[state->outer_key_pos[k] - 1];

					if (inner_null ||
						!DatumGetBool(FunctionCall2Coll(&state->eq_fns[k],
														state->eq_collations[k],
														oval, ival)))
					{
						matched = false;
						break;
					}
				}
			}
			/*
			 * The hashed key equality only locates candidates.  Like the
			 * standard probe, the joinqual decides the match; the other qual
			 * (ps.qual) only gates the emission and never un-matches a row.
			 * The outer slot is filled from the batch without copies: it
			 * only lives for the evaluations below.
			 */
			if (matched && (hj->js.joinqual != NULL || hj->js.ps.qual != NULL))
			{
				TupleTableSlot *oslot = hj->hj_OuterTupleSlot;

				ExecClearTuple(oslot);
				for (k = 0; k < state->outer_ncols; k++)
				{
					AttrNumber	attno = state->outer_attnos[k];

					oslot->tts_values[k] = VectorBatchGetDatum(batch, attno - 1, row);
					oslot->tts_isnull[k] = VectorBatchIsNull(batch, attno - 1, row);
				}
				oslot->tts_nvalid = state->outer_ncols;
				ExecStoreVirtualTuple(oslot);
				slot_getallattrs(hslot);

				ResetExprContext(econtext);
				econtext->ecxt_outertuple = oslot;
				econtext->ecxt_innertuple = hslot;
				if (hj->js.joinqual != NULL &&
					!ExecQual(hj->js.joinqual, econtext))
					matched = false;
				else if (hj->js.ps.qual != NULL &&
						 !ExecQual(hj->js.ps.qual, econtext))
				{
					/*
					 * Matched but filtered from the output.  A single-match
					 * (SEMI) row is done; an INNER/LEFT candidate keeps the
					 * bucket walk going, like the standard probe.  The join
					 * condition passed, so the stored tuple must be marked
					 * matched for the fill-inner finish phase exactly like
					 * the standard probe marks it before otherqual runs.
					 */
					if (state->fill_inner)
						HeapTupleHeaderSetMatch(HJTUPLE_MINTUPLE(cursor));
					state->row_matched = true;
					if (state->semi_join)
						break;
					continue;
				}
			}
			if (!matched)
				continue;
			/* the finish phase emits unmatched stored tuples only */
			if (state->fill_inner)
				HeapTupleHeaderSetMatch(HJTUPLE_MINTUPLE(cursor));

			state->row_matched = true;
			if (state->anti_join)
				break;		/* ANTI/LASJ: a matched row is never emitted */
			/* one context switch per emitted row instead of per by-ref value */
			oldcontext = MemoryContextSwitchTo(out->varlena_context);
			for (c = 0; c < state->out_ncols; c++)
			{
				Datum		value;
				bool		isnull;

				if (state->out_is_outer[c])
				{
					value = VectorBatchGetDatum(batch,
										   state->out_batch_col[c], row);
					isnull = VectorBatchIsNull(batch,
											   state->out_batch_col[c], row);
				}
				else
				{
					value = slot_getattr(hslot, state->out_src[c], &isnull);
				}
				value = VectorBatchCopyDatumInContext(out, c, value, isnull);
				VectorBatchSetValue(out, c, nrows, value, isnull);
			}
			MemoryContextSwitchTo(oldcontext);
			nrows++;
			if (state->semi_join)
				break;		/* SEMI: only the first match is emitted */
		}

		if (resume_stopped)
			break;

		/*
		 * LEFT/ANTI join: a probe row with no matches (including a null
		 * probe key, which never matches) emits a null-filled row.  If
		 * the output batch is full, resume with an empty walk so the fill
		 * row is emitted first in the next call.
		 */
emit_unmatched:
		if (state->fill_outer && !state->row_matched)
		{
			int			c;
			bool		emit = true;

			if (nrows >= out->capacity)
			{
				state->resume_active = true;
				state->resume_bucket = bucketno;
				state->resume_cursor = NULL;
				state->resume_hashvalue = hashvalue;
				state->resume_row = row;
				resume_stopped = true;
				break;
			}

			/*
			 * Like the standard probe, the non-join qual gates the
			 * null-filled row's emission (a WHERE condition on the
			 * nullable side must filter unmatched rows too).
			 */
			if (hj->js.ps.qual != NULL)
			{
				TupleTableSlot *oslot = hj->hj_OuterTupleSlot;

				ExecClearTuple(oslot);
				for (c = 0; c < state->outer_ncols; c++)
				{
					AttrNumber	attno = state->outer_attnos[c];

					oslot->tts_values[c] = VectorBatchGetDatum(batch, attno - 1, row);
					oslot->tts_isnull[c] = VectorBatchIsNull(batch, attno - 1, row);
				}
				oslot->tts_nvalid = state->outer_ncols;
				ExecStoreVirtualTuple(oslot);
				ResetExprContext(econtext);
				econtext->ecxt_outertuple = oslot;
				econtext->ecxt_innertuple = hj->hj_NullInnerTupleSlot;
				if (!ExecQual(hj->js.ps.qual, econtext))
					emit = false;
			}
			if (emit)
			{
			oldcontext = MemoryContextSwitchTo(out->varlena_context);
			for (c = 0; c < state->out_ncols; c++)
			{
				Datum		value = 0;
				bool		isnull = true;

				if (state->out_is_outer[c])
				{
					value = VectorBatchGetDatum(batch,
											   state->out_batch_col[c], row);
					isnull = VectorBatchIsNull(batch,
											   state->out_batch_col[c], row);
				}
				value = VectorBatchCopyDatumInContext(out, c, value, isnull);
				VectorBatchSetValue(out, c, nrows, value, isnull);
			}
			MemoryContextSwitchTo(oldcontext);
			nrows++;
			}
		}
		state->resume_active = false;
	}

	return nrows;
}

void
VectorHashJoinSetBuildSource(VectorHashJoinState *state,
							 VectorHashJoinSourceNext next, void *arg)
{
	state->next_build = next;
	state->build_arg = arg;
}

static void
VectorHashJoinCopyResult(VectorHashJoinState *state, TupleTableSlot *slot, int row)
{
	VectorBatch *out = VectorHashJoinOutput(state);
	MemoryContext oldcontext;
	int			col;

	slot_getallattrs(slot);
	if (slot->tts_nvalid != out->ncols)
		elog(ERROR, "hash join output shape changed during execution");
	/* one context switch per row instead of one per by-ref value */
	oldcontext = MemoryContextSwitchTo(out->varlena_context);
	for (col = 0; col < out->ncols; col++)
	{
		Datum		value = slot->tts_values[col];
		bool		isnull = slot->tts_isnull[col];

		value = VectorBatchCopyDatumInContext(out, col, value, isnull);
		VectorBatchSetValue(out, col, row, value, isnull);
	}
	MemoryContextSwitchTo(oldcontext);
}

/*
 * Copy the by-reference payloads of the filled output batch into the
 * batch's own varlena context.  Levels whose input source refills its
 * batch in place must hand up a self-owned batch: the stolen-by-
 * reference pointers of a chained probe would otherwise dangle the
 * moment the source refills.
 */
static void
vh_detach_output(VectorHashJoinState *state)
{
	VectorBatch *out = VectorHashJoinOutput(state);
	MemoryContext oldcontext;
	int			col;
	int			pos;

	if (!state->detach_output || out->nselected == 0)
		return;
	oldcontext = MemoryContextSwitchTo(out->varlena_context);
	for (col = 0; col < out->ncols; col++)
	{
		VectorColumn *column = &out->columns[col];

		if (column->typbyval)
			continue;
		for (pos = 0; pos < out->nselected; pos++)
		{
			int			row = VectorBatchSelectedRow(out, pos);

			if (!VectorBatchIsNull(out, col, row))
			{
				Datum		value = VectorBatchGetDatum(out, col, row);
				Datum		copied = VectorBatchCopyDatumInContext(out, col,
														   value, false);

				VectorColumnSetDatum(column, row, copied, false);
			}
		}
	}
	MemoryContextSwitchTo(oldcontext);
}

/*
 * Feed the fast probe from the region scan during batch 0 and from the
 * spill partition reader on reload.
 */
static bool
vhj_next_outer(VectorHashJoinState *state, VectorBatch **batch)
{
	if (state->spill_reading)
		return vhj_spill_read_next(state, batch);
	return state->next_outer(state->outer_arg, batch);
}

/* Free the partition shells and their by-ref contexts; the batch files
 * themselves belong to the hash table's work set. */
static void
vhj_spill_free_parts(VectorHashJoinState *state)
{
	int			i;

	if (state->spill_parts == NULL)
		return;
	for (i = 0; i < state->spill_alloc; i++)
	{
		if (state->spill_parts[i] != NULL)
			VectorBatchDestroy(state->spill_parts[i]);
		if (state->spill_ctxs[i] != NULL)
			MemoryContextDelete(state->spill_ctxs[i]);
	}
	pfree(state->spill_parts);
	pfree(state->spill_ctxs);
	pfree(state->spill_nchunks);
	pfree(state->spill_read_chunk);
	pfree(state->spill_rows);
	state->spill_parts = NULL;
	state->spill_ctxs = NULL;
	state->spill_nchunks = NULL;
	state->spill_read_chunk = NULL;
	state->spill_rows = NULL;
	state->spill_read = NULL;
	state->spill_alloc = 0;
	state->spill_probe = false;
}

/* Size the per-partition arrays for the build's final batch count. */
static void
vhj_spill_init(VectorHashJoinState *state, HashJoinTable hashtable)
{
	int			i;

	state->spill_alloc = hashtable->nbatch;
	state->spill_parts = MemoryContextAllocZero(state->context,
						   sizeof(VectorBatch *) * hashtable->nbatch);
	state->spill_ctxs = MemoryContextAllocZero(state->context,
						   sizeof(MemoryContext) * hashtable->nbatch);
	state->spill_nchunks = MemoryContextAllocZero(state->context,
						   sizeof(int64) * hashtable->nbatch);
	state->spill_read_chunk = MemoryContextAllocZero(state->context,
						   sizeof(int64) * hashtable->nbatch);
	state->spill_rows = MemoryContextAlloc(state->context,
						   sizeof(int32) * VECTOR_BATCH_DEFAULT_CAPACITY);
	for (i = 0; i < VECTOR_BATCH_DEFAULT_CAPACITY; i++)
		state->spill_rows[i] = i;
	state->spill_batch = 1;
	state->spill_current = -1;
}

/* Encode the shell as one batch chunk into the partition's batch file,
 * creating the file in the hash table's work set on first use. */
static void
vhj_spill_flush(VectorHashJoinState *state, int batchno)
{
	HashJoinTable hashtable = state->hj->hj_HashTable;
	VectorBatch *shell = state->spill_parts[batchno];
	BufFile    *file = hashtable->outerBatchFile[batchno];
	StringInfoData buf;
	uint32		header;
	size_t		written;

	if (hashtable->work_set == NULL)
	{
		MemoryContext oldcxt = MemoryContextSwitchTo(hashtable->bfCxt);

		hashtable->work_set = workfile_mgr_create_set("VectorHashJoin", NULL,
													  true /* hold pin */);
		MemoryContextSwitchTo(oldcxt);
		if (state->hj->js.ps.instrument != NULL)
			state->hj->js.ps.instrument->workfileCreated = true;
	}
	if (file == NULL)
	{
		MemoryContext oldcxt = MemoryContextSwitchTo(hashtable->bfCxt);

		file = BufFileCreateTempInSet("VectorHashJoin", false,
									  hashtable->work_set);
		/*
		 * No BufFilePledgeSequential: the partition file is written
		 * during batch 0 and rewound for the reload, and the pledged
		 * sequential mode carries GPDB's compressed/sparse semantics
		 * this pattern does not satisfy.
		 */
		hashtable->outerBatchFile[batchno] = file;
		MemoryContextSwitchTo(oldcxt);
	}

	initStringInfo(&buf);
	VectorBatchEncodeRows(&buf, shell, shell->ncols, state->spill_rows,
						  shell->nrows);
	header = (uint32) buf.len;
	written = BufFileWrite(file, &header, sizeof(header));
	if (written != sizeof(header))
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("could not write to temporary file: %m")));
	written = BufFileWrite(file, buf.data, buf.len);
	if (written != (size_t) buf.len)
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("could not write to temporary file: %m")));
	pfree(buf.data);

	state->spill_nchunks[batchno]++;
	VectorBatchReset(shell);
	VectorBatchSetRowCount(shell, 0);
	MemoryContextReset(state->spill_ctxs[batchno]);
}

/* Copy one probe row into a partition shell; full shells flush to disk. */
static void
vhj_spill_append(VectorHashJoinState *state, VectorBatch *batch, int row,
				 int batchno)
{
	VectorBatch *shell = state->spill_parts[batchno];
	MemoryContext oldcontext;
	int			col;

	if (shell == NULL)
	{
		oldcontext = MemoryContextSwitchTo(state->context);
		shell = VectorBatchCreate(state->context, batch->tupdesc,
								  VECTOR_BATCH_DEFAULT_CAPACITY, false);
		state->spill_parts[batchno] = shell;
		state->spill_ctxs[batchno] = AllocSetContextCreate(state->context,
									 "Vector spill partition values",
									 ALLOCSET_DEFAULT_MINSIZE,
									 ALLOCSET_DEFAULT_INITSIZE,
									 ALLOCSET_DEFAULT_MAXSIZE);
		if (state->spill_tupdesc == NULL)
			state->spill_tupdesc = batch->tupdesc;
		MemoryContextSwitchTo(oldcontext);
	}

	oldcontext = MemoryContextSwitchTo(state->spill_ctxs[batchno]);
	for (col = 0; col < batch->ncols; col++)
	{
		Datum		value = VectorBatchGetDatum(batch, col, row);
		bool		isnull = VectorBatchIsNull(batch, col, row);

		if (!isnull && !batch->columns[col].typbyval)
			value = datumCopy(value, false, batch->columns[col].typlen);
		VectorBatchSetValue(shell, col, shell->nrows, value, isnull);
	}
	MemoryContextSwitchTo(oldcontext);
	shell->nrows++;
	shell->nselected = shell->nrows;
	if (shell->nrows >= shell->capacity)
		vhj_spill_flush(state, batchno);
}

/* Decode the next chunk of the current partition, or report its end. */
static bool
vhj_spill_read_next(VectorHashJoinState *state, VectorBatch **batch)
{
	HashJoinTable hashtable = state->hj->hj_HashTable;
	int			batchno = state->spill_current;
	BufFile    *file = hashtable->outerBatchFile[batchno];
	uint32		header = 0;
	size_t		readn;
	char	   *payload;

	if (state->spill_read_chunk[batchno] >= state->spill_nchunks[batchno])
		return false;
	readn = BufFileRead(file, &header, sizeof(header));
	if (readn != sizeof(header))
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("could not read from temporary file: %m")));
	payload = palloc(header);
	readn = BufFileRead(file, payload, header);
	if (readn != (size_t) header)
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("could not read from temporary file: %m")));
	state->spill_read_chunk[batchno]++;
	if (state->spill_read == NULL)
		state->spill_read = VectorBatchCreate(state->context,
											  state->spill_tupdesc,
											  VECTOR_BATCH_DEFAULT_CAPACITY,
											  false);
	/* DecodeRowsInto steals the payload: drop the previous chunk's copy */
	if (state->spill_read->wire_data != NULL)
		pfree(state->spill_read->wire_data);
	VectorBatchDecodeRowsInto(state->spill_read, payload, header);
	*batch = state->spill_read;
	return true;
}

/*
 * Advance the hash table to the next batch and hand the reader the
 * partition stored for it.  NewBatch skips batches empty on both sides,
 * and its skip rules see our partition files through the hashtable's own
 * outerBatchFile slots: a LEFT/ANTI partition forces the batch to be
 * processed even with no inner rows, and an INNER batch with no inner
 * rows is correctly dropped.
 */
static bool
vhj_spill_next_partition(VectorHashJoinState *state)
{
	HashJoinTable hashtable = state->hj->hj_HashTable;
	int			i;

	/*
	 * Batch 0's probe is done: the partitions are closed for writing.
	 * Shells hold their rows until full, so flush every non-empty tail
	 * before the reload reads the files back.
	 */
	for (i = 0; i < state->spill_alloc; i++)
		if (state->spill_parts[i] != NULL && state->spill_parts[i]->nrows > 0)
			vhj_spill_flush(state, i);

	for (;;)
	{
		int			k;

		if (hashtable->curbatch >= hashtable->nbatch)
			return false;
		if (!VectorHashJoinNewBatch(state->hj))
			return false;
		k = hashtable->curbatch;
		if (k >= 0 && k < state->spill_alloc &&
			state->spill_nchunks[k] > 0)
		{
			if (BufFileSeek(hashtable->outerBatchFile[k], 0, 0, SEEK_SET) != 0)
				ereport(ERROR,
						(errcode_for_file_access(),
						 errmsg("could not rewind hash-join temporary file")));
			state->spill_read_chunk[k] = 0;
			state->spill_current = k;
			state->spill_reading = true;
			return true;
		}
	}
}

bool
VectorHashJoinNextBatch(VectorHashJoinState *state)
{
	int			nrows;
	Instrumentation *instr = state->hj->js.ps.instrument;
	uint64		fast_rows = 0;

	/* the region drives the join directly, so ExecProcNode's
	 * instrumentation never runs; approximate it per output batch.  Rows
	 * emitted through the per-row machine below are counted there, only
	 * the fast batch paths are counted here. */
	if (instr)
		InstrStartNode(instr);

	if (state->done)
	{
		if (instr)
			InstrStopNode(instr, 0);
		return false;
	}
	/*
	 * Build before the first probe pull, like the row executor: reading
	 * an outer batch first and building lazily on its first row lets a
	 * receiver sit on the outer motion while the inner motion's senders
	 * block on full buffers - the cross-motion deadlock the plan-time
	 * sanity walker warns about (gpcheckcat's pg_description FK check:
	 * hash anti join with a redistribute on each side).
	 */
	if (!state->built)
	{
		VectorHashJoinBuild(state);
		state->built = true;
	}
	/*
	 * Flip the ping-pong shells BEFORE the fill: the consumer holds the
	 * shell handed out by the previous call while this call fills the
	 * other one, and the just-filled batch is the current shell again
	 * when this call returns - so every consumer reads
	 * VectorHashJoinOutput after the call.
	 */
	if (state->output_alt != NULL)
		state->output_swap = !state->output_swap;
	do
	{
		nrows = 0;
		VectorBatchReset(VectorHashJoinOutput(state));
		while (nrows < VectorHashJoinOutput(state)->capacity && !state->done)
		{
			TupleTableSlot *result = NULL;

			if (state->hj->hj_HashTable != NULL &&
				state->hj->hj_HashTable->eagerlyReleased)
			{
				/*
				 * The join was squelched and its hash table eagerly
				 * released: ReleaseHashTable frees the bucket arrays
				 * but keeps the table header, so the non-NULL check
				 * alone would still deref freed memory.  A squelched
				 * join produces no more output.  A NULL table is the
				 * ordinary not-built-yet state and goes to the build
				 * below.
				 */
				state->done = true;
				break;
			}

			if (state->fast_probe && !state->outer_in_progress &&
				(!state->outer_eof || state->spill_reading) && !state->done)
			{
				HashJoinTable hashtable = state->hj->hj_HashTable;

				if (!state->fast_checked)
				{
					state->fast_checked = true;
					if (hashtable == NULL)
					{
						VectorHashJoinBuild(state);
						state->built = true;
						hashtable = state->hj->hj_HashTable;
					}
					/*
					 * LASJ NOTIN with a null inner key: the whole join result
					 * is empty (the build stopped at the null), like the
					 * standard executor.
					 */
					if (state->notin_join &&
						castNode(HashState, innerPlanState(state->hj))->hs_hashkeys_null)
					{
						state->done = true;
						break;
					}
					if (state->done)
						break;	/* empty INNER/SEMI build, set by the build */
					if (hashtable->eagerlyReleased)
					{
						/*
						 * The join was squelched while the build was in
						 * flight: the bucket arrays are freed and a
						 * squelched join produces no more output.
						 * Continuing - through either the fast probe or
						 * the machine path - walks freed memory.
						 */
						state->done = true;
						break;
					}
					if (hashtable->parallel_state != NULL ||
						(hashtable->nbatch != 1 && !state->spill_probe))
						state->fast_probe = false;
				}
				if (state->fast_probe)
				{
					if (state->outer_batch == NULL ||
						(state->outer_position >= state->outer_batch->nselected &&
						 !state->resume_active))
					{
						state->outer_batch = NULL;
						state->outer_position = 0;
						if (!vhj_next_outer(state, &state->outer_batch))
						{
							/*
							 * A source hands back its reusable batch object
							 * even at EOF: drop the pointer, or the machine
							 * path would re-probe the already-consumed last
							 * batch and end the chain before the fill_inner
							 * finish phase runs.
							 */
							state->outer_batch = NULL;
							state->outer_position = 0;
							if (state->spill_probe &&
								vhj_spill_next_partition(state))
								continue;
							state->outer_eof = true;
							/* RIGHT hands unmatched stored tuples to the
							 * finish phase; INNER/LEFT have nothing left */
							state->done = !state->fill_inner;
							continue;
						}
					}
					{
						int		newrows = VectorHashProbeBatchFast(state, nrows);

						fast_rows += newrows - nrows;
						nrows = newrows;
					}
					continue;
				}
			}

			if (state->outer_in_progress)
				result = VectorHashJoinContinueBody(state);
			else if (state->outer_batch != NULL &&
					 state->outer_position < state->outer_batch->nselected)
				result = VectorHashJoinNextRowBody(state, state->outer_batch,
												   state->outer_position++);
			else if (state->outer_eof)
			{
				/*
				 * RIGHT join over a single-batch table: assemble the
				 * unmatched stored tuples directly into output batches
				 * instead of projecting them row by row through the
				 * machine's finish phase.
				 */
				if (state->fill_inner && state->fast_probe &&
					state->hj->hj_HashTable != NULL)
				{
					{
						int		newrows = VectorHashFinishBatch(state, nrows);

						fast_rows += newrows - nrows;
						nrows = newrows;
					}
					if (state->finish_done)
						state->done = true;
					continue;
				}
				result = VectorHashJoinFinishBody(state);
			}
			else
			{
				state->outer_batch = NULL;
				state->outer_position = 0;
				if (state->next_outer(state->outer_arg, &state->outer_batch))
				{
					if (state->outer_batch->nselected == 0)
						continue;
					result = VectorHashJoinNextRowBody(state, state->outer_batch,
													   state->outer_position++);
				}
				else
				{
					/* drop the stale batch the source handed back */
					state->outer_batch = NULL;
					state->outer_eof = true;
					continue;
				}
			}
			if (result == NULL)
			{
				if (state->outer_eof)
					state->done = true;
				else
					state->outer_in_progress = false;
				continue;
			}
			VectorHashJoinCopyResult(state, result, nrows++);
		}
		VectorBatchSetRowCount(VectorHashJoinOutput(state), nrows);
	} while (nrows == 0 && !state->done);
	/*
	 * Detach the by-reference payloads when the source refills in place:
	 * the just-filled current shell is handed up after the return.
	 */
	vh_detach_output(state);
	/*
	 * A done chain with rows in the batch still reports true: the caller
	 * consumes the final partial batch before the next call reports EOF.
	 */
	if (instr)
		InstrStopNode(instr, fast_rows);
	return !state->done || nrows > 0;
}

static void
VectorHashJoinBatchReset(VectorHashJoinState *state)
{
	if (state == NULL)
		return;
	if (state->output != NULL)
		VectorBatchReset(state->output);
	if (state->output_alt != NULL)
		VectorBatchReset(state->output_alt);
	state->output_swap = false;
	state->detach_output = state->detach_output;
	state->outer_batch = NULL;
	state->outer_position = 0;
	state->outer_eof = false;
	state->done = false;
	state->built = state->hj->hj_HashTable != NULL;
	state->outer_in_progress = false;
	state->fast_checked = false;
	state->resume_active = false;
	state->finish_prepped = false;
	state->finish_done = false;
	state->finish_bucket = 0;
	state->finish_skew = 0;
	state->finish_tuple = NULL;
	MemoryContextReset(state->outer_values);
	VectorHashJoinBatchReset(state->outer_join);
}

void
VectorHashJoinDestroy(VectorHashJoinState *state)
{
	if (state == NULL)
		return;
	if (state->outer_join != NULL)
		VectorHashJoinDestroy(state->outer_join);
	if (state->output != NULL)
		VectorBatchDestroy(state->output);
	if (state->hash_slot != NULL)
		ExecDropSingleTupleTableSlot(state->hash_slot);
	vhj_spill_free_parts(state);
	MemoryContextDelete(state->context);
	pfree(state);
}

/*
 * Build the hash table from join output batches when the build side of the
 * join is itself a batch pipeline; otherwise MultiExecHash pulls rows the
 * usual way.  The per-row sequence mirrors MultiExecPrivateHash.
 */
static void
VectorHashBuildFromBatches(VectorHashJoinState *state, HashState *hashNode,
						   HashJoinTable hashtable)
{
	ExprContext *econtext = hashNode->ps.ps_ExprContext;
	List	   *hashkeys = hashNode->hashkeys;
	PlanState  *child = outerPlanState(hashNode);
	Instrumentation *instr = hashNode->ps.instrument;
	TupleTableSlot *slot;
	int			ncols;
	int			col;
	int			row;
	bool		quit = false;

	/*
	 * This path replaces MultiExecHash, whose own instrument never runs
	 * here; open the node's instrument once, like MultiExecHash does,
	 * and count the built tuples at the end.  Reuse an already-running
	 * window if the standard path opened one.
	 */
	bool		opened = false;

	if (instr && INSTR_TIME_IS_ZERO(instr->starttime))
	{
		InstrStartNode(instr);
		opened = true;
	}

	slot = MakeSingleTupleTableSlot(child->ps_ResultTupleDesc, &TTSOpsVirtual);
	ncols = slot->tts_tupleDescriptor->natts;

	for (;;)
	{
		VectorBatch *batch = NULL;

		/*
		 * The build feed callback (VectorHashJoinSetBuildSource) pulls the
		 * next batch: true with a batch to insert, true with NULL at end
		 * of stream, false when the source declined (treated as EOF; the
		 * init side gates the source before setting it).
		 */
		if (!state->next_build(state->build_arg, &batch) || batch == NULL)
			break;

		for (row = 0; row < batch->nselected; row++)
		{
			bool		hashkeys_null = false;
			uint32		hashvalue;
			Datum		value;
			bool		isnull;
			/*
			 * A region's scan batch carries a selection: positions map to
			 * rows through it, raw indices would read unfiltered rows.
			 * A nested join's output batches have an identity selection.
			 */
			int			r = VectorBatchSelectedRow(batch, row);

			CHECK_FOR_INTERRUPTS();

			ExecClearTuple(slot);
			for (col = 0; col < ncols; col++)
			{
				value = VectorBatchGetDatum(batch, col, r);
				isnull = VectorBatchIsNull(batch, col, r);
				slot->tts_values[col] = value;
				slot->tts_isnull[col] = isnull;
			}
			slot->tts_nvalid = ncols;
			ExecStoreVirtualTuple(slot);

			econtext->ecxt_outertuple = slot;
			if (ExecHashGetHashValue(hashNode, hashtable, econtext, hashkeys,
									 false, hashtable->keepNulls,
									 &hashvalue, &hashkeys_null))
			{
				int			bucketNumber = ExecHashGetSkewBucket(hashtable, hashvalue);

				if (bucketNumber != INVALID_SKEW_BUCKET_NO)
				{
					ExecHashSkewTableInsert(hashNode, hashtable, slot, hashvalue,
											bucketNumber);
					hashtable->skewTuples += 1;
				}
				else
					ExecHashTableInsert(hashNode, hashtable, slot, hashvalue);
				hashtable->totalTuples += 1;
			}

			if (hashkeys_null)
			{
				hashNode->hs_hashkeys_null = true;
				if (hashNode->hs_quit_if_hashkeys_null)
				{
					quit = true;
					break;
				}
			}
		}
		if (quit)
			break;
	}

	ExecClearTuple(slot);
	ExecDropSingleTupleTableSlot(slot);

	/* the same finishing steps as MultiExecPrivateHash */
	hashtable->nbatch_outstart = hashtable->nbatch;
	if (hashtable->nbuckets != hashtable->nbuckets_optimal)
		ExecHashIncreaseNumBuckets(hashtable);
	hashtable->spaceUsed += hashtable->nbuckets * sizeof(HashJoinTuple);
	if (hashtable->spaceUsed > hashtable->spacePeak)
		hashtable->spacePeak = hashtable->spaceUsed;
	hashtable->partialTuples = hashtable->totalTuples;
	if (opened)
		InstrStopNode(instr, hashtable->partialTuples);
}

void
VectorHashJoinBuild(VectorHashJoinState *state)
{
	HashJoinState *node = state->hj;
	HashState  *hashNode = castNode(HashState, innerPlanState(node));
	HashJoinTable hashtable;

	hashtable = ExecHashTableCreate(hashNode, node, node->hj_HashOperators,
									node->hj_Collations,
									HJ_FILL_INNER(node) || hashNode->hs_keepnull,
									PlanStateOperatorMemKB((PlanState *) hashNode));
	node->hj_HashTable = hashtable;
	hashNode->hashtable = hashtable;
	state->probe_hash_coll = hashtable->collations[0];
	switch (hashtable->outer_hashfunctions[0].fn_oid)
	{
		case F_HASHINT2:
			state->probe_hash_kind = VH_HASH_INT2;
			break;
		case F_HASHINT4:
			state->probe_hash_kind = VH_HASH_INT4;
			break;
		case F_HASHINT8:
			state->probe_hash_kind = VH_HASH_INT8;
			break;
		case F_HASHOID:
			state->probe_hash_kind = VH_HASH_OID;
			break;
		case F_HASHBPCHAR:
			state->probe_hash_kind = VH_HASH_BPCHAR;
			break;
		case F_HASHTEXT:
			state->probe_hash_kind = VH_HASH_TEXT;
			break;
		default:
			state->probe_hash_kind = VH_HASH_FMGR;
			break;
	}

	/* CDB: the spill-reload path expects the stats workarea under EXPLAIN */
	if ((node->js.ps.state->es_instrument & INSTRUMENT_CDB) != 0)
		ExecHashTableExplainInit(hashNode, node, hashtable);

	/*
	 * LASJ NOTIN: stop the build at the first null inner key; the join's
	 * result is empty in that case (same rule as the standard executor).
	 */
	hashNode->hs_quit_if_hashkeys_null =
		(node->js.jointype == JOIN_LASJ_NOTIN);

	SIMPLE_FAULT_INJECTOR("multi_exec_hash_large_vmem");

	if (state->next_build != NULL)
		VectorHashBuildFromBatches(state, hashNode, hashtable);
	else
		MultiExecHash(hashNode);

	node->hj_HashTable = hashNode->hashtable;
	node->hj_HashTable->nbatch_outstart = node->hj_HashTable->nbatch;
	node->hj_InnerEmpty = node->hj_HashTable->totalTuples == 0;
	node->hj_OuterNotEmpty = false;
	node->hj_JoinState = HJ_NEED_NEW_OUTER;
	/*
	 * An empty build side cannot produce output for INNER/SEMI joins:
	 * stop before pulling any probe batches, the row executor's
	 * empty-hash-table shortcut (it never scans the outer then).  LEFT
	 * still emits null-extended outer rows, ANTI passes them all, and
	 * RIGHT/FULL hand unmatched stored tuples to the finish phase, so
	 * those must scan.
	 */
	if (node->hj_InnerEmpty &&
		(node->js.jointype == JOIN_INNER || node->js.jointype == JOIN_SEMI))
		state->done = true;

	/*
	 * Vector spill gate: a multi-batch build of a fast-probe join type
	 * keeps its probe side batch-true across reloads.  RIGHT/FULL stay
	 * with the row machine: their finish phase is per batch and remains
	 * unconverted.
	 */
	state->spill_probe = false;
	if (gp_vectorized_spill_join &&
		hashtable->nbatch > 1 &&
		hashtable->parallel_state == NULL &&
		!state->fill_inner &&
		!state->hj->reuse_hashtable)
	{
		vhj_spill_free_parts(state);
		vhj_spill_init(state, hashtable);
		state->spill_probe = true;
	}
}

/*
 * Uninstrumented body of VectorHashJoinNextRow.  The batch driver calls
 * this directly: VectorHashJoinNextBatch already holds the join node's
 * instrument open for the whole batch, and a nested InstrStartNode on
 * the same instrument fails the "called twice in a row" assertion under
 * EXPLAIN ANALYZE (the same shape as the vectorized sort's double start).
 */
static TupleTableSlot *
VectorHashJoinNextRowBody(VectorHashJoinState *state, VectorBatch *batch,
						  int position)
{
	HashJoinState *hj = state->hj;
	TupleTableSlot *outer = hj->hj_OuterTupleSlot;
	int			row = VectorBatchSelectedRow(batch, position);
	int			col;

	if (!state->built)
	{
		VectorHashJoinBuild(state);
		state->built = true;
	}

	if (state->outer_dirty)
	{
		MemoryContextReset(state->outer_values);
		state->outer_dirty = false;
	}
	ExecClearTuple(outer);
	for (col = 0; col < state->outer_ncols; col++)
	{
		AttrNumber	attno = state->outer_attnos[col];

		Datum		value = VectorBatchGetDatum(batch, attno - 1, row);
		bool		isnull = VectorBatchIsNull(batch, attno - 1, row);

		/*
		 * Result slots project by-ref outer values by reference and consumers
		 * may outlive the current batch, so the copy cannot be skipped (an
		 * attempt regressed q14 with invalid-memory errors).
		 */
		if (!isnull && !batch->columns[attno - 1].typbyval)
		{
			MemoryContext oldcontext = MemoryContextSwitchTo(state->outer_values);

			value = datumCopy(value, false, batch->columns[attno - 1].typlen);
			state->outer_dirty = true;
			MemoryContextSwitchTo(oldcontext);
		}
		outer->tts_values[col] = value;
		outer->tts_isnull[col] = isnull;
	}
	outer->tts_nvalid = state->outer_ncols;
	ExecStoreVirtualTuple(outer);
	state->outer_in_progress = true;
	return VectorHashJoinProbe(hj, outer);
}

/*
 * Public entry for the region's own per-row driver: it replaces
 * ExecProcNode's instrumentation, so it starts and stops the join node's
 * instrument around one output row.
 */
TupleTableSlot *
VectorHashJoinNextRow(VectorHashJoinState *state, VectorBatch *batch, int position)
{
	Instrumentation *instr = state->hj->js.ps.instrument;
	TupleTableSlot *result;

	if (instr)
		InstrStartNode(instr);
	result = VectorHashJoinNextRowBody(state, batch, position);
	if (instr)
		InstrStopNode(instr, result ? 1 : 0);
	return result;
}

bool
VectorHashJoinInProgress(VectorHashJoinState *state)
{
	return state->outer_in_progress;
}

/*
 * Uninstrumented resume of a suspended outer row, for the batch driver's
 * own loop - the instrument is already open there (see
 * VectorHashJoinNextRowBody).  VectorHashJoinContinue below is the
 * instrumented entry for the region's per-row driver.
 */
static TupleTableSlot *
VectorHashJoinContinueBody(VectorHashJoinState *state)
{
	TupleTableSlot *result;

	result = VectorHashJoinProbe(state->hj, NULL);
	if (VectorHashJoinNeedsNewOuter(state->hj))
		state->outer_in_progress = false;
	return result;
}

TupleTableSlot *
VectorHashJoinContinue(VectorHashJoinState *state)
{
	Instrumentation *instr = state->hj->js.ps.instrument;
	TupleTableSlot *result;

	if (instr)
		InstrStartNode(instr);
	result = VectorHashJoinContinueBody(state);
	if (instr)
		InstrStopNode(instr, result ? 1 : 0);
	return result;
}

/*
 * Uninstrumented fill_inner finish for the batch driver's loop; same
 * nesting rule as ContinueBody.  VectorHashJoinFinish below is the
 * instrumented entry for the region's per-row driver.
 */
static TupleTableSlot *
VectorHashJoinFinishBody(VectorHashJoinState *state)
{
	TupleTableSlot *result;

	if (!state->built)
	{
		VectorHashJoinBuild(state);
		state->built = true;
	}
	result = VectorHashJoinProbeFinal(state->hj);
	return result;
}

TupleTableSlot *
VectorHashJoinFinish(VectorHashJoinState *state)
{
	Instrumentation *instr = state->hj->js.ps.instrument;
	TupleTableSlot *result;

	if (instr)
		InstrStartNode(instr);
	result = VectorHashJoinFinishBody(state);
	if (instr)
		InstrStopNode(instr, result ? 1 : 0);
	return result;
}

/*
 * Batched fill_inner finish: walk the hash table's buckets (single batch,
 * the only shape the fast probe gate approves), assembling each unmatched
 * stored tuple directly into the output batch - outer columns null-filled,
 * inner columns read positionally.  The cursor persists across calls, so
 * the walk resumes where the previous output batch stopped.  The non-join
 * qual gates each emission, exactly like the standard executor's
 * unmatched-inner walk.
 */
static int
VectorHashFinishBatch(VectorHashJoinState *state, int start_row)
{
	HashJoinState *hj = state->hj;
	HashJoinTable hashtable = hj->hj_HashTable;

	if (hashtable == NULL || hashtable->eagerlyReleased)
	{
		/* squelched mid-run: the table is gone, nothing more to emit */
		state->finish_done = true;
		return start_row;
	}
	VectorBatch *out = VectorHashJoinOutput(state);
	TupleTableSlot *hslot = hj->hj_HashTupleSlot;
	ExprContext *econtext = hj->js.ps.ps_ExprContext;
	int			nrows = start_row;
	int			c;
	MemoryContext oldcontext;

	if (!state->finish_prepped)
	{
		state->finish_prepped = true;
		state->finish_bucket = 0;
		state->finish_skew = 0;
		state->finish_tuple = NULL;
		state->finish_done = false;
	}
	while (nrows < out->capacity && !state->finish_done)
	{
		HashJoinTuple tuple = state->finish_tuple;

		/*
		 * Advance the cursor: resuming an emitted tuple walks its chain;
		 * NULL (emitted tuple's chain or a fetched bucket exhausted) makes
		 * the next call fetch the following bucket, whose index was already
		 * advanced below.
		 */
		if (tuple != NULL)
			tuple = tuple->next.unshared;
		else if (state->finish_bucket < hashtable->nbuckets)
		{
			tuple = hashtable->buckets.unshared[state->finish_bucket];
			state->finish_bucket++;
		}
		else if (state->finish_skew < hashtable->nSkewBuckets)
		{
			int			j = hashtable->skewBucketNums[state->finish_skew];

			tuple = hashtable->skewBucket[j]->tuples;
			state->finish_skew++;
		}
		else
		{
			state->finish_done = true;
			break;
		}

		while (tuple != NULL &&
			   HeapTupleHeaderHasMatch(HJTUPLE_MINTUPLE(tuple)))
			tuple = tuple->next.unshared;

		/*
		 * Park the cursor on the tuple this call will emit (or NULL when
		 * the chain ended), so a capacity stop resumes after it and an
		 * exhausted chain moves to the next bucket.
		 */
		state->finish_tuple = tuple;
		if (tuple == NULL)
			continue;

		ExecStoreMinimalTuple(HJTUPLE_MINTUPLE(tuple), hslot, false);
		slot_getallattrs(hslot);

		/*
		 * The non-join qual gates the null-outer row's emission, like
		 * the standard ExecScanHashTableForUnmatched caller.  The cursor
		 * is already parked past this tuple, so a filtered row simply
		 * does not emit.
		 */
		if (hj->js.ps.qual != NULL)
		{
			ResetExprContext(econtext);
			econtext->ecxt_outertuple = hj->hj_NullOuterTupleSlot;
			econtext->ecxt_innertuple = hslot;
			if (!ExecQual(hj->js.ps.qual, econtext))
				continue;
		}
		oldcontext = MemoryContextSwitchTo(out->varlena_context);
		for (c = 0; c < state->out_ncols; c++)
		{
			Datum		value = 0;
			bool		isnull = true;

			if (!state->out_is_outer[c])
				value = slot_getattr(hslot, state->out_src[c], &isnull);
			value = VectorBatchCopyDatumInContext(out, c, value, isnull);
			VectorBatchSetValue(out, c, nrows, value, isnull);
		}
		MemoryContextSwitchTo(oldcontext);
		nrows++;
	}
	return nrows;
}

void
VectorHashJoinReset(VectorHashJoinState *state)
{
	/*
	 * A spilled join replays its partitions during the pass, and the row
	 * machine's reuse path cannot refill them, so a rescan drops the hash
	 * table and rebuilds from scratch.
	 */
	if (state->spill_probe && state->hj->hj_HashTable != NULL &&
		!state->hj->hj_HashTable->eagerlyReleased)
	{
		HashState  *hashNode = castNode(HashState, innerPlanState(state->hj));

		ExecHashTableDestroy(hashNode, state->hj->hj_HashTable);
		state->hj->hj_HashTable = NULL;
		hashNode->hashtable = NULL;
		state->spill_probe = false;

		/*
		 * The rebuild re-pulls the build side, but the region boundary
		 * swallowed the squelch: the inner chain sits at its end-of-stream
		 * state with righttree->squelched clear, so ExecReScanHashJoin's
		 * squelched-righttree shortcut would leave it there and the
		 * rebuilt table would come out empty.  Rescan the build side
		 * here, the way the row machine's rebuild branch does.
		 */
		if (state->hj->js.ps.righttree->chgParam == NULL)
			ExecReScan(state->hj->js.ps.righttree);
	}
	ExecReScanHashJoin(state->hj);
	VectorHashJoinBatchReset(state);
	MemoryContextReset(state->outer_values);
	state->built = state->hj->hj_HashTable != NULL;
	state->outer_in_progress = false;
}
