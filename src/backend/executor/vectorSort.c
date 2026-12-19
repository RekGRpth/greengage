/*-------------------------------------------------------------------------
 *
 * vectorSort.c
 *      Batch-oriented sorting for vector regions.
 *
 * The VectorSort machinery lives here so that nodeSort.c, an inherited
 * PostgreSQL file, keeps only its call sites.  The public entry points
 * are declared in executor/nodeSort.h.
 *
 * IDENTIFICATION
 *      src/backend/executor/vectorSort.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "access/parallel.h"
#include "executor/executor.h"
#include "executor/nodeSort.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "utils/tuplesort.h"
#include "executor/instrument.h"
#include "executor/vectorBatch.h"
#include "utils/datum.h"
#include "utils/sortsupport.h"
#include "utils/workfile_mgr.h"

bool
VectorSortPlanIsSupported(Sort *sort)
{
	return sort->numCols > 0 && sort->plan.qual == NIL &&
		sort->plan.initPlan == NIL && sort->plan.extParam == NULL &&
		sort->plan.allParam == NULL;
}

typedef struct VectorSortColumn
{
	Datum	   *values;
	int32	   *i32_values;
	int16	   *i16_values;
	uint64	   *nulls;
	Oid			typid;
	int16		typlen;
	bool		typbyval;
} VectorSortColumn;

typedef struct VectorSortState
{
	SortState  *node;
	VectorSortColumn *columns;
	SortSupport sort_keys;
	MemoryContext values_context;
	int32	   *order;
	int			ncols;
	int64		nrows;
	int64		capacity;
	int64		position;
	int64		mark_position;	/* native mark/restore cursor, -1 = none */
	int64		mem_limit;
	bool		native;
	bool		packed_i32;
} VectorSortState;

static inline Datum
VectorSortGetDatum(VectorSortColumn *column, int64 row)
{
	if (column->i16_values != NULL)
		return Int16GetDatum(column->i16_values[row]);
	if (column->i32_values != NULL)
	{
		if (column->typid == FLOAT4OID)
		{
			uint32		bits = (uint32) column->i32_values[row];
			float4		value;

			memcpy(&value, &bits, sizeof(value));
			return Float4GetDatum(value);
		}
		return Int32GetDatum(column->i32_values[row]);
	}
	return column->values[row];
}

static Tuplesortstate *
VectorSortBegin(SortState *node)
{
	Sort	   *plannode = (Sort *) node->ss.ps.plan;
	Tuplesortstate *tuplesortstate;

	if (node->tuplesortstate != NULL)
		return (Tuplesortstate *) node->tuplesortstate;

	node->ss.ps.state->es_direction = ForwardScanDirection;
	tuplesortstate = tuplesort_begin_heap(ExecGetResultType(outerPlanState(node)),
										 plannode->numCols,
										 plannode->sortColIdx,
										 plannode->sortOperators,
										 plannode->collations,
										 plannode->nullsFirst,
										 PlanStateOperatorMemKB((PlanState *) node),
										 NULL, node->randomAccess);
	if (node->bounded)
		tuplesort_set_bound(tuplesortstate, node->bound);
	node->tuplesortstate = tuplesortstate;
	if (node->ss.ps.instrument && node->ss.ps.instrument->need_cdb)
		tuplesort_set_instrument(tuplesortstate, node->ss.ps.instrument,
								 node->ss.ps.cdbexplainbuf);
	return tuplesortstate;
}

void
VectorSortPutTuple(SortState *node, TupleTableSlot *slot)
{
	Assert(!node->sort_Done);
	tuplesort_puttupleslot(VectorSortBegin(node), slot);
}

static VectorSortState *
VectorSortCreate(SortState *node, const VectorBatch *batch)
{
	EState	   *estate = node->ss.ps.state;
	Sort	   *sort = (Sort *) node->ss.ps.plan;
	TupleDesc	tupdesc = ExecGetResultType(outerPlanState(node));
	VectorSortState *state;
	MemoryContext oldcontext;
	int			col;

	oldcontext = MemoryContextSwitchTo(estate->es_query_cxt);
	state = palloc0(sizeof(VectorSortState));
	state->node = node;
	state->packed_i32 = batch->packed_i32;
	state->ncols = tupdesc->natts;
	state->columns = palloc0(sizeof(VectorSortColumn) * Max(state->ncols, 1));
	state->sort_keys = palloc0(sizeof(SortSupportData) * sort->numCols);
	state->mem_limit = (int64) PlanStateOperatorMemKB((PlanState *) node) * 1024;
	state->native = state->mem_limit > 0;
	state->mark_position = -1;	/* palloc0 above would leave a fake mark at 0 */
	state->values_context = AllocSetContextCreate(estate->es_query_cxt,
											 "Vector Sort Values",
											 ALLOCSET_DEFAULT_MINSIZE,
											 ALLOCSET_DEFAULT_INITSIZE,
											 ALLOCSET_DEFAULT_MAXSIZE);
	for (col = 0; col < state->ncols; col++)
	{
		Form_pg_attribute attr = TupleDescAttr(tupdesc, col);

		state->columns[col].typid = attr->atttypid;
		state->columns[col].typlen = attr->attlen;
		state->columns[col].typbyval = attr->attbyval;
	}
	for (col = 0; col < sort->numCols; col++)
	{
		SortSupport key = &state->sort_keys[col];

		key->ssup_cxt = estate->es_query_cxt;
		key->ssup_collation = sort->collations[col];
		key->ssup_nulls_first = sort->nullsFirst[col];
		key->ssup_attno = sort->sortColIdx[col];
		PrepareSortSupportFromOrderingOp(sort->sortOperators[col], key);
	}
	node->vector_sort_state = state;
	MemoryContextSwitchTo(oldcontext);
	return state;
}

static void
VectorSortPutBatchRows(SortState *node, const VectorBatch *batch,
					   const int *input_attnos)
{
	TupleTableSlot *input = node->ss.ss_ScanTupleSlot;
	int			pos;

	for (pos = 0; pos < batch->nselected; pos++)
	{
		int			row = VectorBatchSelectedRow(batch, pos);
		int			col;

		ExecClearTuple(input);
		for (col = 0; col < node->ss.ps.ps_ResultTupleDesc->natts; col++)
		{
			int			attno = input_attnos[col];

			Assert(attno >= 0 && attno < batch->ncols);
			input->tts_values[col] = VectorBatchGetDatum(batch, attno, row);
			input->tts_isnull[col] = VectorBatchIsNull(batch, attno, row);
		}
		input->tts_nvalid = node->ss.ps.ps_ResultTupleDesc->natts;
		ExecStoreVirtualTuple(input);
		VectorSortPutTuple(node, input);
	}
}

static void
VectorSortFallback(VectorSortState *state)
{
	SortState  *node = state->node;
	TupleTableSlot *input = node->ss.ss_ScanTupleSlot;
	int64		row;
	int			col;

	Assert(state->native);
	if (state->mark_position >= 0)
		elog(ERROR, "vector sort cannot spill with a mark position saved");
	VectorSortBegin(node);
	for (row = 0; row < state->nrows; row++)
	{
		ExecClearTuple(input);
		for (col = 0; col < state->ncols; col++)
		{
			input->tts_values[col] = VectorSortGetDatum(&state->columns[col], row);
			input->tts_isnull[col] =
				(state->columns[col].nulls[row / 64] &
				 ((uint64) 1 << (row % 64))) != 0;
		}
		input->tts_nvalid = state->ncols;
		ExecStoreVirtualTuple(input);
		VectorSortPutTuple(node, input);
	}
	MemoryContextReset(state->values_context);
	state->order = NULL;
	for (col = 0; col < state->ncols; col++)
	{
		state->columns[col].values = NULL;
		state->columns[col].i32_values = NULL;
		state->columns[col].i16_values = NULL;
		state->columns[col].nulls = NULL;
	}
	state->nrows = 0;
	state->capacity = 0;
	state->position = 0;
	state->native = false;
	state->mark_position = -1;
}

/*
 * A packed column compares as a raw integer, so a sort key on one may only
 * use the type's default ordering operators; a custom opclass with
 * different semantics keeps the column in the datum layout, where the
 * SortSupport comparator decides.
 */
static bool
vector_sort_packable_key(Sort *sort, int col, Oid typid)
{
	Oid			op = InvalidOid;
	int			key;

	if (typid != INT2OID && typid != INT4OID &&
		typid != DATEOID && typid != FLOAT4OID)
		return false;
	for (key = 0; key < sort->numCols; key++)
		if (sort->sortColIdx[key] - 1 == col)
			op = sort->sortOperators[key];
	if (op == InvalidOid)
		return true;		/* not a sort key: never compared packed */
	if (typid == INT2OID)
		return op == 95 || op == 520;	/* int2lt, int2gt */
	if (typid == INT4OID)
		return op == 97 || op == 521;	/* int4lt, int4gt */
	if (typid == FLOAT4OID)
		return op == 622 || op == 623;	/* float4lt, float4gt */
	return op == 1095 || op == 1097;	/* date_lt, date_gt */
}

static void
VectorSortGrow(VectorSortState *state)
{
	int64		new_capacity = state->capacity == 0 ?
		VECTOR_BATCH_DEFAULT_CAPACITY : Min(state->capacity * 2, (int64) INT32_MAX);
	MemoryContext oldcontext;
	int			col;

	Assert(new_capacity > state->capacity);
	oldcontext = MemoryContextSwitchTo(state->values_context);
	if (state->order == NULL)
		state->order = palloc(sizeof(int32) * new_capacity);
	else
		state->order = repalloc(state->order, sizeof(int32) * new_capacity);
	for (col = 0; col < state->ncols; col++)
	{
		VectorSortColumn *column = &state->columns[col];
		Size		nullsize = sizeof(uint64) * VECTOR_BATCH_NULLWORDS(new_capacity);
		Sort	   *sort = (Sort *) state->node->ss.ps.plan;
		bool		packable = vector_sort_packable_key(sort, col,
														   column->typid);

		if (column->values == NULL && column->i32_values == NULL &&
			column->i16_values == NULL)
		{
			if (state->packed_i32 && packable && column->typid == INT2OID)
				column->i16_values = palloc0(sizeof(int16) * new_capacity);
			else if (state->packed_i32 && packable &&
					 (column->typid == INT4OID || column->typid == DATEOID ||
					  column->typid == FLOAT4OID))
				column->i32_values = palloc0(sizeof(int32) * new_capacity);
			else
				column->values = palloc0(sizeof(Datum) * new_capacity);
			column->nulls = palloc0(nullsize);
		}
		else
		{
			if (column->i16_values != NULL)
				column->i16_values = repalloc(column->i16_values,
					sizeof(int16) * new_capacity);
			else if (column->i32_values != NULL)
				column->i32_values = repalloc(column->i32_values,
					sizeof(int32) * new_capacity);
			else
				column->values = repalloc(column->values, sizeof(Datum) * new_capacity);
			column->nulls = repalloc(column->nulls, nullsize);
		}
	}
	state->capacity = new_capacity;
	MemoryContextSwitchTo(oldcontext);
}

static inline int
VectorSortPackedCompare(VectorSortState *state, int key, int col,
						int32 a, int32 b, bool anull, bool bnull)
{
	VectorSortColumn *column = &state->columns[col];
	SortSupport ssup = &state->sort_keys[key];
	int			cmp;

	if (anull || bnull)
		return ApplySortComparator((Datum) 0, anull, (Datum) 0, bnull, ssup);
	if (column->i16_values != NULL)
	{
		int16		l = column->i16_values[a];
		int16		r = column->i16_values[b];

		cmp = l < r ? -1 : l > r ? 1 : 0;
	}
	else if (column->typid == FLOAT4OID)
	{
		uint32		lbits = (uint32) column->i32_values[a];
		uint32		rbits = (uint32) column->i32_values[b];
		float4		l;
		float4		r;

		memcpy(&l, &lbits, sizeof(l));
		memcpy(&r, &rbits, sizeof(r));
		cmp = float4_cmp_internal(l, r);
	}
	else
	{
		int32		l = column->i32_values[a];
		int32		r = column->i32_values[b];

		cmp = l < r ? -1 : l > r ? 1 : 0;
	}
	if (ssup->ssup_reverse)
		INVERT_COMPARE_RESULT(cmp);
	return cmp;
}

static int
VectorSortCompare(const void *left, const void *right, void *arg)
{
	VectorSortState *state = (VectorSortState *) arg;
	int32		a = *(const int32 *) left;
	int32		b = *(const int32 *) right;
	Sort	   *sort = (Sort *) state->node->ss.ps.plan;
	int			key;

	for (key = 0; key < sort->numCols; key++)
	{
		int			col = sort->sortColIdx[key] - 1;
		VectorSortColumn *column = &state->columns[col];
		bool		anull = (column->nulls[a / 64] & ((uint64) 1 << (a % 64))) != 0;
		bool		bnull = (column->nulls[b / 64] & ((uint64) 1 << (b % 64))) != 0;
		int			cmp;

		if (column->i16_values != NULL || column->i32_values != NULL)
			cmp = VectorSortPackedCompare(state, key, col, a, b, anull, bnull);
		else
			cmp = ApplySortComparator(column->values[a], anull,
									  column->values[b], bnull,
									  &state->sort_keys[key]);

		if (cmp != 0)
			return cmp;
	}
	if (a < b)
		return -1;
	if (a > b)
		return 1;
	return 0;
}

void
VectorSortPutBatch(SortState *node, const VectorBatch *batch,
				   const int *input_attnos)
{
	VectorSortState *state = (VectorSortState *) node->vector_sort_state;
	MemoryContext oldcontext;
	int			pos;
	int			col;

	Assert(!node->sort_Done);
	if (state == NULL && !node->bounded && !node->randomAccess)
		state = VectorSortCreate(node, batch);
	if (state == NULL || !state->native)
	{
		VectorSortPutBatchRows(node, batch, input_attnos);
		return;
	}
	if (state->nrows > (int64) INT32_MAX - batch->nselected)
	{
		VectorSortFallback(state);
		VectorSortPutBatchRows(node, batch, input_attnos);
		return;
	}
	while (state->capacity < state->nrows + batch->nselected)
		VectorSortGrow(state);

	oldcontext = MemoryContextSwitchTo(state->values_context);
	for (pos = 0; pos < batch->nselected; pos++)
	{
		int			input_row = VectorBatchSelectedRow(batch, pos);
		int64		row = state->nrows + pos;

		state->order[row] = row;
		for (col = 0; col < state->ncols; col++)
		{
			VectorSortColumn *column = &state->columns[col];
			VectorColumn *source;
			int			attno = input_attnos[col];
			Datum		value;
			bool		isnull;
			uint64		mask = (uint64) 1 << (row % 64);

			Assert(attno >= 0 && attno < batch->ncols);
			source = &batch->columns[attno];
			isnull = VectorBatchIsNull(batch, attno, input_row);
			if (column->i16_values != NULL)
				column->i16_values[row] = source->i16_values[input_row];
			else if (column->i32_values != NULL)
				column->i32_values[row] = source->i32_values[input_row];
			else
			{
				value = VectorBatchGetDatum(batch, attno, input_row);
				if (!isnull && !column->typbyval)
					value = datumCopy(value, column->typbyval, column->typlen);
				column->values[row] = value;
			}
			if (isnull)
				column->nulls[row / 64] |= mask;
			else
				column->nulls[row / 64] &= ~mask;
		}
	}
	state->nrows += batch->nselected;
	MemoryContextSwitchTo(oldcontext);
	if (MemoryContextMemAllocated(state->values_context, true) > state->mem_limit)
		VectorSortFallback(state);
}

void
VectorSortFinish(SortState *node)
{
	VectorSortState *state = (VectorSortState *) node->vector_sort_state;
	Tuplesortstate *tuplesortstate;
	ScanDirection dir = node->ss.ps.state->es_direction;

	if (node->sort_Done)
		return;
	if (state != NULL && state->native)
	{
		if (state->nrows > 1)
			qsort_arg(state->order, state->nrows, sizeof(int32),
					  VectorSortCompare, state);
		state->position = 0;
		state->mark_position = -1;
		node->sort_Done = true;
		node->bounded_Done = node->bounded;
		node->bound_Done = node->bound;
		return;
	}
	tuplesortstate = VectorSortBegin(node);
	tuplesort_performsort(tuplesortstate);
	node->ss.ps.state->es_direction = dir;
	node->sort_Done = true;
	node->bounded_Done = node->bounded;
	node->bound_Done = node->bound;
	if (node->shared_info && node->am_worker)
	{
		TuplesortInstrumentation *si;

		Assert(IsParallelWorker());
		Assert(ParallelWorkerNumber <= node->shared_info->num_workers);
		si = &node->shared_info->sinstrument[ParallelWorkerNumber];
		tuplesort_get_stats(tuplesortstate, si);
	}
}

/*
 * Emit the next row without touching the node's instrumentation.  The
 * instrumented entry point is VectorSortNext; VectorSortNextBatch runs
 * the whole batch under a single start/stop pair and must not re-enter
 * the instrumented wrapper (a second InstrStartNode on a running node
 * is an error under EXPLAIN ANALYZE's timing).
 */
static TupleTableSlot *
VectorSortNextRow(SortState *node)
{
	VectorSortState *state = (VectorSortState *) node->vector_sort_state;
	Tuplesortstate *tuplesortstate = (Tuplesortstate *) node->tuplesortstate;
	TupleTableSlot *slot;
	ScanDirection dir = node->ss.ps.state->es_direction;

	Assert(node->sort_Done);
	if (state != NULL && state->native)
	{
		int64		position;
		int32		row;
		int			col;

		slot = node->ss.ps.ps_ResultTupleSlot;
		ExecClearTuple(slot);
		if (state->position >= state->nrows)
		{
			if (!node->delayEagerFree)
				ExecEagerFreeSort(node);
			return slot;
		}
		position = state->position++;
		row = ScanDirectionIsForward(dir) ? state->order[position] :
			state->order[state->nrows - position - 1];
		for (col = 0; col < state->ncols; col++)
		{
			slot->tts_values[col] = VectorSortGetDatum(&state->columns[col], row);
			slot->tts_isnull[col] =
				(state->columns[col].nulls[row / 64] &
				 ((uint64) 1 << (row % 64))) != 0;
		}
		slot->tts_nvalid = state->ncols;
		slot = ExecStoreVirtualTuple(slot);
		return slot;
	}
	if (tuplesortstate == NULL)
		return NULL;
	slot = node->ss.ps.ps_ResultTupleSlot;
	(void) tuplesort_gettupleslot(tuplesortstate,
								  ScanDirectionIsForward(dir), false, slot, NULL);
	if (TupIsNull(slot) && !node->delayEagerFree)
		ExecEagerFreeSort(node);
	return slot;
}

TupleTableSlot *
VectorSortNext(SortState *node)
{
	/* the region drives the sort directly, so ExecProcNode's
	 * instrumentation never runs; approximate it per output row */
	Instrumentation *instr = node->ss.ps.instrument;
	TupleTableSlot *slot;

	if (instr)
		InstrStartNode(instr);
	slot = VectorSortNextRow(node);
	if (instr)
		InstrStopNode(instr, TupIsNull(slot) ? 0 : 1);
	return slot;
}

bool
VectorSortNextBatch(SortState *node, VectorBatch *batch,
					const int *output_attnos)
{
	Instrumentation *instr = node->ss.ps.instrument;

	/* the region drives the sort directly, so ExecProcNode's
	 * instrumentation never runs; approximate it per output batch.
	 * The non-native path emits through VectorSortNextRow: the whole
	 * batch runs under this single start/stop pair, and re-entering the
	 * instrumented wrapper would start the running node a second time. */
	if (instr)
		InstrStartNode(instr);

	VectorSortState *state = (VectorSortState *) node->vector_sort_state;
	bool		native = state != NULL && state->native;
	bool		forward = ScanDirectionIsForward(node->ss.ps.state->es_direction);
	int			nrows = 0;
	int			col;

	Assert(node->sort_Done);
	VectorBatchReset(batch);
	if (native)
	{
		nrows = Min(batch->capacity, state->nrows - state->position);
		for (col = 0; col < state->ncols; col++)
		{
			VectorSortColumn *column = &state->columns[col];
			int			attno = output_attnos[col];
			int			pos;

			Assert(attno >= 0 && attno < batch->ncols);
			for (pos = 0; pos < nrows; pos++)
			{
				int64		position = state->position + pos;
				int32		row = forward ? state->order[position] :
					state->order[state->nrows - position - 1];

				VectorBatchSetValue(batch, attno, pos, VectorSortGetDatum(column, row),
					(column->nulls[row / 64] & ((uint64) 1 << (row % 64))) != 0);
			}
		}
		state->position += nrows;
	}
	else
	{
		while (nrows < batch->capacity)
		{
			TupleTableSlot *slot = VectorSortNextRow(node);

			if (TupIsNull(slot))
				break;
			slot_getallattrs(slot);
			for (col = 0; col < node->ss.ps.ps_ResultTupleDesc->natts; col++)
			{
				int			attno = output_attnos[col];
				Datum		value = slot->tts_values[col];
				bool		isnull = slot->tts_isnull[col];

				Assert(attno >= 0 && attno < batch->ncols);
				value = VectorBatchCopyDatum(batch, attno, value, isnull);
				VectorBatchSetValue(batch, attno, nrows, value, isnull);
			}
			nrows++;
		}
	}
	VectorBatchSetRowCount(batch, nrows);
	if (nrows == 0 && native && !node->delayEagerFree)
		ExecEagerFreeSort(node);
	/*
	 * Credit the rows to the instrument in both paths: the non-native
	 * reader fills the batch through VectorSortNextRow and leaves the
	 * native branch's emitted assignment behind, so a tuplesort-fallback
	 * sort reported actual rows=0 under EXPLAIN ANALYZE while sorting
	 * hundreds of thousands of rows (query74's 88MB quicksorts).
	 */
	if (instr)
		InstrStopNode(instr, (uint64) nrows);
	return nrows > 0;
}

void
VectorSortReset(SortState *node)
{
	VectorSortState *state = (VectorSortState *) node->vector_sort_state;
	int			col;

	if (state == NULL || !state->native)
		return;
	MemoryContextReset(state->values_context);
	state->order = NULL;
	for (col = 0; col < state->ncols; col++)
	{
		state->columns[col].values = NULL;
		state->columns[col].i32_values = NULL;
		state->columns[col].i16_values = NULL;
		state->columns[col].nulls = NULL;
	}
	state->nrows = 0;
	state->capacity = 0;
	state->position = 0;
	state->mark_position = -1;
}

/*
 * Mark/restore for a region-driven native sort: the rows are fully stored,
 * so saving the output cursor is enough.  A non-native sort (row input or
 * after a mid-stream fallback to tuplesort) delegates to the standard
 * implementation, which handles tuplesortstate properly.
 */
void
VectorSortMarkPos(SortState *node)
{
	VectorSortState *state = (VectorSortState *) node->vector_sort_state;

	if (state != NULL && state->native)
	{
		state->mark_position = state->position;
		return;
	}
	ExecSortMarkPos(node);
}

void
VectorSortRestrPos(SortState *node)
{
	VectorSortState *state = (VectorSortState *) node->vector_sort_state;

	if (state != NULL && state->native)
	{
		if (state->mark_position < 0)
			elog(ERROR, "vector sort restore without mark");
		state->position = state->mark_position;
		return;
	}
	ExecSortRestrPos(node);
}

void
VectorSortDestroy(SortState *node)
{
	VectorSortState *state = (VectorSortState *) node->vector_sort_state;

	if (state == NULL)
		return;
	MemoryContextDelete(state->values_context);
	pfree(state->columns);
	pfree(state->sort_keys);
	pfree(state);
	node->vector_sort_state = NULL;
}

TupleTableSlot *
VectorSortExec(PlanState *pstate)
{
	return VectorSortNext(castNode(SortState, pstate));
}
