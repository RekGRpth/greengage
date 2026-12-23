/*-------------------------------------------------------------------------
 *
 * motionVector.c
 *      Vector batch paths of the motion layer.
 *
 * The encoded-batch send and receive paths live here so that
 * cdbmotion.c, an inherited interconnect file, keeps only its own
 * machinery.  The entry points are declared in cdb/cdbmotion.h and
 * cdb/cdbinterconnect.h; the shared internals in
 * cdb/motionVectorInternal.h.
 *
 * IDENTIFICATION
 *      src/backend/cdb/motion/motionVector.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"
#include "access/htup_details.h"
#include "catalog/pg_collation.h"
#include "cdb/cdbconn.h"
#include "cdb/cdbhash.h"
#include "cdb/ml_ipc.h"
#include "common/hashfn.h"
#include "executor/executor.h"
#include "executor/nodeMotion.h"
#include "executor/nodeVectorRegion.h"
#include "utils/fmgroids.h"
#include "utils/float.h"
#include "utils/rel.h"
#include "utils/relcache.h"


#include "cdb/cdbmotion.h"
#include "cdb/cdbinterconnect.h"
#include "cdb/tupchunk.h"
#include "cdb/tupchunklist.h"
#include "executor/vectorBatch.h"
#include "cdb/motionVectorInternal.h"
#include "utils/memutils.h"

/*
 * Send one encoded vector batch (VectorBatchEncodeRows payload) to a
 * single route.  The payload is split over TC_BATCH_START..MID*..END
 * chunks the same way large tuples are, so the interconnect treats it
 * as opaque bytes.
 */
SendReturnCode
SendBatchChunk(MotionLayerState *mlStates,
			   ChunkTransportState *transportStates,
			   int16 motNodeID,
			   const char *payload, int32 len,
			   int16 targetRoute)
{
	MotionNodeEntry *pMNEntry;
	const char *pos = payload;
	int32		remaining = len;
	MemoryContext oldCtxt;

	if (gp_motion_slice_noop != 0 && (gp_motion_slice_noop & (1 << currentSliceId)) != 0)
		return SEND_COMPLETE;

	pMNEntry = getMotionNodeEntry(mlStates, motNodeID);
	oldCtxt = MemoryContextSwitchTo(mlStates->motion_layer_mctx);

	{
		int32		space = Gp_max_tuple_chunk_size - TUPLE_CHUNK_HEADER_SIZE;

		/*
		 * A batch that fits one chunk travels as a single TC_BATCH_END
		 * chunk carrying the whole payload (a bare END marker would be
		 * payload-less and may not survive the interconnect).
		 */
		if (len <= space)
		{
			TupleChunkListItem item = getChunkFromCache(&pMNEntry->ser_tup_info.chunkCache);

			SetChunkDataSize(item->chunk_data, len);
			SetChunkType(item->chunk_data, TC_BATCH_END);
			memcpy(item->chunk_data + TUPLE_CHUNK_HEADER_SIZE, payload, len);
			item->chunk_length = len + TUPLE_CHUNK_HEADER_SIZE;
			item->inplace = NULL;
			item->p_next = NULL;
			if (!SendTupleChunkToAMS(mlStates, transportStates, motNodeID,
									 targetRoute, item))
			{
				pMNEntry->stopped = true;
				MemoryContextSwitchTo(oldCtxt);
				return STOP_SENDING;
			}
			MemoryContextSwitchTo(oldCtxt);
			return SEND_COMPLETE;
		}

		for (;;)
		{
			TupleChunkListItem item;
			int32		n = Min(space, remaining);
			bool		last = (remaining <= space);
			TupleChunkType tcType;

			if (pos == payload)
				tcType = TC_BATCH_START;
			else
				tcType = last ? TC_BATCH_END : TC_BATCH_MID;

			item = getChunkFromCache(&pMNEntry->ser_tup_info.chunkCache);
			SetChunkDataSize(item->chunk_data, n);
			SetChunkType(item->chunk_data, tcType);
			if (n > 0)
				memcpy(item->chunk_data + TUPLE_CHUNK_HEADER_SIZE, pos, n);
			item->chunk_length = n + TUPLE_CHUNK_HEADER_SIZE;
			item->inplace = NULL;
			item->p_next = NULL;

			if (!SendTupleChunkToAMS(mlStates, transportStates, motNodeID,
									 targetRoute, item))
			{
				pMNEntry->stopped = true;
				MemoryContextSwitchTo(oldCtxt);
				return STOP_SENDING;
			}

			pos += n;
			remaining -= n;

			if (last)
				break;
		}

	}

	MemoryContextSwitchTo(oldCtxt);
	return SEND_COMPLETE;
}

/*
 * The wire payload buffer carries its allocation size in a leading
 * Size word (the payload proper starts one MAXALIGN step in, so the
 * datum alignment is preserved): the recycling pool needs the size at
 * hand-back, when nothing else remembers it.  MAXALIGN keeps the
 * payload Datum-aligned; offsetof(StringInfoData, data) would be zero
 * and put the header inside the payload itself.
 */
#define WIRE_PAYLOAD_HDR	MAXALIGN(sizeof(Size))

/*
 * VectorBatchDestroy's recycle hook for fast-table aggregate batches:
 * the owner pools the shell (columns, selection, varlena context) and
 * the payload buffer.  Destroy is the release point of the batch
 * lifetime contract, so nothing can hold the storage once it is
 * pooled.
 */
void
VectorMotionRecycleBatch(void *owner, VectorBatch *batch)
{
	MotionNodeEntry *pMNEntry = (MotionNodeEntry *) owner;

	if (batch->wire_data != NULL)
	{
		char	   *raw = batch->wire_data - WIRE_PAYLOAD_HDR;
		Size		sz = *(Size *) raw;

		if (pMNEntry->wire_pool_count < MOTION_WIRE_POOL_MAX)
		{
			pMNEntry->wire_pool[pMNEntry->wire_pool_count] = raw;
			pMNEntry->wire_pool_cap[pMNEntry->wire_pool_count] = sz;
			pMNEntry->wire_pool_count++;
		}
		else
		{
			/* pool full: drop the smallest, keep the bigger buffers */
			int			i_min = 0;
			int			i;

			for (i = 1; i < MOTION_WIRE_POOL_MAX; i++)
				if (pMNEntry->wire_pool_cap[i] < pMNEntry->wire_pool_cap[i_min])
					i_min = i;
			if (sz >= pMNEntry->wire_pool_cap[i_min])
			{
				pfree(pMNEntry->wire_pool[i_min]);
				pMNEntry->wire_pool[i_min] = raw;
				pMNEntry->wire_pool_cap[i_min] = sz;
			}
			else
				pfree(raw);
		}
		batch->wire_data = NULL;
	}

	/* park the shell with its columns and context intact */
	batch->wire_owner = NULL;
	batch->wire_recycle = NULL;
	VectorBatchReset(batch);
	if (pMNEntry->shell_pool_count < MOTION_SHELL_POOL_MAX)
		pMNEntry->shell_pool[pMNEntry->shell_pool_count++] = batch;
	else
		VectorBatchDestroy(batch);
}

/*
 * Take a payload buffer from the recycling pool (the first one big
 * enough) or allocate a fresh one; the caller assembles into the data
 * after the size header.
 */
static char *
TakeWireBuffer(MotionNodeEntry *pMNEntry, int len)
{
	Size		need = (Size) len + 1 + WIRE_PAYLOAD_HDR;
	int			i;

	for (i = 0; i < pMNEntry->wire_pool_count; i++)
	{
		if (pMNEntry->wire_pool_cap[i] >= need)
		{
			char	   *raw = pMNEntry->wire_pool[i];

			pMNEntry->wire_pool[i] = pMNEntry->wire_pool[--pMNEntry->wire_pool_count];
			pMNEntry->wire_pool_cap[i] = pMNEntry->wire_pool_cap[pMNEntry->wire_pool_count];
			*(Size *) raw = need;
			return raw + WIRE_PAYLOAD_HDR;
		}
	}
	{
		char	   *raw = (char *) palloc(need);

		*(Size *) raw = need;
		return raw + WIRE_PAYLOAD_HDR;
	}
}

/*
 * Take a recycled batch shell (columns, selection and varlena context
 * intact) or create one, and wire it to this entry's recycle hook.
 */
static VectorBatch *
TakeMotionBatch(MotionLayerState *mlStates, MotionNodeEntry *pMNEntry)
{
	VectorBatch  *batch;

	if (pMNEntry->shell_pool_count > 0)
		batch = pMNEntry->shell_pool[--pMNEntry->shell_pool_count];
	else
		batch = VectorBatchCreate(mlStates->motion_layer_mctx,
								  pMNEntry->tuple_desc,
								  VECTOR_BATCH_DEFAULT_CAPACITY, false);
	batch->wire_owner = pMNEntry;
	batch->wire_recycle = VectorMotionRecycleBatch;
	return batch;
}

/*
 * Reassemble a TC_BATCH_* chunk sequence into one columnar batch and
 * queue it on the motion node entry for a vectorized consumer.
 */
void
reconstructBatch(MotionLayerState *mlStates, MotionNodeEntry *pMNEntry,
				 ChunkSorterEntry *pCSEntry)
{
	TupleChunkListItem tcItem;
	StringInfoData buf;
	VectorBatch  *batch;
	int			len = 0;

	/*
	 * One payload buffer per batch, recycled through the entry's pool at
	 * destroy: the decode hands the buffer over to the batch and its
	 * by-reference values point into it (zero-copy), so the buffer must
	 * stay untouched until the batch is destroyed.  The exact presize
	 * never grows the allocation.
	 */
	for (tcItem = pCSEntry->chunk_list.p_first; tcItem != NULL;
		 tcItem = tcItem->p_next)
		len += tcItem->chunk_length - TUPLE_CHUNK_HEADER_SIZE;

	buf.data = TakeWireBuffer(pMNEntry, len);
	buf.maxlen = len + 1;
	buf.len = 0;
	buf.cursor = 0;

	for (tcItem = pCSEntry->chunk_list.p_first; tcItem != NULL;
		 tcItem = tcItem->p_next)
		appendBinaryStringInfo(&buf,
							   GetChunkDataPtr(tcItem) + TUPLE_CHUNK_HEADER_SIZE,
							   tcItem->chunk_length - TUPLE_CHUNK_HEADER_SIZE);

	batch = TakeMotionBatch(mlStates, pMNEntry);
	VectorBatchDecodeRowsInto(batch, buf.data, buf.len);

	{
		ReadyBatch *node = (ReadyBatch *) palloc(sizeof(ReadyBatch));

		node->batch = batch;
		node->next = NULL;
		if (pMNEntry->ready_batch_tail != NULL)
			pMNEntry->ready_batch_tail->next = node;
		else
			pMNEntry->ready_batch_head = node;
		pMNEntry->ready_batch_tail = node;
	}

	clearTCList(&pMNEntry->ser_tup_info.chunkCache, &pCSEntry->chunk_list);
}

/*
 * Receive the next decoded vector batch from an unsorted motion, or
 * NULL at end of stream.  Tuples already received stay in the tuple
 * FIFO; a stream is homogeneous per sender, so mixed streams do not
 * occur in practice.
 */
VectorBatch *
RecvBatchFrom(MotionLayerState *mlStates,
			  ChunkTransportState *transportStates,
			  int16 motNodeID,
			  bool *tuples_only)
{
	MotionNodeEntry *pMNEntry = getMotionNodeEntry(mlStates, motNodeID);

	Assert(!pMNEntry->preserve_order);
	if (tuples_only != NULL)
		*tuples_only = false;

	for (;;)
	{
		ReadyBatch *node = pMNEntry->ready_batch_head;
		VectorBatch *batch;

		if (node != NULL)
		{
			pMNEntry->ready_batch_head = node->next;
			if (pMNEntry->ready_batch_head == NULL)
				pMNEntry->ready_batch_tail = NULL;
			batch = node->batch;
			pfree(node);
			return batch;
		}

		/*
		 * Tuple chunks on the FIFO mean the sender did not batch; leave
		 * them for the per-row path.
		 */
		if (pMNEntry->ready_tuples->p_first != NULL)
		{
			if (tuples_only != NULL)
				*tuples_only = true;
			return NULL;
		}

		if (!pMNEntry->moreNetWork)
			return NULL;

		processIncomingChunks(mlStates, transportStates, pMNEntry,
							  motNodeID, ANY_ROUTE);
	}
}

/*
 * Sends a token to all peer Motion Nodes, indicating that this motion
 * node has no more tuples to send out.
 */
void
SendEndOfStream(MotionLayerState *mlStates,
				ChunkTransportState *transportStates,
				int motNodeID)
{
	MotionNodeEntry *pMNEntry;

	/*
	 * Pull up the motion node entry with the node's details.  This includes
	 * details that affect sending, such as whether the motion node needs to
	 * include backup segment-dbs.
	 */
	pMNEntry = getMotionNodeEntry(mlStates, motNodeID);

	transportStates->SendEos(transportStates, motNodeID, s_eos_chunk_data);

	/*
	 * We increment our own "stream-ends received" count when we send our own,
	 * as well as when we receive one.
	 */
	pMNEntry->num_stream_ends_recvd++;

	/* We record EOS as if a tuple were sent. */
	statSendEOS(mlStates, pMNEntry);
}

/*
 * A row-wise consumer drains a vectorized stream through the tuple FIFO:
 * decompose the next queued batch into minimal tuples.  Batches live in
 * the motion layer context, the deformed tuples follow the usual FIFO
 * ownership (the consumer frees them).
 */
/*
 * Take ownership of the queued batch at the head of the batch queue:
 * the ReadyBatch node is unlinked and freed, the decoded batch moves
 * to the entry's pending slot for row-by-row vending.
 */
void
TakePendingBatch(MotionNodeEntry *pMNEntry)
{
	ReadyBatch *node = pMNEntry->ready_batch_head;

	if (node == NULL)
		return;
	pMNEntry->ready_batch_head = node->next;
	if (pMNEntry->ready_batch_head == NULL)
		pMNEntry->ready_batch_tail = NULL;
	pMNEntry->pending_batch = node->batch;
	pMNEntry->pending_row = 0;
	pfree(node);
}

/*
 * Form the pending batch's current row as the next tuple for a row-wise
 * consumer, advancing the vending cursor; destroy the batch when its
 * rows run out.  Values are read selection-aware and by-reference data
 * needs no copy: heap_form_minimal_tuple copies it into the tuple body,
 * and the batch outlives the call.
 */
MinimalTuple
VendPendingBatchTuple(MotionNodeEntry *pMNEntry)
{
	VectorBatch *batch = pMNEntry->pending_batch;
	TupleDesc	tupdesc = pMNEntry->tuple_desc;
	int			natts = tupdesc->natts;
	Datum	   *values = (Datum *) palloc(sizeof(Datum) * Max(natts, 1));
	bool	   *isnull = (bool *) palloc(sizeof(bool) * Max(natts, 1));
	MinimalTuple tup;
	int			col;
	int			row = VectorBatchSelectedRow(batch, pMNEntry->pending_row);

	for (col = 0; col < natts; col++)
	{
		isnull[col] = VectorBatchIsNull(batch, col, row);
		values[col] = isnull[col] ? 0 :
			VectorBatchGetDatum(batch, col, row);
	}
	tup = heap_form_minimal_tuple(tupdesc, values, isnull);
	pfree(values);
	pfree(isnull);

	pMNEntry->pending_row++;
	if (pMNEntry->pending_row >= batch->nselected)
	{
		VectorBatchDestroy(batch);
		pMNEntry->pending_batch = NULL;
		pMNEntry->pending_row = 0;
	}
	return tup;
}

/*
 * Vectorized distribution-key hashing.
 *
 * The row path evaluates every key expression per row through the generic
 * expression machinery and calls the type's hash function through fmgr
 * (evalHashKey in nodeMotion.c).  When every key expression is a plain
 * variable over the batch's columns, the route comes straight out of the
 * column data: the accumulator chain - rotate left one bit, xor the key's
 * hash, a null key only rotates - runs inline, and the hash functions of
 * the common fixed-width types and of text run as direct replicas of the
 * fmgr wrappers' bodies.  A key whose hash function is not in the small
 * table below falls back to the same fmgr call for that key, and a motion
 * with a legacy hash or a non-plain key expression keeps the row path.
 */

#define MVH_KERNEL_FALLBACK 0
#define MVH_KERNEL_INT2		1
#define MVH_KERNEL_INT4		2
#define MVH_KERNEL_INT8		3
#define MVH_KERNEL_CHAR		4
#define MVH_KERNEL_OID		5
#define MVH_KERNEL_ENUM		6
#define MVH_KERNEL_FLOAT4	7
#define MVH_KERNEL_FLOAT8	8
#define MVH_KERNEL_TEXT		9
#define MVH_KERNEL_BPCHAR	10

#define MVH_MAX_KEYS		16

static int
motion_vector_hash_kernel(Oid fnoid)
{
	switch (fnoid)
	{
		case F_HASHINT2:
			return MVH_KERNEL_INT2;
		case F_HASHINT4:
			return MVH_KERNEL_INT4;
		case F_HASHINT8:
			return MVH_KERNEL_INT8;
		case F_HASHCHAR:
			return MVH_KERNEL_CHAR;
		case F_HASHOID:
			return MVH_KERNEL_OID;
		case F_HASHENUM:
			return MVH_KERNEL_ENUM;
		case F_HASHFLOAT4:
			return MVH_KERNEL_FLOAT4;
		case F_HASHFLOAT8:
			return MVH_KERNEL_FLOAT8;
		case F_HASHTEXT:
			return MVH_KERNEL_TEXT;
		case F_HASHBPCHAR:
			return MVH_KERNEL_BPCHAR;
	}
	return MVH_KERNEL_FALLBACK;
}

/*
 * One key's hash over a batch column value when the key's hash function has
 * no inline kernel: the same fmgr call cdbhash() makes, on the batch
 * column's datum.
 */
static uint32
motion_vector_hash_fallback(CdbHash *cdbhash, int keyno, Datum datum)
{
	LOCAL_FCINFO(fcinfo, 1);
	uint32		hkey;

	InitFunctionCallInfoData(*fcinfo, &cdbhash->hashfuncs[keyno], 1,
							 DEFAULT_COLLATION_OID, /* have to specify collation for attribute of text or bpchar */
							 NULL, NULL);

	fcinfo->args[0].value = datum;
	fcinfo->args[0].isnull = false;

	hkey = DatumGetUInt32(FunctionCallInvoke(fcinfo));

	/* Check for null result, since caller is clearly not expecting one */
	if (fcinfo->isnull)
		elog(ERROR, "function %u returned NULL", fcinfo->flinfo->fn_oid);

	return hkey;
}

/*
 * One key's hash over a batch column value.  Each body is the fmgr
 * wrapper's computation copied exactly: the collation is always
 * DEFAULT_COLLATION_OID here (cdbhash pins it), which takes the
 * deterministic hash_any branch of hashtext and hashbpchar.
 */
static uint32
motion_vector_hash_value(int kern, Datum datum)
{
	switch (kern)
	{
		case MVH_KERNEL_INT2:
			return hash_uint32((int32) DatumGetInt16(datum));
		case MVH_KERNEL_INT4:
			return hash_uint32((uint32) DatumGetInt32(datum));
		case MVH_KERNEL_INT8:
			{
				int64		val = DatumGetInt64(datum);
				uint32		lohalf = (uint32) val;
				uint32		hihalf = (uint32) (val >> 32);

				lohalf ^= (val >= 0) ? hihalf : ~hihalf;
				return hash_uint32(lohalf);
			}
		case MVH_KERNEL_CHAR:
			return hash_uint32((int32) DatumGetChar(datum));
		case MVH_KERNEL_OID:
		case MVH_KERNEL_ENUM:
			return hash_uint32((uint32) DatumGetObjectId(datum));
		case MVH_KERNEL_FLOAT4:
			{
				float4		key = DatumGetFloat4(datum);
				float8		key8;

				/* this fork's hashfloat4 pins zero to a hash of 0 */
				if (key == (float4) 0)
					return 0;

				/* widen to float8, like hashfloat4, for cross-type hash */
				key8 = key;
				if (isnan(key8))
					key8 = get_float8_nan();
				return hash_any((unsigned char *) &key8, sizeof(key8));
			}
		case MVH_KERNEL_FLOAT8:
			{
				float8		key = DatumGetFloat8(datum);

				/* this fork's hashfloat8 pins zero to a hash of 0 */
				if (key == (float8) 0)
					return 0;

				if (isnan(key))
					key = get_float8_nan();
				return hash_any((unsigned char *) &key, sizeof(key));
			}
		case MVH_KERNEL_TEXT:
		case MVH_KERNEL_BPCHAR:
			{
				struct varlena *key = (struct varlena *)
					PG_DETOAST_DATUM_PACKED(datum);
				char	   *keydata = VARDATA_ANY(key);
				int			keylen = VARSIZE_ANY_EXHDR(key);

				if (kern == MVH_KERNEL_BPCHAR)
					while (keylen > 0 && keydata[keylen - 1] == ' ')
						keylen--;
				return hash_any((unsigned char *) keydata, keylen);
			}
	}

	/*
	 * MVH_KERNEL_FALLBACK never reaches here: the caller routes it through
	 * motion_vector_hash_fallback() before the switch.
	 */
	return MVH_KERNEL_FALLBACK;
}

/*
 * Resolve the motion's hash keys against the batch.  Returns true and
 * fills cols[] and kernels[] when every key expression is a plain (optionally
 * relabeled) variable over the batch's columns and the modern hash is in
 * force; the caller routes rows from the batch columns directly.
 */
static bool
motion_vector_hash_plan(MotionState *node, VectorBatch *batch,
						int *cols, int *kernels, int maxkeys, int *nkeys)
{
	Motion	   *motion = (Motion *) node->ps.plan;
	ListCell   *lc;
	int			i = 0;

	if (node->cdbhash == NULL || node->cdbhash->is_legacy_hash ||
		list_length(motion->hashExprs) == 0 ||
		list_length(motion->hashExprs) > maxkeys)
		return false;

	foreach(lc, motion->hashExprs)
	{
		Node	   *expr = (Node *) lfirst(lc);

		while (expr != NULL && IsA(expr, RelabelType))
			expr = (Node *) ((RelabelType *) expr)->arg;
		if (!IsA(expr, Var))
			return false;
		if (((Var *) expr)->varattno <= 0 ||
			((Var *) expr)->varattno > batch->ncols)
			return false;

		cols[i] = ((Var *) expr)->varattno - 1;
		kernels[i] = motion_vector_hash_kernel(node->cdbhash->hashfuncs[i].fn_oid);
		i++;
	}

	*nkeys = i;
	return true;
}

/*
 * Try to drive this motion's sender from the child's output batches
 * (vectorized executor regions).  Returns true when the whole input
 * was consumed this way; false when the child is not a batch-producing
 * region and the caller must fall back to the per-row loop.
 *
 * Unsorted gather, gather-single, hash-redistribute and broadcast motions
 * take the batch path; explicit motions stay per-row.
 */
bool
execMotionSenderBatch(MotionState *node)
{
	Motion	   *motion = (Motion *) node->ps.plan;
	PlanState  *outerNode = outerPlanState(node);
	VectorBatch *batch;
	MemoryContext tmpcxt;
	MemoryContext oldcxt;
	StringInfoData buf;
	TupleTableSlot *scratch = NULL;
	ExprContext *econtext = node->ps.ps_ExprContext;
	bool		designated = true;

	if ((motion->motionType != MOTIONTYPE_GATHER &&
		 motion->motionType != MOTIONTYPE_GATHER_SINGLE &&
		 motion->motionType != MOTIONTYPE_HASH &&
		 motion->motionType != MOTIONTYPE_BROADCAST) ||
		motion->sendSorted)
		return false;

	if (!VectorRegionPullOutputBatch(outerNode, &batch))
		return false;

	/*
	 * The motion's output must be the batch columns as-is (a prefix at
	 * most).  A shape the batch cannot cover (an output column with no
	 * batch column behind it, e.g. a void column from a nested-loop
	 * inner under entrydb execution) declines batch sending; the caller
	 * re-runs the motion row-wise.  The column counts are shape-constant,
	 * so the mismatch, if any, shows on the first batch, before anything
	 * is sent.
	 */
	if (batch != NULL &&
		ExecGetResultType((PlanState *) node)->natts > batch->ncols)
		return false;

	if (motion->motionType == MOTIONTYPE_GATHER_SINGLE &&
		GpIdentity.segindex != (gp_session_id % node->numInputSegs))
		designated = false;		/* consume and drop, like the row path */

	if (motion->motionType == MOTIONTYPE_HASH)
		scratch = MakeSingleTupleTableSlot(ExecGetResultType(outerNode),
										   &TTSOpsVirtual);

	tmpcxt = AllocSetContextCreate(CurrentMemoryContext,
								   "Motion batch encode",
								   ALLOCSET_DEFAULT_MINSIZE,
								   ALLOCSET_DEFAULT_INITSIZE,
								   ALLOCSET_DEFAULT_MAXSIZE);
	initStringInfo(&buf);

	while (batch != NULL)
	{
		int			nrows = batch->nselected;
		int			outncols = ExecGetResultType((PlanState *) node)->natts;
		SendReturnCode sendRC = SEND_COMPLETE;

		/*
		 * Stop promptly on query cancel, like the row path's
		 * ExecProcNodeGPDB check; the caller still sends EoS.
		 */
		CHECK_FOR_INTERRUPTS();
		if (QueryFinishPending)
			break;

		/* the motion's output is the region's output: a column prefix */
		if (outncols > batch->ncols)
			elog(ERROR,
				 "motion batch encode: %d motion output columns exceed the batch's %d columns",
				 outncols, batch->ncols);

		MemoryContextReset(tmpcxt);
		oldcxt = MemoryContextSwitchTo(tmpcxt);
		resetStringInfo(&buf);

		if (motion->motionType == MOTIONTYPE_HASH)
		{
			/* partition the batch rows by hash route */
			int			nroutes = node->numHashSegments;
			int		   *counts;
			int		  **lists;
			int			row;
			int			i;
			int			vcols[MVH_MAX_KEYS];
			int			vkerns[MVH_MAX_KEYS];
			int			vnkeys = 0;
			bool		vhash;

			/*
			 * The record typmod cache is delivered per connection; each
			 * route must receive it before its first chunk, like the row
			 * path does per tuple.
			 */
			counts = (int *) palloc0(sizeof(int) * nroutes);
			lists = (int **) palloc0(sizeof(int *) * nroutes);
			for (i = 0; i < nroutes; i++)
				lists[i] = (int *) palloc(sizeof(int) * Max(nrows, 1));

			vhash = motion_vector_hash_plan(node, batch, vcols, vkerns,
											MVH_MAX_KEYS, &vnkeys);

			for (row = 0; row < nrows; row++)
			{
				int			r = VectorBatchSelectedRow(batch, row);
				uint32		hval;

				if (vhash)
				{
					/* the accumulator chain of cdbhashinit/cdbhash, inline */
					uint32		hashkey = 0;
					int			k;

					for (k = 0; k < vnkeys; k++)
					{
						int			col = vcols[k];

						hashkey = (hashkey << 1) | ((hashkey & 0x80000000u) ? 1 : 0);
						if (!VectorBatchIsNull(batch, col, r))
						{
							Datum		datum = VectorBatchGetDatum(batch, col, r);

							if (vkerns[k] == MVH_KERNEL_FALLBACK)
								hashkey ^= motion_vector_hash_fallback(node->cdbhash, k,
																	   datum);
							else
								hashkey ^= motion_vector_hash_value(vkerns[k], datum);
						}
					}
					node->cdbhash->hash = hashkey;
					hval = cdbhashreduce(node->cdbhash);
				}
				else
				{
					int			col;

					ExecClearTuple(scratch);
					for (col = 0; col < outncols; col++)
					{
						scratch->tts_values[col] = VectorBatchGetDatum(batch, col, r);
						scratch->tts_isnull[col] = VectorBatchIsNull(batch, col, r);
					}
					scratch->tts_nvalid = outncols;
					ExecStoreVirtualTuple(scratch);

					econtext->ecxt_outertuple = scratch;
					hval = evalHashKey(econtext, node->hashExprs, node->cdbhash);
				}

				Assert(hval < (uint32) nroutes);
				lists[hval][counts[hval]++] = r;
			}

			for (i = 0; i < nroutes; i++)
			{
				if (counts[i] == 0)
					continue;
				CheckAndSendRecordCache(node->ps.state->motionlayer_context,
										node->ps.state->interconnect_context,
										motion->motionID, (int16) i);
				resetStringInfo(&buf);
				VectorBatchEncodeRows(&buf, batch, outncols, lists[i], counts[i]);
				sendRC = SendBatchChunk(node->ps.state->motionlayer_context,
										node->ps.state->interconnect_context,
										motion->motionID,
										buf.data, buf.len, (int16) i);
				if (sendRC != SEND_COMPLETE)
					break;
			}
		}
		else if (designated)
		{
			/*
			 * Gather goes to route 0; broadcast fans out through the
			 * interconnect from the shared BROADCAST_SEGIDX marker, exactly
			 * like the row path's targetRoute.
			 */
			int16		route = motion->motionType == MOTIONTYPE_BROADCAST ?
				BROADCAST_SEGIDX : 0;

			CheckAndSendRecordCache(node->ps.state->motionlayer_context,
									node->ps.state->interconnect_context,
									motion->motionID, route);
			VectorBatchEncodeRows(&buf, batch, outncols, NULL, nrows);
			sendRC = SendBatchChunk(node->ps.state->motionlayer_context,
									node->ps.state->interconnect_context,
									motion->motionID,
									buf.data, buf.len, route);
		}

		MemoryContextSwitchTo(oldcxt);

		if (sendRC != SEND_COMPLETE)
		{
			node->stopRequested = true;
			ExecSquelchNode(outerNode);
			break;
		}
		/*
		 * Non-designated GATHER_SINGLE segments drop the batch without
		 * sending; count only what actually enters the motion layer, like
		 * the row path.
		 */
		if (designated || motion->motionType == MOTIONTYPE_HASH)
		{
			node->numTuplesFromChild += nrows;
			node->numTuplesToAMS += nrows;
		}

		if (!VectorRegionPullOutputBatch(outerNode, &batch))
			break;				/* cannot happen: pulled true once */
	}

	if (scratch != NULL)
		ExecDropSingleTupleTableSlot(scratch);
	MemoryContextDelete(tmpcxt);

	return true;
}
