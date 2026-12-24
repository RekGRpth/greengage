/*-------------------------------------------------------------------------
 *
 * vectorHashJoinProbe.c
 *      The vector hash join probe state machine.
 *
 * An adapted copy of the ExecHashJoin row machine that takes its outer
 * rows from vector batches; lives here so that nodeHashjoin.c, an
 * inherited PostgreSQL file, keeps only its own machinery.  The row
 * machine internals this file uses are declared in
 * executor/vectorHashJoinProbe.h.
 *
 * IDENTIFICATION
 *      src/backend/executor/vectorHashJoinProbe.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "executor/executor.h"
#include "executor/hashjoin.h"
#include "executor/nodeHash.h"
#include "executor/nodeHashjoin.h"
#include "executor/vectorHashJoin.h"
#include "executor/vectorHashJoinProbe.h"
#include "miscadmin.h"
#include "utils/faultinjector.h"

static TupleTableSlot *
VectorHashJoinProbeEof(HashJoinState *node, TupleTableSlot *outer, bool outer_eof)
{
	HashState  *hashNode = castNode(HashState, innerPlanState(node));
	ExprState  *joinqual = node->js.joinqual;
	ExprState  *otherqual = node->js.ps.qual;
	ExprContext *econtext = node->js.ps.ps_ExprContext;
	HashJoinTable hashtable = node->hj_HashTable;
	uint32		hashvalue = 0;

	/*
	 * LASJ NOTIN with a null inner key: the join result is empty (the
	 * standard executor makes the same call right after the build).
	 */
	if (node->js.jointype == JOIN_LASJ_NOTIN && hashNode->hs_hashkeys_null)
	{
		node->hj_JoinState = HJ_NEED_NEW_OUTER;
		return NULL;
	}

	if (hashtable->curbatch == -1 && !hashtable->first_pass)
	{
		hashtable->curbatch = 0;
		if (!ExecHashJoinReloadHashTable(node))
			return NULL;
	}

	if (outer != NULL)
	{
		int			batchno;
		bool		hashkeys_null = false;
		bool		keep_nulls = HJ_FILL_OUTER(node) || node->hj_nonequijoin ||
			node->js.jointype == JOIN_LASJ_NOTIN;

		econtext->ecxt_outertuple = outer;
		if (!ExecHashGetHashValue(hashNode, hashtable, econtext,
								  node->hj_OuterHashKeys, true, keep_nulls,
								  &hashvalue, &hashkeys_null))
			return NULL;

		/*
		 * OPT-3325: a null probe key drops the row when the table is not
		 * empty; an empty table falls through to the unmatched-row fill.
		 */
		if (hashkeys_null && node->js.jointype == JOIN_LASJ_NOTIN &&
			!node->hj_InnerEmpty)
		{
			node->hj_JoinState = HJ_NEED_NEW_OUTER;
			return NULL;
		}

		node->hj_OuterNotEmpty = true;
		node->hj_MatchedOuter = false;
		node->hj_CurHashValue = hashvalue;
		ExecHashGetBucketAndBatch(hashtable, hashvalue,
								  &node->hj_CurBucketNo, &batchno);
		node->hj_CurSkewBucketNo = ExecHashGetSkewBucket(hashtable, hashvalue);
		node->hj_CurTuple = NULL;
		if (batchno != hashtable->curbatch &&
			node->hj_CurSkewBucketNo == INVALID_SKEW_BUCKET_NO)
		{
			bool		shouldFree;
			MinimalTuple mintuple = ExecFetchSlotMinimalTuple(outer, &shouldFree);

			ExecHashJoinSaveTuple(&node->js.ps, mintuple, hashvalue,
								  hashtable, &hashtable->outerBatchFile[batchno],
								  hashtable->bfCxt);
			if (shouldFree)
				pfree(mintuple);
			node->hj_JoinState = HJ_NEED_NEW_OUTER;
			return NULL;
		}
		node->hj_JoinState = HJ_SCAN_BUCKET;
	}

	for (;;)
	{
		CHECK_FOR_INTERRUPTS();
		switch (node->hj_JoinState)
		{
			case HJ_SCAN_BUCKET:
				if (!ExecScanHashBucket(hashNode, node, econtext))
				{
					node->hj_JoinState = HJ_FILL_OUTER_TUPLE;
					continue;
				}
				if (joinqual == NULL || ExecQual(joinqual, econtext))
				{
					node->hj_MatchedOuter = true;
					HeapTupleHeaderSetMatch(HJTUPLE_MINTUPLE(node->hj_CurTuple));
					if (node->js.jointype == JOIN_ANTI ||
						node->js.jointype == JOIN_LASJ_NOTIN)
					{
						node->hj_JoinState = HJ_NEED_NEW_OUTER;
						continue;
					}
					if (node->js.single_match)
						node->hj_JoinState = HJ_NEED_NEW_OUTER;
					if (otherqual == NULL || ExecQual(otherqual, econtext))
						return ExecProject(node->js.ps.ps_ProjInfo);
					InstrCountFiltered2(node, 1);
				}
				else
					InstrCountFiltered1(node, 1);
				break;

			case HJ_FILL_OUTER_TUPLE:
				node->hj_JoinState = HJ_NEED_NEW_OUTER;
				if (!node->hj_MatchedOuter && HJ_FILL_OUTER(node))
				{
					econtext->ecxt_innertuple = node->hj_NullInnerTupleSlot;
					if (otherqual == NULL || ExecQual(otherqual, econtext))
						return ExecProject(node->js.ps.ps_ProjInfo);
					InstrCountFiltered2(node, 1);
				}
				break;

			case HJ_FILL_INNER_TUPLES:
				if (!ExecScanHashTableForUnmatched(node, econtext))
				{
					node->hj_JoinState = HJ_NEED_NEW_BATCH;
					continue;
				}
				econtext->ecxt_outertuple = node->hj_NullOuterTupleSlot;
				if (otherqual == NULL || ExecQual(otherqual, econtext))
					return ExecProject(node->js.ps.ps_ProjInfo);
				InstrCountFiltered2(node, 1);
				break;

			case HJ_NEED_NEW_OUTER:
				/*
				 * The outer plan is exhausted once outer_eof is set, but the
				 * current batch's postponed outer tuples still need probing
				 * before the batch file is closed by ExecHashJoinNewBatch.
				 */
				if (outer_eof && hashtable->curbatch > 0 &&
					hashtable->outerBatchFile[hashtable->curbatch] != NULL)
				{
					outer = ExecHashJoinGetSavedTuple(node,
											 hashtable->outerBatchFile[hashtable->curbatch],
													  &hashvalue,
													  node->hj_OuterTupleSlot);
					if (outer != NULL)
					{
						int			batchno;

						econtext->ecxt_outertuple = outer;
						node->hj_OuterNotEmpty = true;
						node->hj_MatchedOuter = false;
						node->hj_CurHashValue = hashvalue;
						ExecHashGetBucketAndBatch(hashtable, hashvalue,
												  &node->hj_CurBucketNo, &batchno);
						node->hj_CurSkewBucketNo =
							ExecHashGetSkewBucket(hashtable, hashvalue);
						node->hj_CurTuple = NULL;
						if (batchno == hashtable->curbatch ||
							node->hj_CurSkewBucketNo != INVALID_SKEW_BUCKET_NO)
						{
							node->hj_JoinState = HJ_SCAN_BUCKET;
							continue;
						}

						/*
						 * nbatch grew since this tuple was saved: postpone
						 * it again and read the next one.
						 */
						{
							bool	shouldFree;
							MinimalTuple mintuple =
								ExecFetchSlotMinimalTuple(outer, &shouldFree);

							ExecHashJoinSaveTuple(&node->js.ps, mintuple, hashvalue,
												  hashtable,
												  &hashtable->outerBatchFile[batchno],
												  hashtable->bfCxt);
							if (shouldFree)
								pfree(mintuple);
						}
						continue;
					}
				}
				if (outer_eof && HJ_FILL_INNER(node))
				{
					ExecPrepHashTableForUnmatched(node);
					node->hj_JoinState = HJ_FILL_INNER_TUPLES;
					continue;
				}
				if (outer_eof)
				{
					node->hj_JoinState = HJ_NEED_NEW_BATCH;
					continue;
				}
				return NULL;

			case HJ_NEED_NEW_BATCH:
				if (!ExecHashJoinNewBatch(node))
					return NULL;
				node->hj_JoinState = HJ_NEED_NEW_OUTER;
				break;

			default:
				elog(ERROR, "vectorized hash join reached an invalid state");
		}
	}
}

TupleTableSlot *
VectorHashJoinProbe(HashJoinState *node, TupleTableSlot *outer)
{
	return VectorHashJoinProbeEof(node, outer, false);
}

TupleTableSlot *
VectorHashJoinProbeFinal(HashJoinState *node)
{
	return VectorHashJoinProbeEof(node, NULL, true);
}

bool
VectorHashJoinNeedsNewOuter(HashJoinState *node)
{
	return node->hj_JoinState == HJ_NEED_NEW_OUTER;
}

/*
 * Drive the hash table to the next spill batch: closes the previous
 * batch's files, reloads the inner side, and skips batches empty on both
 * sides.  The vector spill probe calls this between partition reads.
 */
bool
VectorHashJoinNewBatch(HashJoinState *node)
{
	return ExecHashJoinNewBatch(node);
}
