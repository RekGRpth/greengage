/*-------------------------------------------------------------------------
 *
 * vectorHashJoinProbe.h
 *      Internals of the hash join row machine shared with the vector
 *      probe machine (vectorHashJoinProbe.c).
 *
 *-------------------------------------------------------------------------
 */
#ifndef VECTORHASHJOINPROBE_H
#define VECTORHASHJOINPROBE_H

#include "executor/hashjoin.h"
#include "executor/nodeHashjoin.h"

/*
 * States of the ExecHashJoin state machine
 */
#define HJ_BUILD_HASHTABLE		1
#define HJ_NEED_NEW_OUTER		2
#define HJ_SCAN_BUCKET			3
#define HJ_FILL_OUTER_TUPLE		4
#define HJ_FILL_INNER_TUPLES	5
#define HJ_NEED_NEW_BATCH		6

/* Returns true if doing null-fill on outer relation */
#define HJ_FILL_OUTER(hjstate)	((hjstate)->hj_NullInnerTupleSlot != NULL)
/* Returns true if doing null-fill on inner relation */
#define HJ_FILL_INNER(hjstate)	((hjstate)->hj_NullOuterTupleSlot != NULL)

/* Row-machine internals shared with vectorHashJoinProbe.c. */
extern TupleTableSlot *ExecHashJoinGetSavedTuple(HashJoinState *hjstate,
												 BufFile *file,
												 uint32 *hashvalue,
												 TupleTableSlot *tupleSlot);
extern bool ExecHashJoinNewBatch(HashJoinState *hjstate);
extern bool ExecHashJoinReloadHashTable(HashJoinState *hjstate);

#endif							/* VECTORHASHJOINPROBE_H */
