/*-------------------------------------------------------------------------
 *
 * vectorAgg.h
 *	  Batch input processing for PostgreSQL aggregate nodes.
 *
 *-------------------------------------------------------------------------
 */
#ifndef VECTORAGG_H
#define VECTORAGG_H

#include "executor/nodeAgg.h"
#include "executor/vectorBatch.h"

typedef struct VectorAggState VectorAggState;

extern bool VectorAggPlanIsSupported(Agg *agg);
extern bool VectorAggWideGroupKeys(Agg *agg);
extern bool VectorAggFastTableActive(VectorAggState *state);
extern bool VectorAggPackedI32IsSupported(AggState *agg);
extern VectorAggState *VectorAggCreate(MemoryContext parent, AggState *agg,
									   VectorBatch *batch);
extern void VectorAggDestroy(VectorAggState *state);
extern void VectorAggProcessBatch(VectorAggState *state, VectorBatch *batch);
extern TupleTableSlot *VectorAggProcessBatchSorted(VectorAggState *state,
												 VectorBatch *batch, int *position);
extern void VectorAggFinish(VectorAggState *state);
extern bool VectorAggInputDone(VectorAggState *state);
extern TupleTableSlot *VectorAggNext(VectorAggState *state);
extern void VectorAggReset(VectorAggState *state);

/* nodeAgg.c helpers sharing its transition and finalization machinery. */
extern void VectorAggAdvanceTransition(AggState *aggstate,
									   AggStatePerGroup pergroup, int transno,
									   Datum *values, bool *isnull);
extern void VectorAggInitializeEntry(AggState *aggstate,
									 TupleHashEntry entry);
extern void VectorAggInitPergroup(AggState *aggstate, AggStatePerGroup pergroup);
extern void VectorAggEnterSpillMode(AggState *aggstate);
extern void VectorAggInitializePlain(AggState *aggstate);
extern void VectorAggInitializeSet(AggState *aggstate, int numReset);
extern void VectorAggSelectSet(AggState *aggstate, int currentSet);
extern void VectorAggSelectHashSet(AggState *aggstate, int currentSet);
extern void VectorAggSpillTupleSet(AggState *aggstate, TupleTableSlot *slot,
									   uint32 hash, int setno);
extern void VectorAggSpillTuple(AggState *aggstate, TupleTableSlot *slot,
								uint32 hash);
extern void VectorAggFinishInput(AggState *aggstate);
extern TupleTableSlot *VectorAggRetrievePlain(AggState *aggstate);
extern TupleTableSlot *VectorAggRetrieveGroup(AggState *aggstate, int currentSet);
extern bool VectorAggSameGroup(AggState *aggstate, TupleTableSlot *slot,
							   int numCols);
extern TupleTableSlot *VectorAggRetrieveHashed(AggState *aggstate);
extern TupleTableSlot *VectorAggRetrieveHashedEntry(AggState *aggstate,
													AggStatePerGroup pergroup);
extern TupleTableSlot *VectorAggRetrievePlainSet(AggState *aggstate,
															  int phaseidx, int phaseset,
															  int setno);

#endif							/* VECTORAGG_H */
