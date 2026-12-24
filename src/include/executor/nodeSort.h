/*-------------------------------------------------------------------------
 *
 * nodeSort.h
 *
 *
 *
 * Portions Copyright (c) 1996-2019, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * src/include/executor/nodeSort.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef NODESORT_H
#define NODESORT_H

#include "access/parallel.h"
#include "nodes/execnodes.h"

extern SortState *ExecInitSort(Sort *node, EState *estate, int eflags);
extern void ExecEndSort(SortState *node);
extern void ExecSortMarkPos(SortState *node);
extern void ExecSortRestrPos(SortState *node);
extern void ExecReScanSort(SortState *node);
extern void ExecSquelchSort(SortState *node);

/* parallel instrumentation support */
extern void ExecSortEstimate(SortState *node, ParallelContext *pcxt);
extern void ExecSortInitializeDSM(SortState *node, ParallelContext *pcxt);
extern void ExecSortInitializeWorker(SortState *node, ParallelWorkerContext *pwcxt);
extern void ExecSortRetrieveInstrumentation(SortState *node);

/* Batch input support for vector regions (the machinery lives in
 * vectorSort.c). */
struct VectorBatch;
extern void ExecEagerFreeSort(SortState *node);
extern bool VectorSortPlanIsSupported(Sort *sort);
extern void VectorSortPutTuple(SortState *node, TupleTableSlot *slot);
extern void VectorSortPutBatch(SortState *node, const struct VectorBatch *batch,
							   const int *input_attnos);
extern void VectorSortFinish(SortState *node);
extern TupleTableSlot *VectorSortNext(SortState *node);
extern bool VectorSortNextBatch(SortState *node, struct VectorBatch *batch,
								const int *output_attnos);
extern void VectorSortReset(SortState *node);
extern void VectorSortMarkPos(SortState *node);
extern void VectorSortRestrPos(SortState *node);
extern void VectorSortDestroy(SortState *node);
extern TupleTableSlot *VectorSortExec(PlanState *pstate);

#endif							/* NODESORT_H */
