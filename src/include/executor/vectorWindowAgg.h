/*-------------------------------------------------------------------------
 *
 * vectorWindowAgg.h
 *	  Streaming vectorized WindowAgg for cumulative frames.
 *
 * The driver covers plan shapes where every window function is
 * row_number/rank/dense_rank or a plain aggregate whose frame is the
 * cumulative UNBOUNDED PRECEDING .. CURRENT ROW (explicit ROWS or the
 * default RANGE).  Such frames never re-scan: the ROWS frame contains
 * exactly the rows streamed so far, and the default RANGE frame is the
 * peer group — the transition state still advances row by row, only the
 * emitted aggregate value must wait for the peer group to close.  Input
 * arrives sorted by PARTITION BY + ORDER BY from the region's native
 * batch sort, so peer and partition boundaries are detected by comparing
 * the key columns of consecutive rows.
 *
 *-------------------------------------------------------------------------
 */
#ifndef VECTORWINDOWAGG_H
#define VECTORWINDOWAGG_H

#include "executor/executor.h"

struct VectorBatch;
typedef struct VectorWindowAggState VectorWindowAggState;

/*
 * Plan-time eligibility: a reason the WindowAgg root must stay row-wise,
 * or NULL when the streaming driver covers the shape.  Checks the frame
 * options, the window functions and their argument expressions against
 * the leaf the region's native sort feeds from (the child targetlist the
 * WindowAgg's keys and pass-through columns refer to).
 */
extern const char *VectorWindowAggPlanDeclineReason(WindowAgg *node);

/*
 * Build the driver around an initialized (but never executed) row
 * WindowAggState.  attnos maps the sort's output targetlist position
 * (1-based TLE index) to an input batch column: the same map drives the
 * VectorSortNextBatch refills of input, whose schema the driver reads
 * through it.
 */
extern VectorWindowAggState *
VectorWindowAggCreate(MemoryContext parent, WindowAggState *wstate,
					  SortState *sort, struct VectorBatch *input,
					  const int *attnos);
/* The region drained its leaf into the sort: skip the shell's leftover
 * rows (they are already in the sort). */
extern void VectorWindowAggDrained(VectorWindowAggState *state);
extern void VectorWindowAggDestroy(VectorWindowAggState *state);
/* Rescan: forget partitions, peer groups and pending rows. */
extern void VectorWindowAggReset(VectorWindowAggState *state);
extern VectorBatch *VectorWindowAggOutputBatch(VectorWindowAggState *state);
/*
 * Fill the output batch from the sorted input, pulling input batches
 * from the region's sort as needed.  False = input exhausted and every
 * row emitted.
 */
extern bool VectorWindowAggNextBatch(VectorWindowAggState *state);

#endif							/* VECTORWINDOWAGG_H */
