/*-------------------------------------------------------------------------
 *
 * copy_vector_internal.h
 *      Declarations shared between copy.c and the vectorized COPY TO
 *      path (copy_vector.c).
 *
 *-------------------------------------------------------------------------
 */
#ifndef COPYVECTORINTERNAL_H
#define COPYVECTORINTERNAL_H

#include "commands/copy.h"

/*
 * Per-column formatter dispatch for the vectorized COPY TO path (see
 * CopyToBatchGate).  Columns without a fast kernel stay on the regular
 * output-function path; the output is byte-identical either way.
 */
typedef enum CopyBatchColumnKind
{
	COPY_BATCH_FMGR,			/* generic output function call */
	COPY_BATCH_INT2,
	COPY_BATCH_INT4,
	COPY_BATCH_INT8,
	COPY_BATCH_BOOL,
	COPY_BATCH_DATE,			/* ISO DateStyle only */
	COPY_BATCH_NUMERIC,
	COPY_BATCH_TEXT				/* text/bpchar/varchar raw bytes */
} CopyBatchColumnKind;

/*
 * Per-column input dispatch for the vectorized COPY FROM fast parse path
 * (stored as ints in CopyStateData.fast_kinds to keep copy.h lean).
 */
typedef enum CopyFastKind
{
	COPY_FAST_FMGR,				/* regular input function on a C string */
	COPY_FAST_INT2,
	COPY_FAST_INT4,
	COPY_FAST_INT8,
	COPY_FAST_BOOL,
	COPY_FAST_DATE,				/* canonical YYYY-MM-DD only */
	COPY_FAST_NUMERIC,			/* plain integer text only */
	COPY_FAST_TEXT				/* raw bytes into a varlena */
} CopyFastKind;

/* Low-level send helpers defined in copy.c, used by copy_vector.c. */
extern void CopySendData(CopyState cstate, const void *databuf, int datasize);
extern void CopySendString(CopyState cstate, const char *str);
extern void CopySendChar(CopyState cstate, char c);
extern void CopySendEndOfRow(CopyState cstate);
extern void close_program_pipes(CopyState cstate, bool ifThrow);

/* The vectorized COPY TO machinery (copy_vector.c). */
struct VectorBatch;
extern bool CopyToBatchGate(CopyState cstate, Relation rel);
extern CopyBatchColumnKind *CopyToBatchAssignKinds(CopyState cstate,
												   TupleDesc tupDesc);
extern void CopyFlushBatch(CopyState cstate);
extern void CopyBatchOneRowTo(CopyState cstate, struct VectorBatch *batch,
							  int row, CopyBatchColumnKind *kinds);

#endif							/* COPYVECTORINTERNAL_H */
