/*-------------------------------------------------------------------------
 *
 * nodeAggInternal.h
 *      Internals of nodeAgg.c shared with the vector aggregate driver
 *      (vectorAgg.c).
 *
 *-------------------------------------------------------------------------
 */
#ifndef NODEAGGINTERNAL_H
#define NODEAGGINTERNAL_H

#include "executor/nodeAgg.h"
#include "lib/hyperloglog.h"
#include "utils/logtape.h"

typedef struct HashTapeInfo
{
	LogicalTapeSet	*tapeset;
	int				 ntapes;
	int				*freetapes;
	int				 nfreetapes;
	int				 freetapes_alloc;
} HashTapeInfo;

/*
 * Represents partitioned spill data for a single hashtable. Contains the
 * necessary information to route tuples to the correct partition, and to
 * transform the spilled data into new batches.
 *
 * The high bits are used for partition selection (when recursing, we ignore
 * the bits that have already been used for partition selection at an earlier
 * level).
 */
typedef struct HashAggSpill
{
	LogicalTapeSet *tapeset;	/* borrowed reference to tape set */
	int			npartitions;	/* number of partitions */
	int		   *partitions;		/* spill partition tape numbers */
	int64	   *ntuples;		/* number of tuples in each partition */
	uint32		mask;			/* mask to find partition from hash value */
	int			shift;			/* after masking, shift by this amount */
	hyperLogLogState *hll_card;	/* cardinality estimate for contents */
} HashAggSpill;

extern void advance_transition_function(AggState *aggstate, AggStatePerTrans pertrans, AggStatePerGroup pergroupstate);
extern void finalize_aggregates(AggState *aggstate, AggStatePerAgg peraggs, AggStatePerGroup pergroup);
extern void hash_agg_enter_spill_mode(AggState *aggstate);
extern void hashagg_finish_initial_spills(AggState *aggstate);
extern void hashagg_spill_init(AggState *aggstate, HashAggSpill *spill, HashTapeInfo *tapeinfo, int used_bits, double input_groups, double hashentrysize);
extern Size hashagg_spill_tuple(AggState *aggstate, HashAggSpill *spill, TupleTableSlot *inputslot, uint32 hash);
extern void initialize_aggregates(AggState *aggstate, AggStatePerGroup *pergroups, int numReset);
extern void initialize_hash_entry(AggState *aggstate, TupleHashTable hashtable, TupleHashEntry entry);
extern void initialize_aggregate(AggState *aggstate, AggStatePerTrans pertrans, AggStatePerGroup pergroupstate);
extern void prepare_projection_slot(AggState *aggstate, TupleTableSlot *slot, int currentSet);
extern void select_current_set(AggState *aggstate, int setno, bool is_hash);
extern TupleTableSlot * agg_retrieve_hash_table(AggState *aggstate);
extern TupleTableSlot * agg_retrieve_hash_table_in_memory(AggState *aggstate);
extern TupleTableSlot * project_aggregates(AggState *aggstate);

#endif				/* NODEAGGINTERNAL_H */
