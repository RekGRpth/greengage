/*-------------------------------------------------------------------------
 *
 * motionVectorInternal.h
 *      Internals of the motion layer shared with the vector batch paths
 *      (motionVector.c).
 *
 *-------------------------------------------------------------------------
 */
#ifndef MOTIONVECTORINTERNAL_H
#define MOTIONVECTORINTERNAL_H

#include "cdb/cdbmotion.h"
#include "cdb/cdbinterconnect.h"

extern MotionNodeEntry *getMotionNodeEntry(MotionLayerState *mlStates,
										   int16 motNodeID);
extern MinimalTuple VendPendingBatchTuple(MotionNodeEntry *pMNEntry);
extern void TakePendingBatch(MotionNodeEntry *pMNEntry);
extern void reconstructBatch(MotionLayerState *mlStates,
							 MotionNodeEntry *pMNEntry,
							 ChunkSorterEntry *pCSEntry);
extern void statSendEOS(MotionLayerState *mlStates, MotionNodeEntry *pMNEntry);
extern void processIncomingChunks(MotionLayerState *mlStates,
								  ChunkTransportState *transportStates,
								  MotionNodeEntry *pMNEntry, int16 motNodeID,
								  int16 srcRoute);
extern uint8 s_eos_buffer[sizeof(TupleChunkListItemData) + 8];
extern TupleChunkListItem s_eos_chunk_data;

#endif							/* MOTIONVECTORINTERNAL_H */
