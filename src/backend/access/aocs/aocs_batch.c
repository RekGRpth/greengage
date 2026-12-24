/*-------------------------------------------------------------------------
 *
 * aocs_batch.c
 *      Column-batch reads for append-optimized columnar scans.
 *
 * The batch fill machinery lives here so that aocsam.c, an inherited
 * append-optimized access method file, keeps only its call sites.
 * The public entry point is declared in cdb/cdbaocsam.h.
 *
 * IDENTIFICATION
 *      src/backend/access/aocs/aocs_batch.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "common/relpath.h"
#include "access/aocssegfiles.h"
#include "access/aomd.h"
#include "access/appendonlytid.h"
#include "access/appendonly_visimap.h"
#include "access/appendonly_visimap_entry.h"
#include "access/appendonlywriter.h"
#include "access/heapam.h"
#include "cdb/cdbaocsam.h"
#include "cdb/cdbappendonlyam.h"
#include "cdb/cdbappendonlyblockdirectory.h"
#include "cdb/cdbappendonlystorageread.h"
#include "cdb/cdbvars.h"
#include "executor/executor.h"
#include "executor/vectorBatch.h"
#include "miscadmin.h"
#include "utils/faultinjector.h"
#include "pgstat.h"
#include "storage/bufmgr.h"
#include "utils/relcache.h"
#include "utils/rel.h"

/*
 * Fill a column batch directly from the projected datum streams.  The row
 * loop follows aocs_getnext(), including missing attributes and visimap
 * checks.  By-reference values are copied only for visible rows, since the
 * stream's block buffers are reused while the batch is being filled.
 */

/*
 * Whether any projected column of this scan is missing in some row, so its
 * datumstream does not advance in step with the others during a scan.
 */
static bool
aocs_any_proj_att_missing(AOCSScanDesc scan)
{
	AttrNumber  attno;
	int			segfile;

	for (int i = 0; i < scan->columnScanInfo.num_proj_atts; i++)
	{
		attno = scan->columnScanInfo.proj_atts[i];
		for (segfile = 0; segfile < MAX_AOREL_CONCURRENCY; segfile++)
		{
			if (scan->columnScanInfo.attnum_to_rownum[attno * MAX_AOREL_CONCURRENCY + segfile] > 0)
				return true;
		}
	}
	return false;
}

/*
 * Whether the next advance on this column would have to read a new
 * block.  An uncompressed block lands in the single reused read
 * buffer, so ending the batch there keeps every by-ref value in it
 * pointing into a live block buffer.
 */
static bool
aocs_column_block_exhausted(DatumStreamRead *ds)
{
	return (int64) ds->blockRead.nth + 1 >= ds->blockRead.logical_row_count;
}

/*
 * Whether a by-ref value lives in the per-value upgrade buffer, which can be
 * reused before the batch is consumed.  large_object_buffer instead holds the
 * whole current compressed block (or one large-object block), so its values
 * remain valid until the block-boundary batch has been consumed.
 */
static bool
aocs_datum_in_transient_buffer(DatumStreamRead *ds, Datum value)
{
	uint8	   *p = (uint8 *) DatumGetPointer(value);
	uint8	   *up = (uint8 *) ds->datum_upgrade_buffer;

	return up && p >= up && p < up + ds->datum_upgrade_buffer_size;
}

/*
 * Visibility check that skips the per-row entry seek.  Visimap entries cover
 * one aligned APPENDONLY_VISIMAP_MAX_RANGE row-number range of one segment,
 * and AppendOnlyVisimap_IsVisible leaves the scan's entry positioned over the
 * tuple it was last called with.  Remember that aligned range and, while the
 * next tuple stays inside it, test the entry's bitmap directly; the bitmap is
 * still read per row, so visibility answers are unchanged.
 */
static inline bool
aocs_visimap_visible(AppendOnlyVisimap *visiMap, AOTupleId *aoTupleId,
					 int32 *visSegno, int64 *visFirst)
{
	int32		segno = AOTupleIdGet_segmentFileNum(aoTupleId);
	int64		rowNum = (int64) AOTupleIdGet_rowNum(aoTupleId);

	if (segno == *visSegno &&
		rowNum >= *visFirst &&
		rowNum < *visFirst + APPENDONLY_VISIMAP_MAX_RANGE)
		return AppendOnlyVisimapEntry_IsVisible(&visiMap->visimapEntry,
												aoTupleId);

	if (!AppendOnlyVisimap_IsVisible(visiMap, aoTupleId))
		return false;

	/* The entry now covers aoTupleId; remember its aligned range. */
	*visSegno = segno;
	*visFirst = rowNum - (rowNum % APPENDONLY_VISIMAP_MAX_RANGE);
	return true;
}

/*
 * Fill n rows of one column directly from a dense-format block, advancing the
 * DatumStreamBlockRead state exactly as n calls to datumstreamread_advance
 * would: RLE runs re-emit the frozen item value, nulls consume a null-bitmap
 * bit only, and delta blocks keep the running delta value.  The caller has
 * checked that n rows remain in the block.
 */
static void
aocs_bulk_fill_dense(DatumStreamBlockRead *dsr, VectorColumn *column,
					 DatumStreamRead *ds, VectorBatch *batch, int attno,
					 int start, int n)
{
	bool		is_rle = dsr->rle_block_was_compressed;
	bool		is_delta = dsr->delta_block_was_compressed;
	int			datumlen = dsr->typeInfo.datumlen;
	int			row;

	for (row = 0; row < n; row++)
	{
		int			idx = start + row;
		Datum		value = 0;
		bool		isnull = false;

		dsr->nth++;

		if (is_rle && dsr->rle_in_repeated_item)
		{
			/* Repeated row: the item's value and null state are frozen. */
			dsr->rle_repeated_item_count--;
			dsr->rle_total_repeat_items_read++;
			if (dsr->rle_repeated_item_count <= 0)
				dsr->rle_in_repeated_item = false;
			/* The run value was stored by the run's first row below. */
			value = dsr->delta_datum_p;	/* valid for byval; see below */
			if (!dsr->delta_item && datumlen != -1)
			{
				/* Re-read the frozen physical item for byval columns. */
				switch (datumlen)
				{
					case 1:
						value = *(uint8 *) dsr->datump;
						break;
					case 2:
						value = *(uint16 *) dsr->datump;
						break;
					case 4:
						value = *(uint32 *) dsr->datump;
						break;
					default:
						value = *(Datum *) dsr->datump;
						break;
				}
			}
			else if (!dsr->delta_item && datumlen == -1)
				value = PointerGetDatum(dsr->datump);
			/* delta_item keeps delta_datum_p as the value. */
		}
		else
		{
			bool		consume_item = true;

			if (dsr->has_null)
			{
				DatumStreamBitMapRead_Next(&dsr->null_bitmap);
				if (DatumStreamBitMapRead_CurrentIsOn(&dsr->null_bitmap))
				{
					isnull = true;
					consume_item = false;
					/* Nulls never join an RLE run. */
				}
			}

			if (consume_item && is_rle)
			{
				DatumStreamBitMapRead_Next(&dsr->rle_compress_bitmap);
				if (DatumStreamBitMapRead_CurrentIsOn(&dsr->rle_compress_bitmap))
				{
					int32		repeatCount;
					int32		byteLen;

					dsr->rle_repeatcounts_index++;
					dsr->rle_total_repeat_items_read++;
					repeatCount = DatumStreamInt32Compress_Decode(
						dsr->rle_repeatcountsp, &byteLen);
					dsr->rle_repeatcountsp += byteLen;
					dsr->rle_repeated_item_count = repeatCount;
					dsr->rle_in_repeated_item = true;
				}
			}

			if (consume_item)
			{
				/* Consume one physical item and load its value. */
				uint8	   *itemp;

				if (dsr->physical_datum_index == -1)
					itemp = dsr->datump;
				else
					itemp = dsr->datump + (datumlen == -1 ? 0 : datumlen);

				if (datumlen == -1)
				{
					itemp = dsr->datump;
					if (dsr->physical_datum_index >= 0)
					{
						struct varlena *v = (struct varlena *) dsr->datump;

						itemp = dsr->datump + VARSIZE_ANY(v);
						if (*itemp == 0)
							itemp = (uint8 *) att_align_nominal(itemp,
														dsr->typeInfo.align);
					}
					value = PointerGetDatum(itemp);
					if (aocs_datum_in_transient_buffer(ds, value))
						value = VectorBatchCopyDatum(batch, attno, value,
													 false);
				}
				else if (is_delta)
				{
					DatumStreamBitMapRead_Next(&dsr->delta_bitmap);
					if (DatumStreamBitMapRead_CurrentIsOn(&dsr->delta_bitmap))
					{
						int64		delta;
						bool		sign;
						int32		byteLen;

						dsr->delta_item = true;
						delta = DatumStreamInt32CompressReserved3_Decode(
							dsr->delta_deltasp, &byteLen, &sign);
						dsr->delta_deltasp += byteLen;
						if (datumlen == 4)
						{
							if (sign)
								*(uint32 *) &dsr->delta_datum_p +=
									(uint32) delta;
							else
								*(uint32 *) &dsr->delta_datum_p -=
									(uint32) delta;
						}
						else
						{
							if (sign)
								dsr->delta_datum_p += delta;
							else
								dsr->delta_datum_p -= delta;
						}
					}
					else
					{
						dsr->delta_item = false;
						memcpy(&dsr->delta_datum_p, itemp, datumlen);
					}
					value = dsr->delta_datum_p;
				}
				else
				{
					switch (datumlen)
					{
						case 1:
							value = *(uint8 *) itemp;
							break;
						case 2:
							value = *(uint16 *) itemp;
							break;
						case 4:
							value = *(uint32 *) itemp;
							break;
						default:
							value = *(Datum *) itemp;
							break;
					}
				}

				/*
				 * Delta items live in the delta stream, not the datum
				 * area: only non-delta items advance the datum pointer.
				 */
				if (!(is_delta && dsr->delta_item))
				{
					dsr->physical_datum_index++;
					if (dsr->physical_datum_index > 0)
						dsr->datump = itemp;
				}
			}
		}

		VectorColumnSetDatum(column, idx, value, isnull);
	}
}

/*
 * Bulk-fill the batch straight out of the current AOCS blocks.  Applies to
 * original-format blocks with no missing-column streams: pass-by-value
 * columns are copied in tight loops, varlena columns by walking their packed
 * items in place, instead of one advance/get pair per value.  The batch then
 * compacts away the rows the visibility map hides.  Returns false without
 * touching any state when the current position does not allow it.
 */
static bool
aocs_getnext_batch_bulk(AOCSScanDesc scan, VectorBatch *batch,
						AOCSFileSegInfo *curseginfo, bool isSnapshotAny,
						int *nrows, int32 *visSegno, int64 *visFirst)
{
	DatumStreamRead *anchor;
	int64		firstRowNum;
	int64		nthStart;
	int			n;
	int			i;
	int			row;
	int			dst;

	if (scan->batch_copies_byref)
		return false;

	n = batch->capacity - *nrows;
	for (i = 0; i < scan->columnScanInfo.num_proj_atts; i++)
	{
		AttrNumber	attno = scan->columnScanInfo.proj_atts[i];
		DatumStreamRead *ds = scan->columnScanInfo.ds[attno];
		DatumStreamBlockRead *dsr = &ds->blockRead;
		int			datumlen = dsr->typeInfo.datumlen;
		int			navail;

		if ((dsr->datumStreamVersion != DatumStreamVersion_Original &&
			 dsr->datumStreamVersion != DatumStreamVersion_Dense &&
			 dsr->datumStreamVersion != DatumStreamVersion_Dense_Enhanced) ||
			ds->largeObjectState != DatumStreamLargeObjectState_None ||
			datumlen == -2 ||
			/* fixed-length pass-by-reference types (timetz, interval,
			 * name) must come out as pointers; only the per-row path
			 * handles them, the inline reads below assume by-value */
			(datumlen > 0 && !dsr->typeInfo.byval) ||
			(dsr->delta_block_was_compressed &&
			 (datumlen != 4 && datumlen != 8)))
			return false;
		navail = dsr->logical_row_count - 1 - dsr->nth;
		if (navail <= 0)
			return false;		/* the per-row path switches the block */
		if (navail < n)
			n = navail;
	}

	anchor = scan->columnScanInfo.ds[scan->columnScanInfo.proj_atts[ANCHOR_COL_IN_PROJ]];
	firstRowNum = anchor->blockFirstRowNum;
	if (firstRowNum == InvalidAORowNum)
		return false;			/* row numbers unknown here */
	nthStart = anchor->blockRead.nth + 1;
	for (i = 0; i < scan->columnScanInfo.num_proj_atts; i++)
	{
		DatumStreamRead *ds = scan->columnScanInfo.ds[scan->columnScanInfo.proj_atts[i]];

		/*
		 * Blocks are packed per column, so their first row numbers differ;
		 * what must agree is the logical row every column is positioned at.
		 */
		if (ds->blockFirstRowNum != InvalidAORowNum)
			Assert(ds->blockFirstRowNum + ds->blockRead.nth ==
				   firstRowNum + nthStart - 1);
	}

	/*
	 * The fill below consumes the current block of every projected column;
	 * account a block exactly once, when the column is positioned at its
	 * start (a block spans several batches), like the per-row path does
	 * after a block switch.
	 */
	for (i = 0; i < scan->columnScanInfo.num_proj_atts; i++)
	{
		AttrNumber	attno = scan->columnScanInfo.proj_atts[i];

		if (scan->columnScanInfo.ds[attno]->blockRead.nth == 0)
		{
			AOCSScanDesc_UpdateTotalBytesRead(scan, attno);
			pgstat_count_buffer_read_ao(scan->rs_base.rs_rd,
										RelationGuessNumberOfBlocksFromSize(scan->totalBytesRead));
		}
	}

	for (i = 0; i < scan->columnScanInfo.num_proj_atts; i++)
	{
		AttrNumber	attno = scan->columnScanInfo.proj_atts[i];
		DatumStreamRead *ds = scan->columnScanInfo.ds[attno];
		DatumStreamBlockRead *dsr = &ds->blockRead;
		VectorColumn *column = &batch->columns[attno];
		int			datumlen = dsr->typeInfo.datumlen;
		uint8	   *src;
		int			phys = 0;

		if (dsr->datumStreamVersion != DatumStreamVersion_Original)
		{
			aocs_bulk_fill_dense(dsr, column, ds, batch, attno, *nrows, n);
			Assert(dsr->nth < dsr->logical_row_count);
			continue;
		}

		if (datumlen == -1)
		{
			/*
			 * Variable-length items are packed one after another with
			 * alignment padding.  Walk them in place: the values point into
			 * the block buffer, which stays alive because the batch never
			 * crosses a by-ref column's block boundary; only values in the
			 * per-value upgrade buffer need a copy.
			 */
			DatumStreamBitMapRead saved;
			int			phys_left;
			uint8	   *cur;

			/*
			 * datump points at the last item consumed; the next item follows
			 * its varlena header length, except before the first item, where
			 * datump is pre-positioned at it.
			 */
			cur = dsr->datump;
			if (dsr->physical_datum_index >= 0)
			{
				cur += VARSIZE_ANY((struct varlena *) cur);
				if (*cur == 0)
					cur = (uint8 *) att_align_nominal(cur, dsr->typeInfo.align);
			}

			/*
			 * Count the stored items first, so the walk below only computes
			 * a next-item pointer when another item really follows and the
			 * padding probe stays inside the block.
			 */
			if (dsr->has_null)
			{
				memcpy(&saved, &dsr->null_bitmap,
					   sizeof(DatumStreamBitMapRead));
				for (row = 0; row < n; row++)
				{
					DatumStreamBitMapRead_Next(&dsr->null_bitmap);
					if (!DatumStreamBitMapRead_CurrentIsOn(&dsr->null_bitmap))
						phys++;
				}
				memcpy(&dsr->null_bitmap, &saved,
					   sizeof(DatumStreamBitMapRead));
			}
			else
				phys = n;
			phys_left = phys;

			for (row = 0; row < n; row++)
			{
				int			idx = *nrows + row;
				uint64		mask = (uint64) 1 << (idx % 64);
				bool		isnull = false;

				if (dsr->has_null)
				{
					DatumStreamBitMapRead_Next(&dsr->null_bitmap);
					isnull = DatumStreamBitMapRead_CurrentIsOn(&dsr->null_bitmap);
				}

				if (isnull)
				{
					column->values[idx] = (Datum) 0;
					column->nulls[idx / 64] |= mask;
					continue;
				}

				{
					Datum		value = PointerGetDatum(cur);

					if (aocs_datum_in_transient_buffer(ds, value))
						value = VectorBatchCopyDatum(batch, attno, value,
													 false);
					column->values[idx] = value;
					column->nulls[idx / 64] &= ~mask;
				}

				phys_left--;
				if (phys_left > 0)
				{
					uint8	   *next = cur + VARSIZE_ANY((struct varlena *) cur);

					if (*next == 0)
						next = (uint8 *) att_align_nominal(next,
														  dsr->typeInfo.align);
					cur = next;
				}
				else
					dsr->datump = cur;	/* the item just consumed */
			}

			dsr->nth += n;
			dsr->physical_datum_index += phys;

			Assert(dsr->nth < dsr->logical_row_count);
			Assert(phys == 0 ||
				   (dsr->datump >= dsr->datum_beginp &&
					dsr->datump < dsr->datum_afterp));
			continue;
		}

		/*
		 * datump points at the last item consumed; the next item follows it,
		 * except before the first item, where datump is pre-positioned at it
		 * (DatumStreamBlockRead_AdvanceOrig).
		 */
		src = dsr->datump;
		if (dsr->physical_datum_index >= 0)
			src += datumlen;

		for (row = 0; row < n; row++)
		{
			int			idx = *nrows + row;
			uint64		mask = (uint64) 1 << (idx % 64);
			bool		isnull = false;

			if (dsr->has_null)
			{
				DatumStreamBitMapRead_Next(&dsr->null_bitmap);
				isnull = DatumStreamBitMapRead_CurrentIsOn(&dsr->null_bitmap);
			}

			if (isnull)
				VectorColumnSetDatum(column, idx, (Datum) 0, true);
			else
			{
				switch (datumlen)
				{
					case 1:
						VectorColumnSetDatum(column, idx,
							(Datum) *(uint8 *) (src + phys), false);
						break;
					case 2:
						VectorColumnSetDatum(column, idx,
							Int16GetDatum(*((int16 *) (src + phys * 2))), false);
						break;
					case 4:
						VectorColumnSetDatum(column, idx,
							Int32GetDatum(*((int32 *) (src + phys * 4))), false);
						break;
					default:
						VectorColumnSetDatum(column, idx,
							Int64GetDatum(*((int64 *) (src + phys * 8))), false);
						break;
				}
				phys++;
			}
			if (isnull)
				column->nulls[idx / 64] |= mask;
			else
				column->nulls[idx / 64] &= ~mask;
		}

		dsr->nth += n;
		dsr->physical_datum_index += phys;
		if (phys > 0)
			dsr->datump = src + (phys - 1) * datumlen;

		Assert(dsr->nth < dsr->logical_row_count);
		/*
		 * A block whose rows are all NULL has no physical items at all
		 * (datum_beginp == datum_afterp): nothing was consumed, datump
		 * stays pre-positioned, and the bounds check cannot hold.  The
		 * varlena path above guards the same way.
		 */
		Assert(phys == 0 ||
			   (dsr->datump >= dsr->datum_beginp &&
				dsr->datump < dsr->datum_afterp));
	}

	scan->segrowsprocessed += n;

	dst = *nrows;
	for (row = 0; row < n; row++)
	{
		AOTupleId	aoTupleId;

		AOTupleIdInit(&aoTupleId, curseginfo->segno, firstRowNum + nthStart + row);
		if (!isSnapshotAny &&
			!aocs_visimap_visible(&scan->visibilityMap, &aoTupleId,
								  visSegno, visFirst))
			continue;

		if (dst != *nrows + row)
		{
			for (i = 0; i < scan->columnScanInfo.num_proj_atts; i++)
			{
				VectorColumn *column = &batch->columns[scan->columnScanInfo.proj_atts[i]];
				int			from = *nrows + row;
				uint64		smask = (uint64) 1 << (from % 64);
				uint64		dmask = (uint64) 1 << (dst % 64);

				if (column->i16_values != NULL)
					column->i16_values[dst] = column->i16_values[from];
				else if (column->i32_values != NULL)
					column->i32_values[dst] = column->i32_values[from];
				else
					column->values[dst] = column->values[from];
				if (column->nulls[from / 64] & smask)
					column->nulls[dst / 64] |= dmask;
				else
					column->nulls[dst / 64] &= ~dmask;
			}
		}
		scan->cdb_fake_ctid = *((ItemPointer) &aoTupleId);
		pgstat_count_heap_getnext(scan->rs_base.rs_rd);
		dst++;
	}

	*nrows = dst;
	return true;
}

bool
aocs_getnext_batch(AOCSScanDesc scan, VectorBatch *batch)
{
	int			err = 0;
	int			nrows = 0;
	int32		visSegno = -1;
	int64		visFirst = 0;
	bool		isSnapshotAny = (scan->rs_base.rs_snapshot == SnapshotAny);

	Assert(scan != NULL && batch != NULL);
	Assert((scan->rs_base.rs_flags & SO_TYPE_ANALYZE) == 0);
	Assert((scan->rs_base.rs_flags & SO_TYPE_SAMPLESCAN) == 0);

	if (scan->batch_eof)
	{
		VectorBatchReset(batch);
		return false;
	}

	if (scan->columnScanInfo.relationTupleDesc == NULL)
	{
		scan->columnScanInfo.relationTupleDesc =
			RelationGetDescr(scan->rs_base.rs_rd);
		PinTupleDesc(scan->columnScanInfo.relationTupleDesc);
		initscan_with_colinfo(scan);
		scan->batch_copies_byref = aocs_any_proj_att_missing(scan);
	}

	Assert(batch->ncols == scan->columnScanInfo.relationTupleDesc->natts);

	/*
	 * Remember the first block the batch will reference: the counter
	 * counts completed decompressions, so the block current at the
	 * entry has index ring_blocks - 1 (zero when nothing is read yet).
	 */
	for (AttrNumber i = 0; i < scan->columnScanInfo.num_proj_atts; i++)
	{
		AttrNumber	attno = scan->columnScanInfo.proj_atts[i];

		/*
		 * Index by attribute: the ds array is attno-indexed (its slot 0
		 * is never filled, GP attnos are 1-based), so looping over the
		 * projection positions and indexing ds[i] directly would walk
		 * NULL slots and crash.
		 */
		scan->columnScanInfo.ds[attno]->ds_ring_batch_base =
			scan->columnScanInfo.ds[attno]->ds_ring_blocks > 0 ?
			scan->columnScanInfo.ds[attno]->ds_ring_blocks - 1 : 0;
	}

	/* Fault injection point for the vectorized batch scan. */
	SIMPLE_FAULT_INJECTOR("aocs_getnext_batch");

	VectorBatchReset(batch);

	while (nrows < batch->capacity)
	{
		AOCSFileSegInfo *curseginfo;
		AOTupleId	aoTupleId;
		int64		rowNum = InvalidAORowNum;

ReadNext:
		rowNum = InvalidAORowNum;
		if (scan->cur_seg < 0 || err < 0)
		{
			/*
			 * The public segment-advance primitive does the lazy init,
			 * closes the current segment and opens the next one; eof
			 * leaves cur_seg at -1.  err must not stay negative, or the
			 * next pass would advance another segment.
			 */
			if (!aocs_scan_next_seg(scan))
			{
				scan->batch_eof = true;
				break;
			}
			err = 0;
		}

		Assert(scan->columnScanInfo.num_proj_atts > 0);
		Assert(scan->cur_seg >= 0);
		curseginfo = scan->seginfo[scan->cur_seg];

		/*
		 * End the batch before any pass-by-reference column's block runs
		 * out, keeping the block buffers those values point into live (see
		 * aocs_column_block_exhausted).  By-value columns copy their datums
		 * into the batch arrays, so their blocks may be reused freely.
		 */
		if (nrows > 0 && !scan->batch_copies_byref)
		{
			/*
			 * For a compressed column the buffer is a ring slot and the
			 * wrap distance bounds the span; for an uncompressed column the
			 * buffer is the single reused read buffer and the span ends at
			 * the block boundary (see aocs_column_block_exhausted).
			 */
			bool		block_end = false;

			for (AttrNumber i = 0; i < scan->columnScanInfo.num_proj_atts; i++)
			{
				AttrNumber	attno = scan->columnScanInfo.proj_atts[i];
				DatumStreamRead *ds = scan->columnScanInfo.ds[attno];

				if (!batch->columns[attno].typbyval)
				{
					if (ds->getBlockInfo.isCompressed)
					{
						if ((ds->ds_ring_blocks - ds->ds_ring_batch_base) >=
							DS_BUF_RING)
						{
							block_end = true;
							break;
						}
					}
					else if (aocs_column_block_exhausted(ds))
					{
						block_end = true;
						break;
					}
				}
			}
			if (block_end)
			{
				for (AttrNumber i = 0; i < scan->columnScanInfo.num_proj_atts; i++)
				{
					AttrNumber	attno = scan->columnScanInfo.proj_atts[i];

					scan->columnScanInfo.ds[attno]->ds_ring_batch_base =
						scan->columnScanInfo.ds[attno]->ds_ring_blocks;
				}
				break;
			}
		}

		/*
		 * Fast path: copy runs of by-value rows straight out of the current
		 * blocks; declines when any column needs the per-row machinery.
		 */
		if (aocs_getnext_batch_bulk(scan, batch, curseginfo, isSnapshotAny,
									&nrows, &visSegno, &visFirst))
			continue;

		for (AttrNumber i = 0; i < scan->columnScanInfo.num_proj_atts; i++)
		{
			AttrNumber	attno = scan->columnScanInfo.proj_atts[i];
			Datum		value;
			bool		isnull;
			int64		nthInBlock;

			if (attno != scan->columnScanInfo.proj_atts[ANCHOR_COL_IN_PROJ])
			{
				Assert(rowNum > 0);
				if (AO_ATTR_VAL_IS_MISSING(rowNum,
											attno,
											curseginfo->segno,
											scan->columnScanInfo.attnum_to_rownum))
				{
					value = getmissingattr(scan->columnScanInfo.relationTupleDesc,
										   attno + 1, &isnull);
					VectorBatchSetValue(batch, attno, nrows, value, isnull);
					continue;
				}
			}

			err = datumstreamread_advance(scan->columnScanInfo.ds[attno]);
			Assert(err >= 0);
			if (err == 0)
			{
				err = datumstreamread_block(scan->columnScanInfo.ds[attno],
											scan->blockDirectory, attno);
				if (err < 0)
					/* the segment advance at ReadNext closes the seg */
					goto ReadNext;

				AOCSScanDesc_UpdateTotalBytesRead(scan, attno);
				pgstat_count_buffer_read_ao(scan->rs_base.rs_rd,
											RelationGuessNumberOfBlocksFromSize(scan->totalBytesRead));

				err = datumstreamread_advance(scan->columnScanInfo.ds[attno]);
				Assert(err > 0);
			}

			datumstreamread_get(scan->columnScanInfo.ds[attno], &value, &isnull);
			VectorBatchSetValue(batch, attno, nrows, value, isnull);

			nthInBlock = datumstreamread_nth(scan->columnScanInfo.ds[attno]);
			if (rowNum == InvalidAORowNum &&
				scan->columnScanInfo.ds[attno]->blockFirstRowNum != InvalidAORowNum)
			{
				Assert(scan->columnScanInfo.ds[attno]->blockFirstRowNum > 0 && nthInBlock >= 0);
				rowNum = scan->columnScanInfo.ds[attno]->blockFirstRowNum + nthInBlock;
			}
#ifdef USE_ASSERT_CHECKING
			else if (scan->columnScanInfo.ds[attno]->blockFirstRowNum != InvalidAORowNum)
			{
				Assert(scan->columnScanInfo.ds[attno]->blockFirstRowNum > 0 && nthInBlock >= 0);
				Assert(rowNum == scan->columnScanInfo.ds[attno]->blockFirstRowNum + nthInBlock);
			}
#endif
		}

		scan->segrowsprocessed++;
		if (rowNum == InvalidAORowNum)
			AOTupleIdInit(&aoTupleId, curseginfo->segno, scan->segrowsprocessed);
		else
			AOTupleIdInit(&aoTupleId, curseginfo->segno, rowNum);

		if (!isSnapshotAny &&
			!aocs_visimap_visible(&scan->visibilityMap, &aoTupleId,
								  &visSegno, &visFirst))
			goto ReadNext;

		for (AttrNumber i = 0; i < scan->columnScanInfo.num_proj_atts; i++)
		{
			AttrNumber	attno = scan->columnScanInfo.proj_atts[i];
			VectorColumn *column = &batch->columns[attno];

			if (column->typbyval || VectorBatchIsNull(batch, attno, nrows))
				continue;
			/*
			 * Values in the block buffers live as long as the batch stops
			 * at block boundaries; only transient-buffer values (oversized
			 * or format-upgraded datums) and scans with missing-column
			 * streams need a copy.
			 */
			if (scan->batch_copies_byref ||
				aocs_datum_in_transient_buffer(scan->columnScanInfo.ds[attno],
											   column->values[nrows]))
				column->values[nrows] = VectorBatchCopyDatum(batch, attno,
														 column->values[nrows], false);
		}

		scan->cdb_fake_ctid = *((ItemPointer) &aoTupleId);
		pgstat_count_heap_getnext(scan->rs_base.rs_rd);
		nrows++;
	}

	VectorBatchSetRowCount(batch, nrows);
	return nrows > 0;
}
