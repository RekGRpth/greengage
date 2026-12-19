/*-------------------------------------------------------------------------
 *
 * copy_vector.c
 *      The vectorized COPY TO path.
 *
 * The batch formatter machinery lives here so that copy.c, an inherited
 * PostgreSQL file, keeps only its call sites.  The low-level send
 * helpers of copy.c are shared through commands/copy_vector_internal.h.
 *
 * IDENTIFICATION
 *      src/backend/commands/copy_vector.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "commands/copy.h"
#include "commands/copy_vector_internal.h"
#include "executor/vectorBatch.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "cdb/cdbvars.h"
#include "utils/guc.h"
#include "mb/pg_wchar.h"
#include "libpq/libpq.h"
#include "pgstat.h"
#include "utils/date.h"
#include "utils/datetime.h"
#include "commands/progress.h"
#include "utils/numeric.h"
#include "utils/builtins.h"
#include "utils/datum.h"
#include "utils/rel.h"
#include "utils/relcache.h"
#include "fmgr.h"

/*
 * Sign-aware integer-to-string helpers that return the digit length, so the
 * COPY TO fast path can emit values into the row buffer without a second
 * strlen() pass (the plain pg_itoa/pg_ltoa/pg_lltoa are NUL-terminating).
 */
static inline int
CopyItoa16(int16 v, char *a)
{
	if (v >= 0)
		return pg_ultoa_n((uint32) v, a);
	a[0] = '-';
	return 1 + pg_ultoa_n((uint32) - (int32) v, a + 1);
}

static inline int
CopyItoa32(int32 v, char *a)
{
	if (v >= 0)
		return pg_ultoa_n((uint32) v, a);
	a[0] = '-';
	return 1 + pg_ultoa_n((uint32) - (int64) v, a + 1);
}

static inline int
CopyItoa64(int64 v, char *a)
{
	if (v >= 0)
		return pg_ulltoa_n((uint64) v, a);
	a[0] = '-';
	return 1 + pg_ulltoa_n((uint64) 0 - (uint64) v, a + 1);
}

/*
 * CopyAttributeOutTextLen: same escaping as CopyAttributeOutText, but takes
 * an explicit byte length instead of relying on NUL termination, so text
 * values can be emitted straight out of the batch scan buffers without a
 * detoast/copy.  Only the safe-encoding loop is implemented; callers must
 * gate on cstate->encoding_embeds_ascii (see CopyToBatchGate).
 */
static void
CopyAttributeOutTextLen(CopyState cstate, const char *ptr, int len)
{
	const char *start;
	const char *end = ptr + len;
	char		c;
	char		delimc = cstate->delim[0];
	char		escapec = cstate->escape[0];

#define COPY_DUMPSOFAR() \
	do { \
		if (ptr > start) \
			CopySendData(cstate, start, ptr - start); \
	} while (0)

	if (cstate->escape_off)
	{
		CopySendData(cstate, ptr, len);
		return;
	}

	start = ptr;
	while (ptr < end)
	{
		c = *ptr;
		if ((unsigned char) c < (unsigned char) 0x20)
		{
			/*
			 * \r and \n must be escaped, the others are traditional.  We
			 * prefer to dump these using the C-like notation, rather than
			 * a backslash and the literal character.
			 */
			switch (c)
			{
				case '\b':
					c = 'b';
					break;
				case '\f':
					c = 'f';
					break;
				case '\n':
					c = 'n';
					break;
				case '\r':
					c = 'r';
					break;
				case '\t':
					c = 't';
					break;
				case '\v':
					c = 'v';
					break;
				default:
					/* If it's the delimiter, must backslash it */
					if (c == delimc)
						break;
					/* All ASCII control chars are length 1 */
					ptr++;
					continue;	/* fall to end of loop */
			}
			/* if we get here, we need to convert the control char */
			COPY_DUMPSOFAR();
			CopySendChar(cstate, escapec);
			CopySendChar(cstate, c);
			start = ++ptr;		/* do not include char in next run */
		}
		else if (c == escapec || c == delimc)
		{
			COPY_DUMPSOFAR();
			CopySendChar(cstate, escapec);
			start = ptr++;		/* we include char in next run */
		}
		else
			ptr++;
	}

	COPY_DUMPSOFAR();
#undef COPY_DUMPSOFAR
}

/*
 * CSV output for a length-delimited value: quotes it iff the value contains
 * the delimiter, the quote, \n or \r, equals the null marker, is exactly
 * "\." in a single-column copy, or force_quote is set; embedded quote and
 * escape characters are escaped exactly like CopyAttributeOutCSV.  Only the
 * safe-encoding case is implemented; callers gate on
 * cstate->encoding_embeds_ascii.
 */
static void
CopyAttributeOutCSVLeng(CopyState cstate, const char *ptr, int len,
						bool force_quote, bool single_attr)
{
	char		delimc = cstate->delim[0];
	char		quotec = cstate->quote[0];
	char		escapec = cstate->escape[0];
	bool		use_quote = force_quote;
	const char *p;
	const char *end = ptr + len;

	if (!use_quote)
	{
		for (p = ptr; p < end; p++)
		{
			if (*p == delimc || *p == quotec || *p == '\n' || *p == '\r')
			{
				use_quote = true;
				break;
			}
		}
	}

	if (!use_quote && len == cstate->null_print_len &&
		memcmp(ptr, cstate->null_print, len) == 0)
		use_quote = true;

	if (!use_quote && single_attr && len == 2 && memcmp(ptr, "\\.", 2) == 0)
		use_quote = true;

	if (!use_quote)
	{
		CopySendData(cstate, ptr, len);
		return;
	}

	CopySendChar(cstate, quotec);
	for (p = ptr; p < end; p++)
	{
		char		c = *p;

		if (c == quotec || c == escapec)
			CopySendChar(cstate, escapec);
		CopySendChar(cstate, c);
	}
	CopySendChar(cstate, quotec);
}

/*
 * Returns true iff the COPY TO row loop can use the vectorized AOCS batch
 * reader with the fast per-column formatters.  Anything unsupported keeps
 * the plain row-by-row path; the output is byte-identical either way.
 */
bool
CopyToBatchGate(CopyState cstate, Relation rel)
{
	/* this is a perf feature enabled under gp_vectorized_execution */
	if (gp_vectorized_execution == GP_VECTORIZED_EXECUTION_OFF)
		return false;

	/* binary has its own framing; a missing quote option cannot be fast */
	if (cstate->binary || cstate->quote == NULL)
		return false;

	/*
	 * The text escaping kernel reads batch values in server encoding and
	 * emits them in the same encoding, so the file encoding must be the
	 * database encoding (cstate->need_transcoding is also set for multibyte
	 * encodings where no conversion actually happens), and it must not be
	 * an encoding in which ASCII bytes can appear inside multibyte
	 * characters.
	 */
	if (cstate->file_encoding != GetDatabaseEncoding() ||
		cstate->encoding_embeds_ascii)
		return false;

	/* the batch reader is implemented for AO column storage */
	if (!RelationStorageIsAoCols(rel))
		return false;

	/* only the plain top-level relation; partitioned parents fall back */
	if (rel->rd_rel->relkind != RELKIND_RELATION)
		return false;

	/* the batch reader needs at least one projected column */
	if (cstate->attnumlist == NIL)
		return false;

	return true;
}

/*
 * Assign the formatter kind for every copied column.  Types without a
 * dedicated kernel stay on COPY_BATCH_FMGR; date columns require the ISO
 * DateStyle since the fast kernel only emits that format.
 */
CopyBatchColumnKind *
CopyToBatchAssignKinds(CopyState cstate, TupleDesc tupDesc)
{
	CopyBatchColumnKind *kinds = palloc(tupDesc->natts * sizeof(CopyBatchColumnKind));
	ListCell   *cur;

	foreach(cur, cstate->attnumlist)
	{
		int			attnum = lfirst_int(cur);
		Form_pg_attribute attr = TupleDescAttr(tupDesc, attnum - 1);
		CopyBatchColumnKind kind = COPY_BATCH_FMGR;

		switch (attr->atttypid)
		{
			case INT2OID:
				kind = COPY_BATCH_INT2;
				break;
			case INT4OID:
				kind = COPY_BATCH_INT4;
				break;
			case INT8OID:
				kind = COPY_BATCH_INT8;
				break;
			case BOOLOID:
				kind = COPY_BATCH_BOOL;
				break;
			case DATEOID:
				if (DateStyle == USE_ISO_DATES)
					kind = COPY_BATCH_DATE;
				break;
			case NUMERICOID:
				kind = COPY_BATCH_NUMERIC;
				break;
			case TEXTOID:
			case BPCHAROID:
			case VARCHAROID:
				kind = COPY_BATCH_TEXT;
				break;
			default:
				break;
		}
		kinds[attnum - 1] = kind;
	}
	return kinds;
}

/*
 * Flush the accumulated batch buffer of CopyBatchOneRowTo rows to the
 * destination.  Only COPY_FILE and COPY_NEW_FE defer their per-row sends;
 * for those destinations this replaces the per-row CopySendEndOfRow with
 * one send per batch (the bytes are identical, only the chunking differs).
 */
void
CopyFlushBatch(CopyState cstate)
{
	StringInfo	fe_msgbuf = cstate->fe_msgbuf;

	if (fe_msgbuf->len == 0)
		return;

	switch (cstate->copy_dest)
	{
		case COPY_FILE:
			if (fwrite(fe_msgbuf->data, fe_msgbuf->len, 1,
					   cstate->copy_file) != 1 ||
				ferror(cstate->copy_file))
			{
				if (cstate->is_program)
				{
					if (errno == EPIPE)
					{
						/*
						 * The pipe will be closed automatically on error at
						 * the end of transaction, but we might get a better
						 * error message from the subprocess' exit code than
						 * just "Broken Pipe"
						 */
						close_program_pipes(cstate, true);

						/*
						 * If close_program_pipes() didn't throw an error,
						 * the program terminated normally, but closed the
						 * pipe first. Restore errno, and throw an error.
						 */
						errno = EPIPE;
					}
					ereport(ERROR,
							(errcode_for_file_access(),
							 errmsg("could not write to COPY program: %m")));
				}
				else
					ereport(ERROR,
							(errcode_for_file_access(),
							 errmsg("could not write to COPY file: %m")));
			}
			break;
		case COPY_NEW_FE:
			(void) pq_putmessage('d', fe_msgbuf->data, fe_msgbuf->len);
			break;
		default:
			/* nothing deferred for other destinations */
			return;
	}

	/* Update the progress */
	cstate->bytes_processed += fe_msgbuf->len;
	pgstat_progress_update_param(PROGRESS_COPY_BYTES_PROCESSED,
								 cstate->bytes_processed);

	resetStringInfo(fe_msgbuf);
}

/*
 * Emit one row of a VectorBatch during CopyTo.  Must produce byte-identical
 * output to CopyOneRowTo; only the value access and the per-column
 * formatting differ.  For COPY_FILE and COPY_NEW_FE the row is only
 * accumulated (the newline included) and the caller flushes once per batch
 * with CopyFlushBatch; other destinations send per row as before.
 */
void
CopyBatchOneRowTo(CopyState cstate, VectorBatch *batch, int row,
				  CopyBatchColumnKind *kinds)
{
	bool		need_delim = false;
	bool		csv = cstate->csv_mode;
	bool		single_attr = list_length(cstate->attnumlist) == 1;
	ListCell   *cur;

	foreach(cur, cstate->attnumlist)
	{
		int			attnum = lfirst_int(cur);
		int			col = attnum - 1;
		Datum		value = VectorBatchGetDatum(batch, col, row);
		bool		isnull = VectorBatchIsNull(batch, col, row);
		bool		force_quote = csv && cstate->force_quote_flags[attnum - 1];

		if (need_delim)
			CopySendChar(cstate, cstate->delim[0]);
		need_delim = true;

		if (isnull)
		{
			CopySendString(cstate, cstate->null_print_client);
			continue;
		}

		switch (kinds[col])
		{
			case COPY_BATCH_INT2:
				{
					char		tmp[MAXINT8LEN + 1];
					int			len = CopyItoa16(DatumGetInt16(value), tmp);

					if (csv)
						CopyAttributeOutCSVLeng(cstate, tmp, len, force_quote,
												single_attr);
					else
						CopySendData(cstate, tmp, len);
					break;
				}
			case COPY_BATCH_INT4:
				{
					char		tmp[MAXINT8LEN + 1];
					int			len = CopyItoa32(DatumGetInt32(value), tmp);

					if (csv)
						CopyAttributeOutCSVLeng(cstate, tmp, len, force_quote,
												single_attr);
					else
						CopySendData(cstate, tmp, len);
					break;
				}
			case COPY_BATCH_INT8:
				{
					char		tmp[MAXINT8LEN + 1];
					int			len = CopyItoa64(DatumGetInt64(value), tmp);

					if (csv)
						CopyAttributeOutCSVLeng(cstate, tmp, len, force_quote,
												single_attr);
					else
						CopySendData(cstate, tmp, len);
					break;
				}
			case COPY_BATCH_BOOL:
				if (csv)
				{
					char		c = DatumGetBool(value) ? 't' : 'f';

					CopyAttributeOutCSVLeng(cstate, &c, 1, force_quote,
											single_attr);
				}
				else
					CopySendChar(cstate, DatumGetBool(value) ? 't' : 'f');
				break;
			case COPY_BATCH_DATE:
				{
					DateADT		dt = DatumGetInt32(value);
					char		tmp[MAXDATELEN + 1];
					int			len;

					if (DATE_NOT_FINITE(dt))
					{
						EncodeSpecialDate(dt, tmp);
						len = strlen(tmp);
					}
					else
					{
						struct pg_tm tt,
								   *tm = &tt;
						char	   *p = tmp;

						j2date(dt + POSTGRES_EPOCH_JDATE,
							   &tm->tm_year, &tm->tm_mon, &tm->tm_mday);

						/* same output as EncodeDateOnly with USE_ISO_DATES */
						p = pg_ultostr_zeropad(p,
											   (tm->tm_year > 0) ? tm->tm_year : -(tm->tm_year - 1), 4);
						*p++ = '-';
						p = pg_ultostr_zeropad(p, tm->tm_mon, 2);
						*p++ = '-';
						p = pg_ultostr_zeropad(p, tm->tm_mday, 2);
						if (tm->tm_year <= 0)
						{
							memcpy(p, " BC", 3);	/* Don't copy NUL */
							p += 3;
						}
						len = p - tmp;
					}

					if (csv)
						CopyAttributeOutCSVLeng(cstate, tmp, len, force_quote,
												single_attr);
					else
						CopySendData(cstate, tmp, len);
					break;
				}
			case COPY_BATCH_NUMERIC:
				{
					int64		mant;
					int			scale;
					int			dscale;
					bool		decoded = numeric_decode_fast_datum(value, &mant,
																	&scale, &dscale);
					char		nbuf[MAXINT8LEN + 4];
					int			len = 0;

					/*
					 * nbuf must hold a sign, "0." and dscale digits (3 + dscale
					 * bytes at most); leave the exotic display scales to the
					 * exact fmgr output path below.
					 */
					if (dscale > MAXINT8LEN)
						decoded = false;

					/*
					 * The decoded mantissa covers every decimal digit of the
					 * base-10000 fold, which can be more precision than the
					 * display scale carries; numeric_out cuts those digits
					 * (always zeroes in a canonical numeric).  Align the
					 * exponent to dscale the same way before rendering.
					 */
					if (decoded && scale > dscale)
					{
						int64		div = 1;
						int			extra = scale - dscale;

						for (int i = 0; i < extra; i++)
						{
							if (div > PG_INT64_MAX / 10)
							{
								decoded = false;
								break;
							}
							div *= 10;
						}
						if (decoded)
							mant = mant / div;	/* truncate toward zero */
					}
					else if (decoded && scale < dscale)
					{
						if (!numeric_scale_fast(&mant, scale, dscale))
							decoded = false;
					}

					if (decoded)
					{
						char		tmp[MAXINT8LEN + 1];
						int			tlen = CopyItoa64(mant, tmp);
						bool		negative = (tmp[0] == '-');
						int			digits = tlen - (negative ? 1 : 0);
						const char *digitsp = tmp + (negative ? 1 : 0);

						/*
						 * The value is mantissa * 10^-dscale, printed with
						 * exactly dscale digits after the decimal point, the
						 * same representation numeric_out produces.
						 */
						if (dscale > 0)
						{
							if (digits > dscale)
							{
								int			ipart = tlen - dscale;

								memcpy(nbuf, tmp, ipart);
								nbuf[ipart] = '.';
								memcpy(nbuf + ipart + 1, tmp + ipart, dscale);
								len = ipart + 1 + dscale;
							}
							else
							{
								len = 0;
								if (negative)
									nbuf[len++] = '-';
								nbuf[len++] = '0';
								nbuf[len++] = '.';
								for (int z = digits; z < dscale; z++)
									nbuf[len++] = '0';
								memcpy(nbuf + len, digitsp, digits);
								len += digits;
							}
						}
						else
						{
							memcpy(nbuf, tmp, tlen);
							len = tlen;
						}
					}
					else
					{
						/* NaN or a mantissa beyond int64: exact fmgr path */
						char	   *string;

						string = OutputFunctionCall(&cstate->out_functions[attnum - 1],
													value);
						if (csv)
						{
							CopyAttributeOutCSVLeng(cstate, string,
													strlen(string), force_quote,
													single_attr);
							break;
						}
						CopySendData(cstate, string, strlen(string));
						break;
					}

					if (csv)
						CopyAttributeOutCSVLeng(cstate, nbuf, len, force_quote,
												single_attr);
					else
						CopySendData(cstate, nbuf, len);
					break;
				}
			case COPY_BATCH_TEXT:
				{
					char	   *vp = (char *) DatumGetPointer(value);

					if (VARATT_IS_EXTERNAL(vp) || VARATT_IS_COMPRESSED(vp))
					{
						/* cannot happen in AO column storage; be safe */
						char	   *string;

						string = OutputFunctionCall(&cstate->out_functions[attnum - 1],
													value);
						if (csv)
							CopyAttributeOutCSVLeng(cstate, string,
													strlen(string),
													force_quote, single_attr);
						else
							CopyAttributeOutTextLen(cstate, string,
													strlen(string));
					}
					else if (csv)
						CopyAttributeOutCSVLeng(cstate, VARDATA_ANY(vp),
												VARSIZE_ANY_EXHDR(vp),
												force_quote, single_attr);
					else
						CopyAttributeOutTextLen(cstate, VARDATA_ANY(vp),
												VARSIZE_ANY_EXHDR(vp));
					break;
				}
			case COPY_BATCH_FMGR:
				{
					char	   *string;

					string = OutputFunctionCall(&cstate->out_functions[attnum - 1],
												value);
					if (csv)
						CopyAttributeOutCSVLeng(cstate, string, strlen(string),
												force_quote, single_attr);
					else
						CopyAttributeOutTextLen(cstate, string, strlen(string));
					break;
				}
		}
	}

	/*
	 * Terminate the row with a newline.  For COPY_FILE and COPY_NEW_FE the
	 * accumulated buffer is flushed once per batch by CopyFlushBatch;
	 * other destinations send per row as before (a writable external table
	 * lets the caller do it, see external_insert()).
	 */
	if (cstate->copy_dest == COPY_FILE || cstate->copy_dest == COPY_NEW_FE)
		CopySendChar(cstate, '\n');
	else if (cstate->copy_dest != COPY_CALLBACK)
		CopySendEndOfRow(cstate);
}
