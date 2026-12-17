//! Binary encoding of a [`SummaryTable`].
//!
//! ```text
//! [magic "TLSUMM01"][version u32][codec u8][body length u64]
//! [body: Zstd-compressed columns]
//! [crc32 u32 over every preceding byte]
//! ```
//!
//! All integers are little-endian. The body holds the dictionary, the span
//! columns, the trace columns, the previews and the trace_id sort order.
//! Every count is checked against the bytes left before anything is
//! allocated, and every id and ordinal is checked after decoding, so a
//! corrupt file is an error, never a panic or an unbounded allocation.

use super::{
    Dict, ListColumn, NO_ID, OptStrColumn, Preview, SUMMARY_MAGIC, SUMMARY_VERSION, ScoreStat,
    SpanColumns, SpanPreviews, Status, StrColumn, SummaryTable, TraceColumns, TraceSummaryError,
};
use crate::crc::checksum;

/// Header: magic (8) + version (4) + codec (1) + body length (8).
const HEADER_LEN: usize = 8 + 4 + 1 + 8;

/// Footer: crc32 over everything before it.
const FOOTER_LEN: usize = 4;

/// Codec byte for a Zstd-compressed body.
const CODEC_ZSTD: u8 = 1;

/// Zstd level: summaries repeat names and ids, so a low level gets most of
/// the win quickly.
const ZSTD_LEVEL: i32 = 3;

/// Preview flag bytes: absent, present in full, present and cut.
const PREVIEW_ABSENT: u8 = 0;
const PREVIEW_FULL: u8 = 1;
const PREVIEW_CUT: u8 = 2;

/// Largest decompressed body accepted, so a corrupt length cannot ask for an
/// unbounded allocation.
const MAX_BODY_BYTES: u64 = 1 << 30;

/// Encodes a table; see the module docs for the layout.
pub(crate) fn encode(table: &SummaryTable) -> Result<Vec<u8>, TraceSummaryError> {
    let mut body = Vec::new();
    put_dict(&mut body, &table.dict)?;
    put_spans(&mut body, &table.spans)?;
    put_traces(&mut body, &table.traces)?;
    put_previews(&mut body, &table.preview_spans, &table.preview_values)?;
    put_u32s(&mut body, &table.by_trace_id)?;

    let compressed = zstd::bulk::compress(&body, ZSTD_LEVEL)?;
    let mut out = Vec::with_capacity(HEADER_LEN + compressed.len() + FOOTER_LEN);
    out.extend_from_slice(&SUMMARY_MAGIC);
    out.extend_from_slice(&SUMMARY_VERSION.to_le_bytes());
    out.push(CODEC_ZSTD);
    out.extend_from_slice(&(body.len() as u64).to_le_bytes());
    out.extend_from_slice(&compressed);
    let crc = checksum(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    Ok(out)
}

/// Decodes and validates a table.
pub(crate) fn decode(bytes: &[u8]) -> Result<SummaryTable, TraceSummaryError> {
    if bytes.len() < HEADER_LEN + FOOTER_LEN {
        return Err(TraceSummaryError::Truncated { what: "header" });
    }
    let (payload, footer) = bytes.split_at(bytes.len() - FOOTER_LEN);
    let mut footer_reader = Reader::new(footer);
    let expected = footer_reader.u32("checksum")?;
    let found = checksum(payload);
    if expected != found {
        return Err(TraceSummaryError::Checksum { expected, found });
    }

    let mut header = Reader::new(payload);
    if header.take(SUMMARY_MAGIC.len(), "magic")? != SUMMARY_MAGIC {
        return Err(TraceSummaryError::BadMagic);
    }
    let version = header.u32("version")?;
    if version != SUMMARY_VERSION {
        return Err(TraceSummaryError::UnsupportedVersion(version));
    }
    if header.u8("codec")? != CODEC_ZSTD {
        return Err(TraceSummaryError::Invalid { what: "codec" });
    }
    let body_len = header.u64("body length")?;
    if body_len > MAX_BODY_BYTES {
        return Err(TraceSummaryError::TooLarge { what: "body" });
    }
    let body = zstd::bulk::decompress(header.rest(), body_len as usize)?;
    if body.len() as u64 != body_len {
        return Err(TraceSummaryError::Invalid {
            what: "body length",
        });
    }
    decode_body(&body)
}

fn decode_body(body: &[u8]) -> Result<SummaryTable, TraceSummaryError> {
    let mut reader = Reader::new(body);
    let dict = get_dict(&mut reader)?;
    let spans = get_spans(&mut reader)?;
    let traces = get_traces(&mut reader)?;
    let (preview_spans, preview_values) = get_previews(&mut reader)?;
    let by_trace_id = get_u32s(&mut reader, "trace order")?;
    if reader.remaining() != 0 {
        return Err(TraceSummaryError::Invalid {
            what: "trailing bytes",
        });
    }
    let table = SummaryTable {
        dict,
        spans,
        traces,
        preview_spans,
        preview_values,
        by_trace_id,
    };
    super::codec_check::validate(&table)?;
    Ok(table)
}

fn count(len: usize, what: &'static str) -> Result<u32, TraceSummaryError> {
    u32::try_from(len).map_err(|_| TraceSummaryError::TooLarge { what })
}

fn put_u32(out: &mut Vec<u8>, value: u32) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn put_str(out: &mut Vec<u8>, value: &str) -> Result<(), TraceSummaryError> {
    put_u32(out, count(value.len(), "string")?);
    out.extend_from_slice(value.as_bytes());
    Ok(())
}

/// Writes a count and then every value with `put`.
fn put_all<T>(
    out: &mut Vec<u8>,
    values: &[T],
    mut put: impl FnMut(&mut Vec<u8>, &T),
) -> Result<(), TraceSummaryError> {
    put_u32(out, count(values.len(), "column")?);
    for value in values {
        put(out, value);
    }
    Ok(())
}

fn put_u32s(out: &mut Vec<u8>, values: &[u32]) -> Result<(), TraceSummaryError> {
    put_all(out, values, |out, value| put_u32(out, *value))
}

fn put_opt<T: Copy>(out: &mut Vec<u8>, value: Option<T>, put: impl Fn(&mut Vec<u8>, T)) {
    match value {
        Some(value) => {
            out.push(1);
            put(out, value);
        }
        None => out.push(0),
    }
}

fn put_str_column(out: &mut Vec<u8>, column: &StrColumn) -> Result<(), TraceSummaryError> {
    let (data, offsets) = column.parts();
    put_u32s(out, offsets)?;
    put_str(out, data)
}

fn put_opt_str_column(out: &mut Vec<u8>, column: &OptStrColumn) -> Result<(), TraceSummaryError> {
    let (values, present) = column.parts();
    put_str_column(out, values)?;
    put_all(out, present, |out, flag| out.push(u8::from(*flag)))
}

fn put_list<T: Copy>(
    out: &mut Vec<u8>,
    column: &ListColumn<T>,
    put: impl FnMut(&mut Vec<u8>, &T),
) -> Result<(), TraceSummaryError> {
    put_u32s(out, column.offsets())?;
    put_all(out, column.values(), put)
}

fn put_dict(out: &mut Vec<u8>, dict: &Dict) -> Result<(), TraceSummaryError> {
    put_u32(out, count(dict.len(), "dictionary")?);
    for value in dict.values() {
        put_str(out, value)?;
    }
    Ok(())
}

fn put_i64(out: &mut Vec<u8>, value: i64) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn put_u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn put_f64(out: &mut Vec<u8>, value: f64) {
    out.extend_from_slice(&value.to_bits().to_le_bytes());
}

fn put_spans(out: &mut Vec<u8>, spans: &SpanColumns) -> Result<(), TraceSummaryError> {
    put_str_column(out, &spans.span_id)?;
    put_opt_str_column(out, &spans.parent_span_id)?;
    put_u32s(out, &spans.trace)?;
    put_u32s(out, &spans.name)?;
    put_u32s(out, &spans.span_type)?;
    put_u32s(out, &spans.model)?;
    put_all(out, &spans.status, |out, status| out.push(*status as u8))?;
    put_all(out, &spans.start_ns, |out, value| put_i64(out, *value))?;
    put_all(out, &spans.end_ns, |out, value| {
        put_opt(out, *value, put_i64)
    })?;
    put_all(out, &spans.cost_usd, |out, value| {
        put_opt(out, *value, put_f64)
    })?;
    put_all(out, &spans.tokens, |out, value| {
        put_opt(out, *value, put_u64)
    })?;
    put_list(out, &spans.tags, |out, id| put_u32(out, *id))?;
    put_list(out, &spans.scores, |out, (name, value)| {
        put_u32(out, *name);
        put_f64(out, *value);
    })?;
    put_opt_str_column(out, &spans.error)?;
    put_all(out, &spans.root_candidate, |out, flag| {
        out.push(u8::from(*flag))
    })
}

fn put_traces(out: &mut Vec<u8>, traces: &TraceColumns) -> Result<(), TraceSummaryError> {
    put_str_column(out, &traces.trace_id)?;
    put_list(out, &traces.spans, |out, span| put_u32(out, *span))?;
    put_u32s(out, &traces.root)?;
    put_all(out, &traces.start_ns, |out, value| put_i64(out, *value))?;
    put_all(out, &traces.end_ns, |out, value| {
        put_opt(out, *value, put_i64)
    })?;
    put_all(out, &traces.status, |out, status| out.push(*status as u8))?;
    put_u32s(out, &traces.span_count)?;
    put_u32s(out, &traces.error_count)?;
    put_all(out, &traces.tokens, |out, value| {
        put_opt(out, *value, put_u64)
    })?;
    put_all(out, &traces.cost_usd, |out, value| {
        put_opt(out, *value, put_f64)
    })?;
    put_list(out, &traces.models, |out, id| put_u32(out, *id))?;
    put_list(out, &traces.tags, |out, id| put_u32(out, *id))?;
    put_list(out, &traces.span_types, |out, id| put_u32(out, *id))?;
    put_list(out, &traces.scores, |out, stat| {
        put_u32(out, stat.name);
        put_f64(out, stat.min);
        put_f64(out, stat.max);
        put_u32(out, stat.count);
    })?;
    put_all(out, &traces.first_error, |out, value| {
        put_opt(out, *value, put_u32)
    })
}

fn put_preview(out: &mut Vec<u8>, preview: &Option<Preview>) -> Result<(), TraceSummaryError> {
    match preview {
        Some(preview) => {
            out.push(if preview.truncated {
                PREVIEW_CUT
            } else {
                PREVIEW_FULL
            });
            put_str(out, &preview.text)
        }
        None => {
            out.push(PREVIEW_ABSENT);
            Ok(())
        }
    }
}

fn put_previews(
    out: &mut Vec<u8>,
    spans: &[u32],
    values: &[SpanPreviews],
) -> Result<(), TraceSummaryError> {
    put_u32s(out, spans)?;
    put_u32(out, count(values.len(), "previews")?);
    for previews in values {
        put_preview(out, &previews.input)?;
        put_preview(out, &previews.output)?;
    }
    Ok(())
}

/// A bounded cursor over decoded bytes.
struct Reader<'a> {
    bytes: &'a [u8],
    position: usize,
}

impl<'a> Reader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, position: 0 }
    }

    fn remaining(&self) -> usize {
        self.bytes.len().saturating_sub(self.position)
    }

    fn rest(&self) -> &'a [u8] {
        self.bytes.get(self.position..).unwrap_or(&[])
    }

    fn take(&mut self, len: usize, what: &'static str) -> Result<&'a [u8], TraceSummaryError> {
        let end = self
            .position
            .checked_add(len)
            .filter(|end| *end <= self.bytes.len())
            .ok_or(TraceSummaryError::Truncated { what })?;
        let slice = &self.bytes[self.position..end];
        self.position = end;
        Ok(slice)
    }

    fn array<const N: usize>(&mut self, what: &'static str) -> Result<[u8; N], TraceSummaryError> {
        self.take(N, what)?
            .try_into()
            .map_err(|_| TraceSummaryError::Truncated { what })
    }

    fn u8(&mut self, what: &'static str) -> Result<u8, TraceSummaryError> {
        Ok(self.array::<1>(what)?[0])
    }

    fn u32(&mut self, what: &'static str) -> Result<u32, TraceSummaryError> {
        Ok(u32::from_le_bytes(self.array(what)?))
    }

    fn u64(&mut self, what: &'static str) -> Result<u64, TraceSummaryError> {
        Ok(u64::from_le_bytes(self.array(what)?))
    }

    fn i64(&mut self, what: &'static str) -> Result<i64, TraceSummaryError> {
        Ok(i64::from_le_bytes(self.array(what)?))
    }

    fn f64(&mut self, what: &'static str) -> Result<f64, TraceSummaryError> {
        Ok(f64::from_bits(self.u64(what)?))
    }

    fn string(&mut self, what: &'static str) -> Result<String, TraceSummaryError> {
        let len = self.u32(what)? as usize;
        let bytes = self.take(len, what)?;
        String::from_utf8(bytes.to_vec()).map_err(|_| TraceSummaryError::Invalid { what })
    }

    fn bool(&mut self, what: &'static str) -> Result<bool, TraceSummaryError> {
        match self.u8(what)? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(TraceSummaryError::Invalid { what }),
        }
    }

    fn opt<T>(
        &mut self,
        what: &'static str,
        get: impl FnOnce(&mut Self) -> Result<T, TraceSummaryError>,
    ) -> Result<Option<T>, TraceSummaryError> {
        if self.bool(what)? {
            Ok(Some(get(self)?))
        } else {
            Ok(None)
        }
    }

    fn status(&mut self, what: &'static str) -> Result<Status, TraceSummaryError> {
        Status::from_byte(self.u8(what)?).ok_or(TraceSummaryError::Invalid { what })
    }
}

/// Reads a count and then that many values; `min_size` is the fewest bytes
/// one value takes, which bounds the count before allocating.
fn get_all<'a, T>(
    reader: &mut Reader<'a>,
    min_size: usize,
    what: &'static str,
    mut get: impl FnMut(&mut Reader<'a>) -> Result<T, TraceSummaryError>,
) -> Result<Vec<T>, TraceSummaryError> {
    let len = reader.u32(what)? as usize;
    if len.saturating_mul(min_size) > reader.remaining() {
        return Err(TraceSummaryError::Truncated { what });
    }
    let mut values = Vec::with_capacity(len);
    for _ in 0..len {
        values.push(get(reader)?);
    }
    Ok(values)
}

fn get_u32s(reader: &mut Reader<'_>, what: &'static str) -> Result<Vec<u32>, TraceSummaryError> {
    get_all(reader, 4, what, |reader| reader.u32(what))
}

fn get_str_column(
    reader: &mut Reader<'_>,
    what: &'static str,
) -> Result<StrColumn, TraceSummaryError> {
    let offsets = get_u32s(reader, what)?;
    let data = reader.string(what)?;
    StrColumn::from_parts(data, offsets)
}

fn get_opt_str_column(
    reader: &mut Reader<'_>,
    what: &'static str,
) -> Result<OptStrColumn, TraceSummaryError> {
    let values = get_str_column(reader, what)?;
    let present = get_all(reader, 1, what, |reader| reader.bool(what))?;
    OptStrColumn::from_parts(values, present)
}

fn get_list<'a, T: Copy>(
    reader: &mut Reader<'a>,
    min_size: usize,
    what: &'static str,
    get: impl FnMut(&mut Reader<'a>) -> Result<T, TraceSummaryError>,
) -> Result<ListColumn<T>, TraceSummaryError> {
    let offsets = get_u32s(reader, what)?;
    let values = get_all(reader, min_size, what, get)?;
    ListColumn::from_parts(offsets, values)
}

fn get_dict(reader: &mut Reader<'_>) -> Result<Dict, TraceSummaryError> {
    let values = get_all(reader, 4, "dictionary", |reader| {
        reader.string("dictionary")
    })?;
    Dict::from_values(values)
}

fn get_spans(reader: &mut Reader<'_>) -> Result<SpanColumns, TraceSummaryError> {
    Ok(SpanColumns {
        span_id: get_str_column(reader, "span ids")?,
        parent_span_id: get_opt_str_column(reader, "parent span ids")?,
        trace: get_u32s(reader, "span traces")?,
        name: get_u32s(reader, "span names")?,
        span_type: get_u32s(reader, "span types")?,
        model: get_u32s(reader, "span models")?,
        status: get_all(reader, 1, "span statuses", |r| r.status("span status"))?,
        start_ns: get_all(reader, 8, "span starts", |r| r.i64("span start"))?,
        end_ns: get_all(reader, 1, "span ends", |r| {
            r.opt("span end", |r| r.i64("span end"))
        })?,
        cost_usd: get_all(reader, 1, "span costs", |r| {
            r.opt("span cost", |r| r.f64("span cost"))
        })?,
        tokens: get_all(reader, 1, "span tokens", |r| {
            r.opt("span tokens", |r| r.u64("span tokens"))
        })?,
        tags: get_list(reader, 4, "span tags", |r| r.u32("span tag"))?,
        scores: get_list(reader, 12, "span scores", |r| {
            Ok((r.u32("span score name")?, r.f64("span score")?))
        })?,
        error: get_opt_str_column(reader, "span errors")?,
        root_candidate: get_all(reader, 1, "root candidates", |r| r.bool("root candidate"))?,
    })
}

fn get_score_stat(reader: &mut Reader<'_>) -> Result<ScoreStat, TraceSummaryError> {
    Ok(ScoreStat {
        name: reader.u32("score name")?,
        min: reader.f64("score min")?,
        max: reader.f64("score max")?,
        count: reader.u32("score count")?,
    })
}

fn get_traces(reader: &mut Reader<'_>) -> Result<TraceColumns, TraceSummaryError> {
    Ok(TraceColumns {
        trace_id: get_str_column(reader, "trace ids")?,
        spans: get_list(reader, 4, "trace spans", |r| r.u32("trace span"))?,
        root: get_u32s(reader, "trace roots")?,
        start_ns: get_all(reader, 8, "trace starts", |r| r.i64("trace start"))?,
        end_ns: get_all(reader, 1, "trace ends", |r| {
            r.opt("trace end", |r| r.i64("trace end"))
        })?,
        status: get_all(reader, 1, "trace statuses", |r| r.status("trace status"))?,
        span_count: get_u32s(reader, "trace span counts")?,
        error_count: get_u32s(reader, "trace error counts")?,
        tokens: get_all(reader, 1, "trace tokens", |r| {
            r.opt("trace tokens", |r| r.u64("trace tokens"))
        })?,
        cost_usd: get_all(reader, 1, "trace costs", |r| {
            r.opt("trace cost", |r| r.f64("trace cost"))
        })?,
        models: get_list(reader, 4, "trace models", |r| r.u32("trace model"))?,
        tags: get_list(reader, 4, "trace tags", |r| r.u32("trace tag"))?,
        span_types: get_list(reader, 4, "trace span types", |r| r.u32("trace span type"))?,
        scores: get_list(reader, 24, "trace scores", get_score_stat)?,
        first_error: get_all(reader, 1, "first errors", |r| {
            r.opt("first error", |r| r.u32("first error"))
        })?,
    })
}

fn get_preview(reader: &mut Reader<'_>) -> Result<Option<Preview>, TraceSummaryError> {
    let truncated = match reader.u8("preview flag")? {
        PREVIEW_ABSENT => return Ok(None),
        PREVIEW_FULL => false,
        PREVIEW_CUT => true,
        _ => {
            return Err(TraceSummaryError::Invalid {
                what: "preview flag",
            });
        }
    };
    let text = reader.string("preview text")?;
    if text.len() > super::MAX_PREVIEW_BYTES {
        return Err(TraceSummaryError::Invalid {
            what: "preview length",
        });
    }
    Ok(Some(Preview { text, truncated }))
}

fn get_previews(
    reader: &mut Reader<'_>,
) -> Result<(Vec<u32>, Vec<SpanPreviews>), TraceSummaryError> {
    let spans = get_u32s(reader, "preview spans")?;
    let values = get_all(reader, 2, "previews", |reader| {
        Ok(SpanPreviews {
            input: get_preview(reader)?,
            output: get_preview(reader)?,
        })
    })?;
    Ok((spans, values))
}

/// Dictionary id check shared by the validator.
pub(crate) fn id_ok(dict: &Dict, id: u32, allow_none: bool) -> bool {
    (allow_none && id == NO_ID) || (id as usize) < dict.len()
}
