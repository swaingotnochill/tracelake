use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs;
use std::io;
use std::path::Path as FsPath;
use tantivy::collector::{Collector, DocSetCollector, SegmentCollector};
use tantivy::columnar::Column;
use tantivy::query::{Query, QueryParser};
use tantivy::schema::{FAST, OwnedValue, STORED, STRING, Schema, TEXT, Value as TantivyValue};
use tantivy::{
    DocId, Index, IndexWriter, Score, Searcher, SegmentOrdinal, SegmentReader, TantivyDocument,
};
use tempfile::TempDir;
use thiserror::Error;
use tracelake_core::Trace;

/// Format marker and version for the text index container.
const MAGIC: [u8; 8] = *b"TRCTEXT1";

/// Longest text taken from one span field. Prompts and completions can be
/// megabytes, and an unbounded field makes the index larger than the data it
/// describes.
pub const MAX_INDEXED_TEXT_BYTES: usize = 256 * 1024;

/// Longest text query handed to the parser, in bytes.
pub const MAX_TEXT_QUERY_BYTES: usize = 1024;

/// Deepest nesting of parentheses handed to the parser. Its time grows
/// exponentially with the depth: directly nested groups take about twice as
/// long per level, milliseconds at this depth and seconds a dozen levels on.
pub const MAX_TEXT_QUERY_DEPTH: usize = 8;

/// Most opening parentheses in one text query, wherever they stand. The
/// depth is counted the way the parser reads quotes and escapes; this bound
/// holds even if that reading were wrong, since no nesting can be deeper
/// than the number of parentheses.
pub const MAX_TEXT_QUERY_GROUPS: usize = 16;

#[derive(Debug, Error)]
pub enum TextIndexError {
    #[error("text index container is truncated or malformed")]
    Container,

    #[error("text index container checksum mismatch")]
    ChecksumMismatch,

    #[error("text index i/o failed: {0}")]
    Io(#[from] io::Error),

    #[error("tantivy failed: {0}")]
    Tantivy(#[from] tantivy::TantivyError),

    #[error("text query is invalid: {0}")]
    Query(#[from] tantivy::query::QueryParserError),

    #[error("text query is over a limit: {0}")]
    QueryLimit(String),

    #[error("text index file name is not valid utf-8")]
    InvalidName,
}

/// Fast field holding each document's trace ordinal: the trace's position,
/// in order of first appearance, among the traces the index was built from.
/// For a segment this is the trace ordinal of its summary and path index.
pub const TRACE_ORD_FIELD: &str = "trace_ord";

/// Fast field holding each document's span ordinal: the span's position in
/// the traces' spans flattened in order. For a segment this is the span
/// ordinal of its summary and the document id of its path index. Tantivy's
/// own document ids do not follow it (the writer indexes on several threads
/// and merges segments), so a hit is mapped through this field.
pub const SPAN_ORD_FIELD: &str = "span_ord";

struct TextSchema {
    trace_id: tantivy::schema::Field,
    span_id: tantivy::schema::Field,
    trace_ord: tantivy::schema::Field,
    span_ord: tantivy::schema::Field,
    name: tantivy::schema::Field,
    input: tantivy::schema::Field,
    output: tantivy::schema::Field,
    error: tantivy::schema::Field,
    attributes: tantivy::schema::Field,
    schema: Schema,
}

fn text_schema() -> TextSchema {
    let mut builder = Schema::builder();
    let trace_id = builder.add_text_field("trace_id", STRING | STORED);
    let span_id = builder.add_text_field("span_id", STRING | STORED);
    let name = builder.add_text_field("name", TEXT);
    let input = builder.add_text_field("input", TEXT);
    let output = builder.add_text_field("output", TEXT);
    let error = builder.add_text_field("error", TEXT);
    let attributes = builder.add_json_field("attributes", TEXT);
    // The ordinal fields come last: queries address fields by their position
    // in this schema, and indexes written before these fields existed must
    // keep the same positions for the fields they have.
    let trace_ord = builder.add_u64_field(TRACE_ORD_FIELD, FAST);
    let span_ord = builder.add_u64_field(SPAN_ORD_FIELD, FAST);

    TextSchema {
        trace_id,
        span_id,
        trace_ord,
        span_ord,
        name,
        input,
        output,
        error,
        attributes,
        schema: builder.build(),
    }
}

/// Builds a Tantivy index over every span's name, input, output, and error, and
/// serializes it into one object that can be stored beside a segment.
/// A built index that stays open. The hot-store cache holds one of these per
/// namespace and searches it directly, so repeated queries do not rebuild or
/// unpack anything.
pub struct CachedTextIndex {
    _dir: TempDir,
    index: Index,
}

impl CachedTextIndex {
    pub fn index(&self) -> &Index {
        &self.index
    }
}

/// Builds an index in a temporary directory that the result keeps alive.
pub fn build_cached_text_index(traces: &[Trace]) -> Result<CachedTextIndex, TextIndexError> {
    build_cached_text_index_with_paths(traces, None)
}

/// Builds a cached index that stores only the declared attribute paths when
/// `paths` is `Some`. `None` indexes every attribute.
pub fn build_cached_text_index_with_paths(
    traces: &[Trace],
    paths: Option<&BTreeSet<String>>,
) -> Result<CachedTextIndex, TextIndexError> {
    let dir = TempDir::new()?;
    let fields = text_schema();
    let index = Index::create_in_dir(dir.path(), fields.schema.clone())?;
    let mut writer: IndexWriter = index.writer(50_000_000)?;

    let mut trace_ords: HashMap<&str, u64> = HashMap::new();
    let mut span_ord: u64 = 0;
    for trace in traces {
        let next_trace_ord = trace_ords.len() as u64;
        let trace_ord = *trace_ords
            .entry(trace.trace_id.as_str())
            .or_insert(next_trace_ord);
        for span in &trace.spans {
            let ordinals = (trace_ord, span_ord);
            writer.add_document(span_document(
                &fields,
                &trace.trace_id,
                ordinals,
                span,
                paths,
            ))?;
            span_ord += 1;
        }
    }

    writer.commit()?;
    writer.wait_merging_threads()?;

    Ok(CachedTextIndex { _dir: dir, index })
}

/// An empty in-memory text index with the segment index schema, for an
/// index that is kept up to date trace by trace (the hot store's). Its
/// documents carry no meaningful ordinals; search it with
/// [`search_span_ids`].
pub fn create_ram_text_index() -> Index {
    Index::create_in_ram(text_schema().schema)
}

/// Replaces one trace's documents in an index made by
/// [`create_ram_text_index`]: the trace's previous documents are deleted
/// and one document per span in `spans` is added. Nothing is visible until
/// the writer commits. Every attribute is indexed.
pub fn replace_trace_documents(
    writer: &IndexWriter,
    trace_id: &str,
    spans: &[&tracelake_core::Span],
) -> Result<(), TextIndexError> {
    let fields = text_schema();
    writer.delete_term(tantivy::Term::from_field_text(fields.trace_id, trace_id));
    for span in spans {
        writer.add_document(span_document(&fields, trace_id, (0, 0), span, None))?;
    }
    Ok(())
}

/// One span's text document, with its (trace, span) ordinals.
fn span_document(
    fields: &TextSchema,
    trace_id: &str,
    (trace_ord, span_ord): (u64, u64),
    span: &tracelake_core::Span,
    paths: Option<&BTreeSet<String>>,
) -> TantivyDocument {
    let mut document = TantivyDocument::default();
    document.add_text(fields.trace_id, trace_id);
    document.add_text(fields.span_id, span.span_id.clone());
    document.add_u64(fields.trace_ord, trace_ord);
    document.add_u64(fields.span_ord, span_ord);
    document.add_text(fields.name, clip(&span.name));
    document.add_text(
        fields.input,
        span.input.as_ref().map(json_text).unwrap_or_default(),
    );
    document.add_text(
        fields.output,
        span.output.as_ref().map(json_text).unwrap_or_default(),
    );
    document.add_text(
        fields.error,
        span.error
            .clone()
            .map(|error| clip(&error))
            .unwrap_or_default(),
    );
    let attributes = match paths {
        Some(paths) => retain_attribute_paths(&span.attributes, paths),
        None => span.attributes.clone(),
    };
    if let Value::Object(map) = &attributes {
        let object: BTreeMap<String, OwnedValue> = map
            .iter()
            .map(|(key, value)| (key.clone(), OwnedValue::from(value.clone())))
            .collect();
        document.add_object(fields.attributes, object);
    }
    document
}

/// Keeps only the branches of an attribute object that end in a declared
/// path, preserving nesting so `attributes.user.id` stays addressable.
fn retain_attribute_paths(value: &Value, paths: &BTreeSet<String>) -> Value {
    retain_branch(value, "attributes", paths)
}

fn retain_branch(value: &Value, prefix: &str, paths: &BTreeSet<String>) -> Value {
    let Value::Object(map) = value else {
        return Value::Null;
    };
    let mut kept = serde_json::Map::new();
    for (key, child) in map {
        let path = format!("{prefix}.{key}");
        if paths.contains(&path) {
            kept.insert(key.clone(), child.clone());
        } else if paths
            .iter()
            .any(|declared| declared.starts_with(path.as_str()) && declared.len() > path.len())
        {
            let nested = retain_branch(child, &path, paths);
            if !nested.is_null() {
                kept.insert(key.clone(), nested);
            }
        }
    }
    Value::Object(kept)
}

/// Builds a Tantivy index over every span's name, input, output, and error, and
/// serializes it into one object that can be stored beside a segment.
pub fn build_text_index(traces: &[Trace]) -> Result<Vec<u8>, TextIndexError> {
    let cached = build_cached_text_index(traces)?;
    collect_container(cached._dir.path())
}

/// Builds a serialized segment index that stores only declared attribute
/// paths when `paths` is `Some`, or every attribute when it is `None`.
pub fn build_text_index_with_paths(
    traces: &[Trace],
    paths: Option<&BTreeSet<String>>,
) -> Result<Vec<u8>, TextIndexError> {
    let cached = build_cached_text_index_with_paths(traces, paths)?;
    collect_container(cached._dir.path())
}

/// Runs one text query against an open index and returns up to `limit` unique
/// trace ids. The caller re-ranks traces, so score order is not needed.
pub fn search_index(
    index: &Index,
    text_query: &str,
    limit: usize,
) -> Result<Vec<String>, TextIndexError> {
    check_text_query_limits(text_query)?;
    let fields = text_schema();
    let reader = index.reader()?;
    let searcher = reader.searcher();
    let query = text_query_parser(index, &fields).parse_query(text_query)?;
    // Collect documents rather than a top-N document list: one trace can
    // match on several spans, so a document limit would return fewer than
    // `limit` traces.
    let docs = searcher.search(&query, &DocSetCollector)?;

    let mut seen: HashSet<String> = HashSet::new();
    let mut trace_ids = Vec::new();
    for address in docs {
        let document: TantivyDocument = searcher.doc(address)?;
        let Some(value) = document.get_first(fields.trace_id) else {
            continue;
        };
        let Some(trace_id) = value.as_str() else {
            continue;
        };
        if seen.insert(trace_id.to_string()) {
            trace_ids.push(trace_id.to_string());
            if trace_ids.len() >= limit.max(1) {
                break;
            }
        }
    }

    Ok(trace_ids)
}

/// One text hit as ordinals: (trace ordinal, span ordinal). See
/// [`TRACE_ORD_FIELD`] and [`SPAN_ORD_FIELD`].
pub type TextHit = (u32, u32);

/// Unpacks a serialized segment index into `dir` and opens it there. The
/// caller owns `dir` and must keep it until the index is dropped; the
/// opened index can be cached and searched any number of times.
pub fn open_text_index(bytes: &[u8], dir: &FsPath) -> Result<Index, TextIndexError> {
    unpack_container(bytes, dir)?;
    Ok(Index::open_in_dir(dir)?)
}

/// Whether an index carries the ordinal fast fields. Indexes written before
/// they existed do not; search those with [`search_index`] and map the
/// stored trace ids instead.
pub fn has_ordinals(index: &Index) -> bool {
    let schema = index.schema();
    schema.get_field(TRACE_ORD_FIELD).is_ok() && schema.get_field(SPAN_ORD_FIELD).is_ok()
}

/// Parses a text query for one index, after the query limits. Without
/// `path`, bare terms search span name, input, output and error (the same
/// parser as [`search_index`]); with `path` (e.g. `attributes.tool_output`)
/// the query searches that attribute path only, like [`search_path_index`].
/// Parse once per index and reuse the query with [`search_ordinals`] or
/// [`search_span_ids`].
pub fn parse_text_query(
    index: &Index,
    text_query: &str,
    path: Option<&str>,
) -> Result<Box<dyn Query>, TextIndexError> {
    let fields = text_schema();
    match path {
        None => {
            check_text_query_limits(text_query)?;
            Ok(text_query_parser(index, &fields).parse_query(text_query)?)
        }
        Some(path) => {
            let path_query = format!("{path}:{text_query}");
            check_text_query_limits(&path_query)?;
            let parser = QueryParser::for_index(index, vec![fields.attributes]);
            Ok(parser.parse_query(&path_query)?)
        }
    }
}

/// Every document matching `query` as a [`TextHit`], in no particular
/// order, read from the two ordinal fast fields without loading a stored
/// document. `Ok(None)` when the searcher's index predates the ordinal
/// fields; use [`search_span_ids`] then.
pub fn search_ordinals(
    searcher: &Searcher,
    query: &dyn Query,
) -> Result<Option<Vec<TextHit>>, TextIndexError> {
    if !has_ordinals(searcher.index()) {
        return Ok(None);
    }
    Ok(Some(searcher.search(query, &OrdinalCollector)?))
}

/// (trace_id, span_id) of every document matching `query`, read from the
/// stored fields. Works on every index, old or new, but loads one stored
/// document per hit.
pub fn search_span_ids(
    searcher: &Searcher,
    query: &dyn Query,
) -> Result<Vec<(String, String)>, TextIndexError> {
    let fields = text_schema();
    let docs = searcher.search(query, &DocSetCollector)?;
    let mut hits = Vec::with_capacity(docs.len());
    for address in docs {
        let document: TantivyDocument = searcher.doc(address)?;
        let text = |field| {
            document
                .get_first(field)
                .and_then(|value| value.as_str())
                .map(str::to_string)
        };
        if let (Some(trace_id), Some(span_id)) = (text(fields.trace_id), text(fields.span_id)) {
            hits.push((trace_id, span_id));
        }
    }
    Ok(hits)
}

/// Collects (trace ordinal, span ordinal) for every matching document.
struct OrdinalCollector;

/// Per-segment part of [`OrdinalCollector`].
struct OrdinalSegmentCollector {
    trace_ord: Column<u64>,
    span_ord: Column<u64>,
    hits: Vec<TextHit>,
}

impl Collector for OrdinalCollector {
    type Fruit = Vec<TextHit>;
    type Child = OrdinalSegmentCollector;

    fn for_segment(
        &self,
        _segment_local_id: SegmentOrdinal,
        segment: &SegmentReader,
    ) -> tantivy::Result<Self::Child> {
        let fast_fields = segment.fast_fields();
        Ok(OrdinalSegmentCollector {
            trace_ord: fast_fields.u64(TRACE_ORD_FIELD)?,
            span_ord: fast_fields.u64(SPAN_ORD_FIELD)?,
            hits: Vec::new(),
        })
    }

    fn requires_scoring(&self) -> bool {
        false
    }

    fn merge_fruits(&self, segment_fruits: Vec<Vec<TextHit>>) -> tantivy::Result<Vec<TextHit>> {
        Ok(segment_fruits.into_iter().flatten().collect())
    }
}

impl SegmentCollector for OrdinalSegmentCollector {
    type Fruit = Vec<TextHit>;

    fn collect(&mut self, doc: DocId, _score: Score) {
        let trace = self
            .trace_ord
            .first(doc)
            .and_then(|ord| u32::try_from(ord).ok());
        let span = self
            .span_ord
            .first(doc)
            .and_then(|ord| u32::try_from(ord).ok());
        if let (Some(trace), Some(span)) = (trace, span) {
            self.hits.push((trace, span));
        }
    }

    fn harvest(self) -> Vec<TextHit> {
        self.hits
    }
}

/// The parser every text query goes through: Tantivy's query syntax, with a
/// bare term searched in span name, input, output, and error.
fn text_query_parser(index: &Index, fields: &TextSchema) -> QueryParser {
    QueryParser::for_index(
        index,
        vec![fields.name, fields.input, fields.output, fields.error],
    )
}

/// Refuses a text query that is too long or too deeply nested before the
/// parser sees it, with [`TextIndexError::QueryLimit`]. The parser backtracks
/// on nested groups, so without these bounds a short query could keep a
/// thread busy for minutes.
pub fn check_text_query_limits(text_query: &str) -> Result<(), TextIndexError> {
    if text_query.len() > MAX_TEXT_QUERY_BYTES {
        return Err(TextIndexError::QueryLimit(format!(
            "{} bytes, the limit is {MAX_TEXT_QUERY_BYTES}",
            text_query.len()
        )));
    }
    let groups = text_query.matches('(').count();
    if groups > MAX_TEXT_QUERY_GROUPS {
        return Err(TextIndexError::QueryLimit(format!(
            "{groups} opening parentheses, the limit is {MAX_TEXT_QUERY_GROUPS}"
        )));
    }
    let depth = parenthesis_depth(text_query);
    if depth > MAX_TEXT_QUERY_DEPTH {
        return Err(TextIndexError::QueryLimit(format!(
            "parentheses nested {depth} deep, the limit is {MAX_TEXT_QUERY_DEPTH}"
        )));
    }

    Ok(())
}

/// Deepest nesting of parentheses in a text query, read as the parser reads
/// it: a backslash makes the next character literal, and a parenthesis
/// inside a quoted phrase is text.
fn parenthesis_depth(text_query: &str) -> usize {
    let mut depth = 0usize;
    let mut deepest = 0usize;
    let mut quote: Option<char> = None;
    let mut characters = text_query.chars();

    while let Some(character) = characters.next() {
        match (character, quote) {
            ('\\', _) => {
                characters.next();
            }
            ('"' | '\'', None) => quote = Some(character),
            (_, Some(open)) if character == open => quote = None,
            ('(', None) => {
                depth += 1;
                deepest = deepest.max(depth);
            }
            (')', None) => depth = depth.saturating_sub(1),
            _ => {}
        }
    }

    deepest
}

/// Checks that a text query parses, against the text schema alone and without
/// reading any index. A query that passes here parses the same way against
/// every hot and segment index, so a caller can reject a malformed query
/// once, before it touches data. A syntax problem comes back as
/// [`TextIndexError::Query`].
pub fn validate_text_query(text_query: &str) -> Result<(), TextIndexError> {
    check_text_query_limits(text_query)?;
    let fields = text_schema();
    let index = Index::create_in_ram(fields.schema.clone());
    text_query_parser(&index, &fields).parse_query(text_query)?;
    Ok(())
}

/// Runs one text query against a serialized index and returns matching
/// trace_ids, best score first.
pub fn search_text_index(
    bytes: &[u8],
    text_query: &str,
    limit: usize,
) -> Result<Vec<String>, TextIndexError> {
    let dir = TempDir::new()?;
    unpack_container(bytes, dir.path())?;

    let index = Index::open_in_dir(dir.path())?;
    search_index(&index, text_query, limit)
}

/// Searches one JSON path inside an open index. `path` is a full path such as
/// `attributes.tool_output`; the JSON field stores the attribute object. Every
/// matching trace is returned because the final result limit applies to
/// traces, not documents.
pub fn search_path_index(
    index: &Index,
    path: &str,
    text_query: &str,
) -> Result<Vec<String>, TextIndexError> {
    let fields = text_schema();
    let reader = index.reader()?;
    let searcher = reader.searcher();
    let parser = QueryParser::for_index(index, vec![fields.attributes]);
    let path_query = format!("{path}:{text_query}");
    check_text_query_limits(&path_query)?;
    let query = parser.parse_query(&path_query)?;
    let docs = searcher.search(&query, &DocSetCollector)?;

    let mut seen = HashSet::new();
    let mut trace_ids = Vec::new();
    for address in docs {
        let document: TantivyDocument = searcher.doc(address)?;
        let Some(value) = document.get_first(fields.trace_id) else {
            continue;
        };
        let Some(trace_id) = value.as_str() else {
            continue;
        };
        if seen.insert(trace_id.to_string()) {
            trace_ids.push(trace_id.to_string());
        }
    }
    Ok(trace_ids)
}

/// Searches one path in a serialized segment text index.
pub fn search_path_text_index(
    bytes: &[u8],
    path: &str,
    text_query: &str,
) -> Result<Vec<String>, TextIndexError> {
    let dir = TempDir::new()?;
    unpack_container(bytes, dir.path())?;
    let index = Index::open_in_dir(dir.path())?;
    search_path_index(&index, path, text_query)
}

fn clip(text: &str) -> String {
    utf8_prefix(text, MAX_INDEXED_TEXT_BYTES).to_string()
}

/// The longest prefix within `max_bytes`, ending on a UTF-8 boundary.
fn utf8_prefix(text: &str, max_bytes: usize) -> &str {
    if text.len() <= max_bytes {
        return text;
    }
    let mut end = max_bytes;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

/// Flattens every string in a JSON value so a prompt nested in an object is
/// still searchable by its words.
fn json_text(value: &Value) -> String {
    let mut out = String::new();
    push_json_text(value, &mut out);
    out
}

fn push_json_text(value: &Value, out: &mut String) {
    if out.len() >= MAX_INDEXED_TEXT_BYTES {
        return;
    }

    match value {
        Value::String(text) => {
            let remaining = MAX_INDEXED_TEXT_BYTES - out.len();
            if text.len() < remaining && text.len() < MAX_INDEXED_TEXT_BYTES {
                out.push_str(text);
                out.push(' ');
            } else {
                out.push_str(utf8_prefix(text, remaining));
            }
        }
        Value::Array(items) => {
            for item in items {
                if out.len() >= MAX_INDEXED_TEXT_BYTES {
                    break;
                }
                push_json_text(item, out);
            }
        }
        Value::Object(map) => {
            for value in map.values() {
                if out.len() >= MAX_INDEXED_TEXT_BYTES {
                    break;
                }
                push_json_text(value, out);
            }
        }
        _ => {}
    }
}

fn collect_container(root: &FsPath) -> Result<Vec<u8>, TextIndexError> {
    let mut files: Vec<(String, Vec<u8>)> = Vec::new();
    collect_files(root, root, &mut files)?;
    files.sort_by(|a, b| a.0.cmp(&b.0));

    let mut out = Vec::new();
    out.extend_from_slice(&MAGIC);
    out.extend_from_slice(&(files.len() as u32).to_le_bytes());

    for (name, bytes) in &files {
        let name_len = u16::try_from(name.len()).map_err(|_| TextIndexError::Container)?;
        let bytes_len = u32::try_from(bytes.len()).map_err(|_| TextIndexError::Container)?;
        out.extend_from_slice(&name_len.to_le_bytes());
        out.extend_from_slice(name.as_bytes());
        out.extend_from_slice(&bytes_len.to_le_bytes());
        out.extend_from_slice(bytes);
    }

    let checksum = crc32fast::hash(&out);
    out.extend_from_slice(&checksum.to_le_bytes());

    Ok(out)
}

fn collect_files(
    root: &FsPath,
    dir: &FsPath,
    files: &mut Vec<(String, Vec<u8>)>,
) -> Result<(), TextIndexError> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        let file_type = entry.file_type()?;

        if file_type.is_dir() {
            collect_files(root, &path, files)?;
            continue;
        }
        if !file_type.is_file() {
            continue;
        }

        let name = path
            .strip_prefix(root)
            .map_err(|_| TextIndexError::Container)?
            .to_string_lossy()
            .to_string();
        if name.ends_with(".lock") {
            continue;
        }

        files.push((name, fs::read(&path)?));
    }

    Ok(())
}

/// An index object is written at query time, so a crafted name must not escape
/// the temporary directory.
fn safe_relative(name: &str) -> Result<&FsPath, TextIndexError> {
    let path = FsPath::new(name);
    if path.is_absolute()
        || !path
            .components()
            .all(|component| matches!(component, std::path::Component::Normal(_)))
    {
        return Err(TextIndexError::InvalidName);
    }

    Ok(path)
}

fn unpack_container(bytes: &[u8], root: &FsPath) -> Result<(), TextIndexError> {
    if bytes.len() < MAGIC.len() + 4 + 4 {
        return Err(TextIndexError::Container);
    }
    if bytes[..MAGIC.len()] != MAGIC {
        return Err(TextIndexError::Container);
    }

    let body = &bytes[..bytes.len() - 4];
    let expected = u32::from_le_bytes(
        bytes[bytes.len() - 4..]
            .try_into()
            .map_err(|_| TextIndexError::Container)?,
    );
    if crc32fast::hash(body) != expected {
        return Err(TextIndexError::ChecksumMismatch);
    }

    let mut pos = MAGIC.len();
    let file_count = u32::from_le_bytes(
        body.get(pos..pos + 4)
            .ok_or(TextIndexError::Container)?
            .try_into()
            .map_err(|_| TextIndexError::Container)?,
    ) as usize;
    pos += 4;

    for _ in 0..file_count {
        let name_len = u16::from_le_bytes(
            body.get(pos..pos + 2)
                .ok_or(TextIndexError::Container)?
                .try_into()
                .map_err(|_| TextIndexError::Container)?,
        ) as usize;
        pos += 2;
        let name = body
            .get(pos..pos + name_len)
            .ok_or(TextIndexError::Container)?;
        let name = std::str::from_utf8(name).map_err(|_| TextIndexError::InvalidName)?;
        pos += name_len;

        let bytes_len = u32::from_le_bytes(
            body.get(pos..pos + 4)
                .ok_or(TextIndexError::Container)?
                .try_into()
                .map_err(|_| TextIndexError::Container)?,
        ) as usize;
        pos += 4;
        let file = body
            .get(pos..pos + bytes_len)
            .ok_or(TextIndexError::Container)?;
        pos += bytes_len;

        let path = root.join(safe_relative(name)?);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(path, file)?;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{TimeZone, Utc};
    use serde_json::json;
    use tracelake_core::{Span, SpanStatus, SpanType};

    fn span(trace_id: &str, span_id: &str, input: &str, output: &str, error: Option<&str>) -> Span {
        Span {
            tenant_id: "tenant-1".to_string(),
            namespace: "default".to_string(),
            trace_id: trace_id.to_string(),
            span_id: span_id.to_string(),
            parent_span_id: None,
            span_type: SpanType::Llm,
            name: "completion".to_string(),
            start_time: Utc.with_ymd_and_hms(2026, 10, 1, 12, 0, 0).unwrap(),
            end_time: None,
            status: SpanStatus::Ok,
            attributes: Value::Null,
            input: Some(json!({ "prompt": input })),
            output: Some(json!({ "text": output })),
            tokens: None,
            cost_usd: None,
            model: None,
            provider: None,
            error: error.map(str::to_string),
            tags: Vec::new(),
            scores: Vec::new(),
        }
    }

    fn trace(trace_id: &str, spans: Vec<Span>) -> Trace {
        Trace {
            tenant_id: "tenant-1".to_string(),
            namespace: "default".to_string(),
            trace_id: trace_id.to_string(),
            spans,
        }
    }

    #[test]
    fn hits_map_to_trace_and_span_ordinals() {
        let mut tooled = span("b", "s3", "", "", None);
        tooled.attributes = json!({ "tool_output": "refund issued" });
        let traces = vec![
            trace("b", vec![span("b", "s1", "refund please", "", None)]),
            trace("a", vec![span("a", "s1", "hello", "refund done", None)]),
            trace(
                "b",
                vec![span("b", "s2", "", "", Some("refund failed")), tooled],
            ),
        ];
        let bytes = build_text_index(&traces).expect("index builds");
        let dir = TempDir::new().expect("temp dir");
        let index = open_text_index(&bytes, dir.path()).expect("index opens");
        assert!(has_ordinals(&index));
        let searcher = index.reader().expect("reader").searcher();

        let query = parse_text_query(&index, "refund", None).expect("query parses");
        let mut hits = search_ordinals(&searcher, query.as_ref())
            .expect("search")
            .expect("ordinals");
        hits.sort();
        // "b" is trace 0 wherever it appears; span ordinals follow the
        // flattened order b/s1, a/s1, b/s2, b/s3.
        assert_eq!(hits, vec![(0, 0), (0, 2), (1, 1)]);

        let query = parse_text_query(&index, "issued", Some("attributes.tool_output"))
            .expect("path query parses");
        assert_eq!(
            search_ordinals(&searcher, query.as_ref()).expect("search"),
            Some(vec![(0, 3)])
        );
        assert_eq!(
            search_span_ids(&searcher, query.as_ref()).expect("search"),
            vec![("b".to_string(), "s3".to_string())]
        );
        assert!(parse_text_query(&index, &"(".repeat(40), None).is_err());
    }

    #[test]
    fn an_index_without_ordinal_fields_falls_back_to_stored_ids() {
        let mut builder = Schema::builder();
        let trace_id = builder.add_text_field("trace_id", STRING | STORED);
        let span_id = builder.add_text_field("span_id", STRING | STORED);
        let name = builder.add_text_field("name", TEXT);
        builder.add_text_field("input", TEXT);
        builder.add_text_field("output", TEXT);
        builder.add_text_field("error", TEXT);
        builder.add_json_field("attributes", TEXT);
        let index = Index::create_in_ram(builder.build());
        let mut writer: IndexWriter = index.writer(15_000_000).expect("writer");
        let mut document = TantivyDocument::default();
        document.add_text(trace_id, "old-trace");
        document.add_text(span_id, "old-span");
        document.add_text(name, "legacy completion");
        writer.add_document(document).expect("add");
        writer.commit().expect("commit");

        assert!(!has_ordinals(&index));
        let searcher = index.reader().expect("reader").searcher();
        let query = parse_text_query(&index, "legacy", None).expect("query parses");
        assert_eq!(
            search_ordinals(&searcher, query.as_ref()).expect("search"),
            None
        );
        assert_eq!(
            search_span_ids(&searcher, query.as_ref()).expect("search"),
            vec![("old-trace".to_string(), "old-span".to_string())]
        );
        assert_eq!(
            search_index(&index, "legacy", 10).expect("old search"),
            vec!["old-trace".to_string()]
        );
    }

    #[test]
    fn a_json_attribute_path_is_searchable() {
        let mut attributed = span("trace-attr", "s1", "", "", None);
        attributed.attributes = json!({
            "tool_output": "Tool timeout after 30s",
            "nested": { "user": { "id": "u1" } }
        });
        let traces = vec![trace("trace-attr", vec![attributed])];
        let bytes = build_text_index(&traces).expect("index builds");

        assert_eq!(
            search_path_text_index(&bytes, "attributes.tool_output", "timeout")
                .expect("path search"),
            vec!["trace-attr".to_string()]
        );
        assert_eq!(
            search_path_text_index(&bytes, "attributes.nested.user.id", "u1")
                .expect("nested path search"),
            vec!["trace-attr".to_string()]
        );
    }

    #[test]
    fn a_round_trip_finds_prompts_outputs_and_errors() {
        let traces = vec![
            trace(
                "trace-hallucination",
                vec![span(
                    "trace-hallucination",
                    "s1",
                    "Does the answer hallucinate a refund policy?",
                    "The agent invented a 90 day window.",
                    None,
                )],
            ),
            trace(
                "trace-timeout",
                vec![span(
                    "trace-timeout",
                    "s1",
                    "Call the billing tool",
                    "",
                    Some("tool timeout after 30s"),
                )],
            ),
        ];

        let bytes = build_text_index(&traces).expect("index builds");
        assert_eq!(bytes[..MAGIC.len()], MAGIC);

        let hits = search_text_index(&bytes, "hallucinate", 10).expect("search runs");
        assert_eq!(hits, vec!["trace-hallucination".to_string()]);

        let hits = search_text_index(&bytes, "timeout", 10).expect("search runs");
        assert_eq!(hits, vec!["trace-timeout".to_string()]);

        let hits = search_text_index(&bytes, "refund", 10).expect("search runs");
        assert_eq!(hits, vec!["trace-hallucination".to_string()]);

        let hits = search_text_index(&bytes, "nonexistentterm", 10).expect("search runs");
        assert!(hits.is_empty());
    }

    #[test]
    fn a_trace_with_many_matching_spans_is_returned_once_and_limited() {
        let spans: Vec<Span> = (0..5)
            .map(|index| {
                span(
                    "trace-many",
                    &format!("s{index}"),
                    "refund policy question",
                    "",
                    None,
                )
            })
            .collect();
        let traces = vec![trace("trace-many", spans)];

        let bytes = build_text_index(&traces).unwrap();
        let hits = search_text_index(&bytes, "refund", 10).unwrap();

        assert_eq!(hits, vec!["trace-many".to_string()]);
        assert_eq!(search_text_index(&bytes, "refund", 1).unwrap().len(), 1);
    }

    /// Queries the parser refuses: an apostrophe, an unknown field, unbalanced
    /// quotes and brackets, a dangling operator, and only-negative terms.
    const INVALID_TEXT_QUERIES: [&str; 10] = [
        "it's",
        "apply-patch: upstream",
        "\"refund",
        "(refund",
        "refund AND",
        "foo:",
        "[1]",
        "---",
        "NOT refund",
        "nosuch:refund",
    ];

    /// Queries the parser accepts, special characters included.
    const VALID_TEXT_QUERIES: [&str; 12] = [
        "refund",
        "refund policy",
        "refund AND policy",
        "+refund -policy",
        "\"refund policy\"",
        "(refund OR invoice) AND policy",
        "input:refund",
        "apply-patch",
        "foo\\:bar",
        "\\-\\-\\-",
        "",
        "*",
    ];

    #[test]
    fn parenthesis_depth_follows_quotes_and_escapes() {
        for (query, depth) in [
            ("refund", 0),
            ("(refund)", 1),
            ("(a OR (b AND (c)))", 3),
            ("(a) (b) (c)", 1),
            ("((((((((a))))))))", 8),
            ("((((a", 4),
            // Quoted and escaped parentheses are text, not groups.
            ("\"((((a))))\"", 0),
            ("'((((a))))'", 0),
            ("\\(\\(\\(a", 0),
            ("(\"(\" (b))", 2),
            ("(a \\\\(b))", 2),
        ] {
            assert_eq!(parenthesis_depth(query), depth, "{query:?}");
        }
    }

    #[test]
    fn a_text_query_over_a_limit_is_refused_before_it_is_parsed() {
        let nested = |depth: usize| format!("{}refund{}", "(".repeat(depth), ")".repeat(depth));
        let index = build_cached_text_index(&[trace(
            "trace-1",
            vec![span("trace-1", "span-a", "refund policy", "ok", None)],
        )])
        .expect("index should build");

        // At each limit a query is still parsed and searched.
        let longest = format!("refund {}", "a".repeat(MAX_TEXT_QUERY_BYTES - 7));
        let flat_groups = "(refund) ".repeat(MAX_TEXT_QUERY_GROUPS);
        for query in [nested(MAX_TEXT_QUERY_DEPTH), longest, flat_groups] {
            validate_text_query(&query).expect("a query at the limit should parse");
            assert_eq!(
                search_index(index.index(), &query, usize::MAX).expect("search"),
                ["trace-1"],
                "{query:?}"
            );
        }

        // One step over, every entry point refuses without parsing: a query
        // nested this deep would otherwise not come back in minutes.
        let too_long = "a".repeat(MAX_TEXT_QUERY_BYTES + 1);
        let too_many_groups = "(refund) ".repeat(MAX_TEXT_QUERY_GROUPS + 1);
        let hidden_closes = "(\\) ".repeat(MAX_TEXT_QUERY_GROUPS + 1);
        for query in [
            nested(MAX_TEXT_QUERY_DEPTH + 1),
            nested(64),
            "(".repeat(64),
            too_long,
            too_many_groups,
            hidden_closes,
        ] {
            assert!(
                matches!(
                    check_text_query_limits(&query),
                    Err(TextIndexError::QueryLimit(_))
                ),
                "{query:?}"
            );
            assert!(matches!(
                validate_text_query(&query),
                Err(TextIndexError::QueryLimit(_))
            ));
            assert!(matches!(
                search_index(index.index(), &query, usize::MAX),
                Err(TextIndexError::QueryLimit(_))
            ));
            assert!(matches!(
                search_path_index(index.index(), "attributes.note", &query),
                Err(TextIndexError::QueryLimit(_))
            ));
        }
    }

    #[test]
    fn validation_agrees_with_a_search_over_a_real_index() {
        let index = build_cached_text_index(&[trace(
            "trace-1",
            vec![span(
                "trace-1",
                "span-a",
                "refund policy for apply-patch",
                "ok",
                None,
            )],
        )])
        .expect("index should build");

        for query in INVALID_TEXT_QUERIES {
            assert!(
                matches!(validate_text_query(query), Err(TextIndexError::Query(_))),
                "{query:?} should be refused"
            );
            assert!(
                matches!(
                    search_index(index.index(), query, usize::MAX),
                    Err(TextIndexError::Query(_))
                ),
                "{query:?} should fail the same way in a search"
            );
        }
        for query in VALID_TEXT_QUERIES {
            validate_text_query(query).expect("query should parse");
            search_index(index.index(), query, usize::MAX).expect("query should search");
        }
    }

    #[test]
    fn bare_words_are_or_ed_phrases_need_order_and_long_tokens_are_dropped() {
        let long_word = "a".repeat(40);
        let index = build_cached_text_index(&[
            trace(
                "trace-1",
                vec![span("trace-1", "span-a", "quick brown fox", "ok", None)],
            ),
            trace(
                "trace-2",
                vec![span("trace-2", "span-a", &long_word, "brown", None)],
            ),
        ])
        .expect("index should build");
        let find = |query: &str| {
            let mut found = search_index(index.index(), query, usize::MAX).expect("search");
            found.sort();
            found
        };

        assert_eq!(find("quick brown"), ["trace-1", "trace-2"]);
        assert_eq!(find("quick AND brown"), ["trace-1"]);
        assert_eq!(find("\"quick brown\""), ["trace-1"]);
        assert!(find("\"brown quick\"").is_empty());
        assert_eq!(find("QUICK"), ["trace-1"]);
        // A token of 40 bytes or more is neither indexed nor searched.
        assert!(find(&long_word).is_empty());
        assert!(find("\\-\\-\\-").is_empty());
        assert!(find("").is_empty());
    }

    #[test]
    fn an_empty_index_searches_cleanly() {
        let bytes = build_text_index(&[]).unwrap();

        assert!(
            search_text_index(&bytes, "anything", 10)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn a_corrupted_container_is_rejected() {
        let bytes =
            build_text_index(&[trace("t", vec![span("t", "s", "hello", "world", None)])]).unwrap();

        let mut corrupted = bytes.clone();
        let middle = corrupted.len() / 2;
        corrupted[middle] ^= 0xff;
        assert!(matches!(
            search_text_index(&corrupted, "hello", 10),
            Err(TextIndexError::ChecksumMismatch)
        ));

        assert!(matches!(
            search_text_index(&bytes[..bytes.len() - 8], "hello", 10),
            Err(TextIndexError::Container) | Err(TextIndexError::ChecksumMismatch)
        ));
        assert!(matches!(
            search_text_index(b"nope", "hello", 10),
            Err(TextIndexError::Container)
        ));
    }

    #[test]
    fn nested_json_strings_are_indexed() {
        let traces = vec![trace(
            "trace-nested",
            vec![span("trace-nested", "s1", "outer", "", None)],
        )];
        let mut traces = traces;
        traces[0].spans[0].input = Some(json!({
            "messages": [
                { "role": "user", "content": "explain the duplicated charge" }
            ]
        }));

        let bytes = build_text_index(&traces).unwrap();
        let hits = search_text_index(&bytes, "duplicated", 10).unwrap();

        assert_eq!(hits, vec!["trace-nested".to_string()]);
    }

    #[test]
    fn container_names_cannot_escape_the_extraction_directory() {
        assert!(safe_relative("meta.json").is_ok());
        assert!(safe_relative("../escape").is_err());
        assert!(safe_relative("/absolute").is_err());
        assert!(safe_relative("a/../../escape").is_err());
    }

    #[test]
    fn large_fields_are_clipped_not_rejected() {
        let long = "x".repeat(MAX_INDEXED_TEXT_BYTES + 10_000);
        let traces = vec![trace(
            "trace-long",
            vec![span("trace-long", "s1", &long, "", None)],
        )];

        let bytes = build_text_index(&traces).expect("oversized fields clip");
        assert!(!bytes.is_empty());
    }

    #[test]
    fn clipping_is_byte_bounded_and_never_copies_an_oversized_json_leaf() {
        let multi_byte = "é".repeat(MAX_INDEXED_TEXT_BYTES);
        let clipped = clip(&multi_byte);
        assert!(clipped.len() <= MAX_INDEXED_TEXT_BYTES);
        assert!(multi_byte.is_char_boundary(clipped.len()));
        assert_eq!(clipped.chars().count(), MAX_INDEXED_TEXT_BYTES / 2);

        let huge_leaf = serde_json::json!({ "body": "🙂".repeat(MAX_INDEXED_TEXT_BYTES) });
        let flattened = json_text(&huge_leaf);
        assert_eq!(flattened.len(), MAX_INDEXED_TEXT_BYTES);
        assert_eq!(flattened.chars().count(), MAX_INDEXED_TEXT_BYTES / 4);
        assert!(
            huge_leaf["body"]
                .as_str()
                .unwrap()
                .is_char_boundary(flattened.len())
        );
    }
}
