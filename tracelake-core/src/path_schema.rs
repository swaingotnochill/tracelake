//! Path grammar, type inference, and the per-namespace path schema.
//!
//! A path addresses one value inside a span's semi-structured JSON. Paths are
//! inferred from writes, typed per segment, and declared only when a caller
//! needs a pinned type, a text index, materialization, or a trace rollup.
//! See `docs/research/adr-path-schema.md`.

use crate::KeyError;
use crate::key::validate_path_segment;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use thiserror::Error;

/// Longest accepted path string in bytes.
pub const MAX_PATH_BYTES: usize = 256;
/// Deepest accepted path.
pub const MAX_PATH_SEGMENTS: usize = 16;
/// Most paths one extraction pass may report.
pub const MAX_EXTRACTED_PATHS: usize = 1_024;
/// Deepest JSON traversal during extraction.
pub const MAX_EXTRACTION_DEPTH: usize = 16;
/// Most paths a namespace schema may hold.
pub const MAX_SCHEMA_PATHS: usize = 10_000;
/// Default bytes of a string value that may enter an index.
pub const DEFAULT_MAX_INDEXED_VALUE_BYTES: usize = 64 * 1024;
/// Hard cap for a declared per-path indexed byte budget.
pub const MAX_INDEXED_VALUE_BYTES: usize = 1024 * 1024;
/// Deepest array nesting accepted in a stored schema.
pub const MAX_TYPE_DEPTH: usize = 4;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
/// A type inferred from, or declared for, one path.
pub enum PathType {
    Bool,
    I64,
    F64,
    Timestamp,
    String,
    Json,
    Array(Box<PathType>),
}

impl PathType {
    /// Whether this type supports ordered comparisons and grouping.
    pub fn is_ordered(&self) -> bool {
        matches!(
            self,
            PathType::Bool | PathType::I64 | PathType::F64 | PathType::Timestamp | PathType::String
        )
    }

    /// Whether this type supports equality and range filters.
    pub fn is_filterable(&self) -> bool {
        match self {
            PathType::Json => false,
            PathType::Array(item) => item.is_filterable(),
            _ => true,
        }
    }

    /// A short stable name for schemas and diagnostics.
    pub fn name(&self) -> String {
        match self {
            PathType::Bool => "bool".to_string(),
            PathType::I64 => "i64".to_string(),
            PathType::F64 => "f64".to_string(),
            PathType::Timestamp => "timestamp".to_string(),
            PathType::String => "string".to_string(),
            PathType::Json => "json".to_string(),
            PathType::Array(item) => format!("[]{}", item.name()),
        }
    }

    /// Parses the stable name form used in schema JSON.
    pub fn parse_name(input: &str) -> Result<Self, PathTypeNameError> {
        if input.is_empty() {
            return Err(PathTypeNameError::Empty);
        }

        let mut rest = input;
        let mut depth = 0;
        while let Some(stripped) = rest.strip_prefix("[]") {
            depth += 1;
            rest = stripped;
            if depth > MAX_TYPE_DEPTH {
                return Err(PathTypeNameError::TooDeep);
            }
        }

        let base = match rest {
            "bool" => PathType::Bool,
            "i64" => PathType::I64,
            "f64" => PathType::F64,
            "timestamp" => PathType::Timestamp,
            "string" => PathType::String,
            "json" => PathType::Json,
            other => return Err(PathTypeNameError::Unknown(other.to_string())),
        };

        Ok((0..depth).fold(base, |item, _| PathType::Array(Box::new(item))))
    }

    /// Array nesting depth; scalars are depth zero.
    pub fn depth(&self) -> usize {
        match self {
            PathType::Array(item) => 1 + item.depth(),
            _ => 0,
        }
    }
}

impl Serialize for PathType {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.name())
    }
}

impl<'de> Deserialize<'de> for PathType {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let name = String::deserialize(deserializer)?;
        PathType::parse_name(&name).map_err(serde::de::Error::custom)
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
/// Why a path type name cannot be parsed.
pub enum PathTypeNameError {
    #[error("path type cannot be empty")]
    Empty,

    #[error("unknown path type '{0}'")]
    Unknown(String),

    #[error("path type is nested deeper than {MAX_TYPE_DEPTH} arrays")]
    TooDeep,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
/// One component of a path.
pub enum PathSegment {
    /// An object key.
    Key(String),
    /// A concrete array position.
    Index(usize),
    /// Any array element.
    Wildcard,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
/// A parsed, canonical path.
pub struct Path {
    segments: Vec<PathSegment>,
}

impl Path {
    /// Parses a path string.
    pub fn parse(input: &str) -> Result<Self, PathError> {
        if input.is_empty() {
            return Err(PathError::Empty);
        }
        if input.len() > MAX_PATH_BYTES {
            return Err(PathError::TooLong);
        }

        let mut parser = Parser::new(input);
        let mut segments = Vec::new();
        let first = parse_bare_key(&mut parser, 0)?;
        segments.push(PathSegment::Key(first));

        while let Some(character) = parser.peek() {
            match character {
                '.' => {
                    parser.bump();
                    let key = parse_bare_key(&mut parser, segments.len())?;
                    segments.push(PathSegment::Key(key));
                }
                '[' => {
                    parser.bump();
                    segments.push(parse_bracket(&mut parser)?);
                }
                _ => {
                    return Err(PathError::TrailingCharacter {
                        character,
                        offset: parser.offset(),
                    });
                }
            }

            if segments.len() > MAX_PATH_SEGMENTS {
                return Err(PathError::TooManySegments);
            }
        }

        Self::from_segments(segments)
    }

    /// Builds a path from already parsed segments.
    pub fn from_segments(segments: Vec<PathSegment>) -> Result<Self, PathError> {
        if segments.is_empty() {
            return Err(PathError::Empty);
        }
        if segments.len() > MAX_PATH_SEGMENTS {
            return Err(PathError::TooManySegments);
        }

        match segments.first() {
            Some(PathSegment::Key(key)) if !key.is_empty() => {}
            Some(PathSegment::Key(_)) => return Err(PathError::EmptyKey { segment: 0 }),
            Some(_) => return Err(PathError::InvalidRoot),
            None => return Err(PathError::Empty),
        }

        for (index, segment) in segments.iter().enumerate() {
            if let PathSegment::Key(key) = segment {
                if key.is_empty() {
                    return Err(PathError::EmptyKey { segment: index });
                }
                if let Some((offset, character)) = key
                    .char_indices()
                    .find(|(_, character)| character.is_control())
                {
                    return Err(PathError::InvalidKeyCharacter { character, offset });
                }
            }
        }

        let path = Self { segments };
        if path.to_string().len() > MAX_PATH_BYTES {
            return Err(PathError::TooLong);
        }
        Ok(path)
    }

    /// The parsed segments.
    pub fn segments(&self) -> &[PathSegment] {
        &self.segments
    }

    /// Number of segments.
    pub fn len(&self) -> usize {
        self.segments.len()
    }

    /// Whether the path has no segments. Parsed paths are never empty.
    pub fn is_empty(&self) -> bool {
        self.segments.is_empty()
    }

    /// Appends one object key.
    pub fn with_key(&self, key: impl Into<String>) -> Result<Self, PathError> {
        let mut segments = self.segments.clone();
        segments.push(PathSegment::Key(key.into()));
        Self::from_segments(segments)
    }

    /// Appends one concrete array position.
    pub fn with_index(&self, index: usize) -> Result<Self, PathError> {
        let mut segments = self.segments.clone();
        segments.push(PathSegment::Index(index));
        Self::from_segments(segments)
    }

    /// Appends one wildcard array position.
    pub fn with_wildcard(&self) -> Result<Self, PathError> {
        let mut segments = self.segments.clone();
        segments.push(PathSegment::Wildcard);
        Self::from_segments(segments)
    }
}

impl fmt::Display for Path {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (index, segment) in self.segments.iter().enumerate() {
            match segment {
                PathSegment::Key(key) if is_bare_key(key) => {
                    if index > 0 {
                        formatter.write_str(".")?;
                    }
                    formatter.write_str(key)?;
                }
                PathSegment::Key(key) => write_bracketed_key(formatter, key)?,
                PathSegment::Index(index) => write!(formatter, "[{index}]")?,
                PathSegment::Wildcard => formatter.write_str("[]")?,
            }
        }
        Ok(())
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
/// Why a path string cannot be parsed.
pub enum PathError {
    #[error("path cannot be empty")]
    Empty,

    #[error("path is longer than {MAX_PATH_BYTES} bytes")]
    TooLong,

    #[error("path has more than {MAX_PATH_SEGMENTS} segments")]
    TooManySegments,

    #[error("path must start with an object key")]
    InvalidRoot,

    #[error("key at segment {segment} is empty")]
    EmptyKey { segment: usize },

    #[error("path segment {segment} must start with a letter or '_'")]
    InvalidSegmentStart { segment: usize },

    #[error("invalid key character '{character}' at byte {offset}")]
    InvalidKeyCharacter { character: char, offset: usize },

    #[error("invalid array index '{index}'")]
    InvalidIndex { index: String },

    #[error("unclosed bracket")]
    UnclosedBracket,

    #[error("unclosed quoted key")]
    UnclosedQuote,

    #[error("invalid quoted key escape '\\{character}'")]
    InvalidEscape { character: char },

    #[error("unexpected character '{character}' at byte {offset}")]
    UnexpectedCharacter { character: char, offset: usize },

    #[error("trailing character '{character}' at byte {offset}")]
    TrailingCharacter { character: char, offset: usize },
}

struct Parser<'a> {
    input: &'a str,
    position: usize,
}

impl<'a> Parser<'a> {
    fn new(input: &'a str) -> Self {
        Self { input, position: 0 }
    }

    fn peek(&self) -> Option<char> {
        self.input[self.position..].chars().next()
    }

    fn bump(&mut self) -> Option<char> {
        let character = self.peek()?;
        self.position += character.len_utf8();
        Some(character)
    }

    fn offset(&self) -> usize {
        self.position
    }
}

fn parse_bare_key(parser: &mut Parser<'_>, segment: usize) -> Result<String, PathError> {
    let start = parser.offset();
    let Some(first) = parser.peek() else {
        return Err(PathError::EmptyKey { segment });
    };
    if !(first.is_ascii_alphabetic() || first == '_') {
        return Err(PathError::InvalidSegmentStart { segment });
    }
    parser.bump();

    while let Some(character) = parser.peek() {
        if character.is_ascii_alphanumeric() || character == '_' || character == '-' {
            parser.bump();
        } else {
            break;
        }
    }

    Ok(parser.input[start..parser.offset()].to_string())
}

fn parse_bracket(parser: &mut Parser<'_>) -> Result<PathSegment, PathError> {
    match parser.peek() {
        Some(']') => {
            parser.bump();
            Ok(PathSegment::Wildcard)
        }
        Some('*') => {
            parser.bump();
            if parser.bump() != Some(']') {
                return Err(PathError::UnclosedBracket);
            }
            Ok(PathSegment::Wildcard)
        }
        Some('"') => {
            let key = parse_quoted_key(parser)?;
            if parser.bump() != Some(']') {
                return Err(PathError::UnclosedBracket);
            }
            Ok(PathSegment::Key(key))
        }
        Some(character) if character.is_ascii_digit() => {
            let start = parser.offset();
            while parser.peek().is_some_and(|next| next.is_ascii_digit()) {
                parser.bump();
            }
            let index = parser.input[start..parser.offset()].to_string();
            if parser.bump() != Some(']') {
                return Err(PathError::UnclosedBracket);
            }
            let parsed = index
                .parse::<usize>()
                .map_err(|_| PathError::InvalidIndex { index })?;
            Ok(PathSegment::Index(parsed))
        }
        Some(character) => Err(PathError::UnexpectedCharacter {
            character,
            offset: parser.offset(),
        }),
        None => Err(PathError::UnclosedBracket),
    }
}

fn parse_quoted_key(parser: &mut Parser<'_>) -> Result<String, PathError> {
    if parser.bump() != Some('"') {
        return Err(PathError::UnclosedQuote);
    }

    let mut key = String::new();
    loop {
        match parser.bump() {
            Some('"') => return Ok(key),
            Some('\\') => match parser.bump() {
                Some('"') => key.push('"'),
                Some('\\') => key.push('\\'),
                Some('n') => key.push('\n'),
                Some('r') => key.push('\r'),
                Some('t') => key.push('\t'),
                Some(character) => return Err(PathError::InvalidEscape { character }),
                None => return Err(PathError::UnclosedQuote),
            },
            Some(character) if character.is_control() => {
                return Err(PathError::InvalidKeyCharacter {
                    character,
                    offset: parser.offset(),
                });
            }
            Some(character) => key.push(character),
            None => return Err(PathError::UnclosedQuote),
        }
    }
}

fn is_bare_key(key: &str) -> bool {
    let mut characters = key.chars();
    let Some(first) = characters.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == '_')
        && characters.all(|character| {
            character.is_ascii_alphanumeric() || character == '_' || character == '-'
        })
}

fn write_bracketed_key(formatter: &mut fmt::Formatter<'_>, key: &str) -> fmt::Result {
    formatter.write_str("[\"")?;
    for character in key.chars() {
        match character {
            '"' => formatter.write_str("\\\"")?,
            '\\' => formatter.write_str("\\\\")?,
            '\n' => formatter.write_str("\\n")?,
            '\r' => formatter.write_str("\\r")?,
            '\t' => formatter.write_str("\\t")?,
            other => formatter.write_str(&other.to_string())?,
        }
    }
    formatter.write_str("\"]")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
/// Bounds for one extraction pass.
pub struct ExtractLimits {
    pub max_depth: usize,
    pub max_paths: usize,
}

impl Default for ExtractLimits {
    fn default() -> Self {
        Self {
            max_depth: MAX_EXTRACTION_DEPTH,
            max_paths: MAX_EXTRACTED_PATHS,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
/// Paths and types observed in one JSON value.
pub struct ExtractedPaths {
    pub paths: BTreeMap<String, PathType>,
    pub truncated: bool,
}

impl ExtractedPaths {
    /// Whether the pass found no typed leaf.
    pub fn is_empty(&self) -> bool {
        self.paths.is_empty()
    }
}

/// Infers the type of one JSON value. `null` has no type.
pub fn infer_value_type(value: &Value) -> Option<PathType> {
    match value {
        Value::Null => None,
        Value::Bool(_) => Some(PathType::Bool),
        Value::Number(number) => {
            if number.is_i64() {
                Some(PathType::I64)
            } else if number.is_u64() {
                // A u64 above i64::MAX would lose precision in f64, so it is
                // kept as JSON and is not typed-indexed.
                Some(PathType::Json)
            } else {
                Some(PathType::F64)
            }
        }
        Value::String(_) => Some(PathType::String),
        Value::Array(items) => {
            let item_type = items
                .iter()
                .filter_map(infer_value_type)
                .reduce(|left, right| merge_types(&left, &right))?;
            Some(PathType::Array(Box::new(item_type)))
        }
        Value::Object(_) => Some(PathType::Json),
    }
}

/// Whether a change only widens a numeric type without losing meaning.
fn is_widening(previous: &PathType, merged: &PathType) -> bool {
    match (previous, merged) {
        (PathType::I64, PathType::F64) => true,
        (PathType::Array(previous), PathType::Array(merged)) => is_widening(previous, merged),
        _ => false,
    }
}

/// The least-widening type that can represent both inputs.
pub fn merge_types(left: &PathType, right: &PathType) -> PathType {
    if left == right {
        return left.clone();
    }

    match (left, right) {
        (PathType::I64, PathType::F64) | (PathType::F64, PathType::I64) => PathType::F64,
        (PathType::Array(left), PathType::Array(right)) => {
            PathType::Array(Box::new(merge_types(left, right)))
        }
        _ => PathType::Json,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
/// Whether a traversal hit a depth or path-count bound.
pub struct VisitedPaths {
    pub truncated: bool,
}

/// Extracts typed paths from one JSON value under `root`.
///
/// Objects are traversed by key. A scalar array records `root` as `[]T`. An
/// object array records leaf paths under `root[]`. Empty arrays and nulls do not
/// establish a type.
pub fn extract_paths(
    root: &str,
    value: &Value,
    limits: &ExtractLimits,
) -> Result<ExtractedPaths, PathError> {
    let mut paths = BTreeMap::new();
    let visited = visit_paths(root, value, limits, |path, value| {
        let Some(path_type) = infer_value_type(value) else {
            return;
        };
        let key = path.to_string();
        match paths.get_mut(&key) {
            Some(existing) => *existing = merge_types(existing, &path_type),
            None => {
                paths.insert(key, path_type);
            }
        }
    })?;

    Ok(ExtractedPaths {
        paths,
        truncated: visited.truncated,
    })
}

/// Walks one JSON value and calls `visit` for every typed leaf or scalar array.
///
/// The visitor is shared by schema inference and the segment path index so the
/// two cannot disagree about which paths exist.
pub fn visit_paths<F>(
    root: &str,
    value: &Value,
    limits: &ExtractLimits,
    mut visit: F,
) -> Result<VisitedPaths, PathError>
where
    F: FnMut(&Path, &Value),
{
    let root = Path::parse(root)?;
    let mut state = VisitState {
        limits: *limits,
        seen: BTreeSet::new(),
        truncated: false,
    };

    if !value.is_null() {
        walk(&root, value, 0, &mut state, &mut visit)?;
    }

    Ok(VisitedPaths {
        truncated: state.truncated,
    })
}

struct VisitState {
    limits: ExtractLimits,
    seen: BTreeSet<String>,
    truncated: bool,
}

impl VisitState {
    fn visit<F>(&mut self, path: &Path, value: &Value, visit: &mut F)
    where
        F: FnMut(&Path, &Value),
    {
        let key = path.to_string();
        if !self.seen.contains(&key) {
            if self.seen.len() >= self.limits.max_paths {
                self.truncated = true;
                return;
            }
            self.seen.insert(key);
        }
        visit(path, value);
    }
}

fn walk<F>(
    path: &Path,
    value: &Value,
    depth: usize,
    state: &mut VisitState,
    visit: &mut F,
) -> Result<(), PathError>
where
    F: FnMut(&Path, &Value),
{
    if state.truncated {
        return Ok(());
    }
    if depth > state.limits.max_depth {
        state.truncated = true;
        return Ok(());
    }

    match value {
        Value::Object(map) => {
            for (key, child) in map {
                if child.is_null() {
                    continue;
                }
                let Ok(child_path) = path.with_key(key) else {
                    state.truncated = true;
                    continue;
                };
                walk(&child_path, child, depth + 1, state, visit)?;
            }
        }
        Value::Array(items) => walk_array(path, value, items, depth, state, visit)?,
        _ => state.visit(path, value, visit),
    }

    Ok(())
}

fn walk_array<F>(
    path: &Path,
    array: &Value,
    items: &[Value],
    depth: usize,
    state: &mut VisitState,
    visit: &mut F,
) -> Result<(), PathError>
where
    F: FnMut(&Path, &Value),
{
    let non_null: Vec<&Value> = items.iter().filter(|item| !item.is_null()).collect();
    if non_null.is_empty() {
        return Ok(());
    }

    // At the longest path the containers inside are not walked, as for an
    // object key that would make the path too long; the array itself still
    // records its scalars.
    let wildcard = path.with_wildcard().ok();
    let mut scalar_count = 0;
    let mut saw_container = false;

    for item in non_null {
        if state.truncated {
            break;
        }
        match item {
            Value::Object(_) | Value::Array(_) => {
                saw_container = true;
                match &wildcard {
                    Some(wildcard) => walk(wildcard, item, depth + 1, state, visit)?,
                    None => state.truncated = true,
                }
            }
            _ => scalar_count += 1,
        }
    }

    if !saw_container || scalar_count > 0 {
        state.visit(path, array, visit);
    }

    Ok(())
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
/// One path's type and index behaviour.
pub struct PathSchema {
    pub path: String,
    pub field_type: PathType,
    #[serde(default = "default_true")]
    pub nullable: bool,
    #[serde(default = "default_true")]
    pub filterable: bool,
    #[serde(default = "default_true")]
    pub sortable: bool,
    #[serde(default = "default_true")]
    pub group_by: bool,
    #[serde(default)]
    pub full_text_search: bool,
    #[serde(default)]
    pub materialize: bool,
    #[serde(default)]
    pub strict: bool,
    #[serde(default)]
    pub declared: bool,
    #[serde(default = "default_max_indexed_bytes")]
    pub max_indexed_bytes: usize,
    #[serde(default = "default_epoch")]
    pub epoch: u32,
    #[serde(default)]
    pub observations: u64,
    #[serde(default)]
    pub conflicts: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rollup: Option<Rollup>,
}

impl PathSchema {
    /// A schema entry for an inferred path.
    pub fn inferred(path: impl Into<String>, field_type: PathType) -> Self {
        let mut schema = Self {
            path: path.into(),
            field_type,
            nullable: true,
            filterable: true,
            sortable: true,
            group_by: true,
            full_text_search: false,
            materialize: false,
            strict: false,
            declared: false,
            max_indexed_bytes: DEFAULT_MAX_INDEXED_VALUE_BYTES,
            epoch: 1,
            observations: 0,
            conflicts: 0,
            rollup: None,
        };
        schema.apply_type_defaults();
        schema
    }

    fn apply_type_defaults(&mut self) {
        if self.declared {
            return;
        }
        let ordered = self.field_type.is_ordered();
        self.filterable = self.field_type.is_filterable();
        self.sortable = ordered;
        self.group_by = ordered;
        if self.field_type == PathType::Json {
            self.materialize = false;
        }
    }
}

fn default_true() -> bool {
    true
}

fn default_epoch() -> u32 {
    1
}

fn default_max_indexed_bytes() -> usize {
    DEFAULT_MAX_INDEXED_VALUE_BYTES
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
/// A computed trace-level value. `source` is a span path.
pub enum Rollup {
    Root { source: String },
    Max { source: String },
    Min { source: String },
    Sum { source: String },
    Count { source: String },
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
/// Optional user declaration for one path. Unspecified flags keep their
/// inferred values.
pub struct PathDeclaration {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub field_type: Option<PathType>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filterable: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sortable: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_by: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub full_text_search: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub materialize: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_indexed_bytes: Option<usize>,
    #[serde(default)]
    pub strict: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rollup: Option<Rollup>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
/// The inferred and declared path schema for one collection.
pub struct NamespaceSchema {
    pub version: u32,
    pub tenant_id: String,
    pub namespace: String,
    pub collection: String,
    pub paths: BTreeMap<String, PathSchema>,
    #[serde(default)]
    pub truncated: bool,
}

impl NamespaceSchema {
    /// An empty schema for one `(tenant, namespace, collection)`.
    pub fn new(
        tenant_id: impl Into<String>,
        namespace: impl Into<String>,
        collection: impl Into<String>,
    ) -> Self {
        Self {
            version: 1,
            tenant_id: tenant_id.into(),
            namespace: namespace.into(),
            collection: collection.into(),
            paths: BTreeMap::new(),
            truncated: false,
        }
    }

    /// Merges one extraction pass into the schema. Returns whether the shape
    /// changed, which is when a caller must persist the new version.
    pub fn observe(&mut self, extracted: &ExtractedPaths) -> Result<bool, PathSchemaError> {
        let mut changed = false;

        if extracted.truncated && !self.truncated {
            self.truncated = true;
            changed = true;
        }

        for (path, observed_type) in &extracted.paths {
            Path::parse(path)?;

            match self.paths.get_mut(path) {
                None => {
                    if self.paths.len() >= MAX_SCHEMA_PATHS {
                        if !self.truncated {
                            self.truncated = true;
                            changed = true;
                        }
                        continue;
                    }
                    let mut schema = PathSchema::inferred(path.clone(), observed_type.clone());
                    schema.observations = 1;
                    self.paths.insert(path.clone(), schema);
                    changed = true;
                }
                Some(existing) => {
                    existing.observations = existing.observations.saturating_add(1);
                    let previous = existing.field_type.clone();
                    let merged = merge_types(&previous, observed_type);
                    if existing.declared {
                        if merged != previous && !is_widening(&previous, &merged) {
                            existing.conflicts = existing.conflicts.saturating_add(1);
                            changed = true;
                        }
                        continue;
                    }
                    if merged != previous {
                        if !is_widening(&previous, &merged) {
                            existing.conflicts = existing.conflicts.saturating_add(1);
                        }
                        existing.field_type = merged;
                        existing.epoch = existing.epoch.saturating_add(1);
                        existing.apply_type_defaults();
                        changed = true;
                    }
                }
            }
        }

        if changed {
            self.version = self.version.saturating_add(1);
        }

        Ok(changed)
    }

    /// One path entry, if it has been observed or declared.
    pub fn path(&self, path: &str) -> Option<&PathSchema> {
        self.paths.get(path)
    }

    /// Declares or updates one path. Unspecified settings keep their inferred
    /// values. Returns whether the shape changed.
    pub fn declare(
        &mut self,
        path: &str,
        declaration: &PathDeclaration,
    ) -> Result<bool, PathSchemaError> {
        let parsed = Path::parse(path)?;
        let Some(PathSegment::Key(root)) = parsed.segments().first() else {
            return Err(PathSchemaError::InvalidRoot {
                path: path.to_string(),
            });
        };
        if root == "trace" {
            let Some(rollup) = &declaration.rollup else {
                return Err(PathSchemaError::InvalidRoot {
                    path: path.to_string(),
                });
            };
            validate_rollup(rollup)?;
        } else if !matches!(root.as_str(), "attributes" | "input" | "output") {
            return Err(PathSchemaError::InvalidRoot {
                path: path.to_string(),
            });
        } else if let Some(rollup) = &declaration.rollup {
            validate_rollup(rollup)?;
        }

        let changed = match self.paths.get_mut(path) {
            Some(existing) => {
                let mut changed = !existing.declared;
                existing.declared = true;
                if declaration.strict && !existing.strict {
                    existing.strict = true;
                    changed = true;
                }
                if let Some(field_type) = &declaration.field_type
                    && &existing.field_type != field_type
                {
                    existing.field_type = field_type.clone();
                    existing.epoch = existing.epoch.saturating_add(1);
                    changed = true;
                }
                changed |= apply_flag(&mut existing.filterable, declaration.filterable);
                changed |= apply_flag(&mut existing.sortable, declaration.sortable);
                changed |= apply_flag(&mut existing.group_by, declaration.group_by);
                changed |= apply_flag(&mut existing.full_text_search, declaration.full_text_search);
                changed |= apply_flag(&mut existing.materialize, declaration.materialize);
                if let Some(max_indexed_bytes) = declaration.max_indexed_bytes
                    && existing.max_indexed_bytes != max_indexed_bytes
                {
                    existing.max_indexed_bytes = max_indexed_bytes;
                    changed = true;
                }
                if existing.rollup != declaration.rollup {
                    existing.rollup = declaration.rollup.clone();
                    changed = true;
                }
                changed
            }
            None => {
                let Some(field_type) = &declaration.field_type else {
                    return Err(PathSchemaError::DeclarationNeedsType {
                        path: path.to_string(),
                    });
                };
                let mut schema = PathSchema::inferred(path, field_type.clone());
                schema.declared = true;
                schema.strict = declaration.strict;
                schema.observations = 0;
                if let Some(value) = declaration.filterable {
                    schema.filterable = value;
                }
                if let Some(value) = declaration.sortable {
                    schema.sortable = value;
                }
                if let Some(value) = declaration.group_by {
                    schema.group_by = value;
                }
                if let Some(value) = declaration.full_text_search {
                    schema.full_text_search = value;
                }
                if let Some(value) = declaration.materialize {
                    schema.materialize = value;
                }
                if let Some(value) = declaration.max_indexed_bytes {
                    schema.max_indexed_bytes = value;
                }
                schema.rollup = declaration.rollup.clone();
                self.paths.insert(path.to_string(), schema);
                true
            }
        };

        if changed {
            self.version = self.version.saturating_add(1);
        }
        Ok(changed)
    }

    /// Checks the stored shape before a segment or reader trusts it.
    pub fn validate_shape(&self) -> Result<(), PathSchemaError> {
        if self.version == 0 {
            return Err(PathSchemaError::ZeroVersion);
        }
        validate_path_segment("tenant_id", &self.tenant_id)?;
        validate_path_segment("namespace", &self.namespace)?;
        validate_path_segment("collection", &self.collection)?;

        if self.paths.len() > MAX_SCHEMA_PATHS {
            return Err(PathSchemaError::TooManyPaths);
        }

        for (key, schema) in &self.paths {
            if key != &schema.path {
                return Err(PathSchemaError::PathMismatch { path: key.clone() });
            }
            Path::parse(key)?;
            if schema.epoch == 0 {
                return Err(PathSchemaError::ZeroEpoch { path: key.clone() });
            }
            if schema.field_type.depth() > MAX_TYPE_DEPTH {
                return Err(PathSchemaError::TypeTooDeep { path: key.clone() });
            }
            if let Some(rollup) = &schema.rollup {
                validate_rollup(rollup)?;
                if !key.starts_with("trace.") {
                    return Err(PathSchemaError::InvalidRollup { path: key.clone() });
                }
            }
            if schema.max_indexed_bytes == 0 || schema.max_indexed_bytes > MAX_INDEXED_VALUE_BYTES {
                return Err(PathSchemaError::InvalidIndexedBytes { path: key.clone() });
            }
        }

        Ok(())
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
/// Why a namespace path schema cannot be trusted or stored.
pub enum PathSchemaError {
    #[error("path is invalid: {0}")]
    Path(#[from] PathError),

    #[error("identifier is not path safe: {0}")]
    Key(#[from] KeyError),

    #[error("schema version must be at least 1")]
    ZeroVersion,

    #[error("schema epoch for '{path}' must be at least 1")]
    ZeroEpoch { path: String },

    #[error("schema holds more than {MAX_SCHEMA_PATHS} paths")]
    TooManyPaths,

    #[error("schema entry '{path}' disagrees with its map key")]
    PathMismatch { path: String },

    #[error("path '{path}' has an invalid indexed byte limit")]
    InvalidIndexedBytes { path: String },

    #[error("path '{path}' has a type nested deeper than {MAX_TYPE_DEPTH} arrays")]
    TypeTooDeep { path: String },

    #[error("new path '{path}' needs a field_type in its declaration")]
    DeclarationNeedsType { path: String },

    #[error("path '{path}' must start with attributes, input, or output, or be a trace rollup")]
    InvalidRoot { path: String },

    #[error("path '{path}' has an invalid rollup")]
    InvalidRollup { path: String },
}

fn validate_rollup(rollup: &Rollup) -> Result<(), PathSchemaError> {
    let source = match rollup {
        Rollup::Root { source }
        | Rollup::Max { source }
        | Rollup::Min { source }
        | Rollup::Sum { source }
        | Rollup::Count { source } => source,
    };
    let parsed = Path::parse(source)?;
    let Some(PathSegment::Key(root)) = parsed.segments().first() else {
        return Err(PathSchemaError::InvalidRollup {
            path: source.clone(),
        });
    };
    if !matches!(root.as_str(), "attributes" | "input" | "output") {
        return Err(PathSchemaError::InvalidRollup {
            path: source.clone(),
        });
    }
    Ok(())
}

fn apply_flag(target: &mut bool, value: Option<bool>) -> bool {
    match value {
        Some(value) if *target != value => {
            *target = value;
            true
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn paths_parse_and_canonicalise() {
        let path = Path::parse(r#"attributes["user.id"].value[0]"#).unwrap();
        assert_eq!(path.to_string(), r#"attributes["user.id"].value[0]"#);
        assert_eq!(path.len(), 4);

        let wildcard = Path::parse("input.messages[*].content").unwrap();
        assert_eq!(wildcard.to_string(), "input.messages[].content");
    }

    #[test]
    fn malformed_paths_are_refused() {
        for input in ["", ".a", "a.", "a..b", "a[", "a[\"x]", "a[abc]"] {
            assert!(Path::parse(input).is_err(), "{input}");
        }

        assert!(
            Path::from_segments(vec![
                PathSegment::Key("root".to_string()),
                PathSegment::Key("bad\nkey".to_string()),
            ])
            .is_err()
        );
    }

    #[test]
    fn quoted_keys_round_trip_escapes() {
        let path = Path::parse(r#"attributes["a\"b\\c"]"#).unwrap();
        assert_eq!(path.to_string(), r#"attributes["a\"b\\c"]"#);
    }

    #[test]
    fn path_types_use_stable_names_in_json() {
        let types = [
            PathType::Bool,
            PathType::I64,
            PathType::F64,
            PathType::Timestamp,
            PathType::String,
            PathType::Json,
            PathType::Array(Box::new(PathType::String)),
            PathType::Array(Box::new(PathType::Array(Box::new(PathType::I64)))),
        ];

        for path_type in types {
            let encoded = serde_json::to_string(&path_type).unwrap();
            assert_eq!(encoded, format!("\"{}\"", path_type.name()));
            assert_eq!(
                serde_json::from_str::<PathType>(&encoded).unwrap(),
                path_type
            );
        }
    }

    #[test]
    fn path_type_names_reject_unknown_and_too_deep_forms() {
        for input in ["", "nope", "[]", "[][][][][]string"] {
            assert!(PathType::parse_name(input).is_err(), "{input}");
        }
    }

    #[test]
    fn a_stored_schema_with_too_deep_a_type_is_refused() {
        let mut schema = NamespaceSchema::new("tenant-1", "default", "spans");
        let mut path = PathSchema::inferred("attributes.deep", PathType::String);
        path.field_type = PathType::Array(Box::new(PathType::Array(Box::new(PathType::Array(
            Box::new(PathType::Array(Box::new(PathType::Array(Box::new(
                PathType::String,
            ))))),
        )))));
        schema.paths.insert(path.path.clone(), path);

        assert!(matches!(
            schema.validate_shape(),
            Err(PathSchemaError::TypeTooDeep { .. })
        ));
    }

    #[test]
    fn objects_are_flattened_and_scalars_are_typed() {
        let extracted = extract_paths(
            "attributes",
            &json!({
                "user": { "id": "u1", "age": 42 },
                "score": 0.5,
                "ok": true,
                "tags": ["a", "b"],
                "messages": [{ "role": "user" }, { "role": "assistant" }]
            }),
            &ExtractLimits::default(),
        )
        .unwrap();

        assert_eq!(
            extracted.paths.get("attributes.user.id"),
            Some(&PathType::String)
        );
        assert_eq!(
            extracted.paths.get("attributes.user.age"),
            Some(&PathType::I64)
        );
        assert_eq!(
            extracted.paths.get("attributes.score"),
            Some(&PathType::F64)
        );
        assert_eq!(extracted.paths.get("attributes.ok"), Some(&PathType::Bool));
        assert_eq!(
            extracted.paths.get("attributes.tags"),
            Some(&PathType::Array(Box::new(PathType::String)))
        );
        assert_eq!(
            extracted.paths.get("attributes.messages[].role"),
            Some(&PathType::String)
        );
    }

    #[test]
    fn mixed_values_widen_to_json() {
        let extracted = extract_paths(
            "attributes",
            &json!({ "value": [1, "two", 3.5] }),
            &ExtractLimits::default(),
        )
        .unwrap();

        assert_eq!(
            extracted.paths.get("attributes.value"),
            Some(&PathType::Array(Box::new(PathType::Json)))
        );
    }

    #[test]
    fn nulls_and_empty_arrays_do_not_establish_a_type() {
        let extracted = extract_paths(
            "attributes",
            &json!({ "a": null, "b": [], "c": [null] }),
            &ExtractLimits::default(),
        )
        .unwrap();

        assert!(extracted.is_empty());
    }

    #[test]
    fn extraction_limits_truncate_instead_of_failing() {
        let limits = ExtractLimits {
            max_depth: 1,
            max_paths: 2,
        };
        let extracted = extract_paths(
            "attributes",
            &json!({ "a": 1, "b": 2, "c": { "d": 3 } }),
            &limits,
        )
        .unwrap();

        assert!(extracted.truncated);
        assert!(extracted.paths.len() <= 2);
    }

    #[test]
    fn observing_paths_versions_and_widens_types() {
        let mut schema = NamespaceSchema::new("tenant-1", "default", "spans");
        let first = extract_paths(
            "attributes",
            &json!({ "score": 1, "user_id": "u1" }),
            &ExtractLimits::default(),
        )
        .unwrap();
        assert!(schema.observe(&first).unwrap());
        assert_eq!(
            schema.path("attributes.score").unwrap().field_type,
            PathType::I64
        );

        let second = extract_paths(
            "attributes",
            &json!({ "score": 1.5 }),
            &ExtractLimits::default(),
        )
        .unwrap();
        assert!(schema.observe(&second).unwrap());
        let score = schema.path("attributes.score").unwrap();
        assert_eq!(score.field_type, PathType::F64);
        assert_eq!(score.epoch, 2);
        assert_eq!(score.conflicts, 0);
        assert_eq!(
            schema.path("attributes.user_id").unwrap().field_type,
            PathType::String
        );
        assert!(schema.version > 2);
    }

    #[test]
    fn incompatible_types_become_json_and_record_a_conflict() {
        let mut schema = NamespaceSchema::new("tenant-1", "default", "spans");
        let first = extract_paths(
            "attributes",
            &json!({ "value": 1 }),
            &ExtractLimits::default(),
        )
        .unwrap();
        schema.observe(&first).unwrap();

        let second = extract_paths(
            "attributes",
            &json!({ "value": "text" }),
            &ExtractLimits::default(),
        )
        .unwrap();
        schema.observe(&second).unwrap();

        let value = schema.path("attributes.value").unwrap();
        assert_eq!(value.field_type, PathType::Json);
        assert_eq!(value.conflicts, 1);
        assert!(!value.filterable);
        assert!(!value.sortable);
        assert!(!value.group_by);
    }

    #[test]
    fn observing_an_unchanged_path_does_not_change_the_version() {
        let mut schema = NamespaceSchema::new("tenant-1", "default", "spans");
        let extracted = extract_paths(
            "attributes",
            &json!({ "user_id": "u1" }),
            &ExtractLimits::default(),
        )
        .unwrap();
        schema.observe(&extracted).unwrap();
        let version = schema.version;

        assert!(!schema.observe(&extracted).unwrap());
        assert_eq!(schema.version, version);
        assert_eq!(schema.path("attributes.user_id").unwrap().observations, 2);
    }

    #[test]
    fn a_declaration_pins_a_type_and_survives_observation() {
        let mut schema = NamespaceSchema::new("tenant-1", "default", "spans");
        let declaration = PathDeclaration {
            field_type: Some(PathType::I64),
            filterable: Some(false),
            strict: true,
            ..PathDeclaration::default()
        };
        assert!(
            schema
                .declare("attributes.score", &declaration)
                .expect("declaration should succeed")
        );

        let observed = extract_paths(
            "attributes",
            &json!({ "score": "text" }),
            &ExtractLimits::default(),
        )
        .unwrap();
        schema.observe(&observed).unwrap();

        let score = schema.path("attributes.score").unwrap();
        assert_eq!(score.field_type, PathType::I64);
        assert!(!score.filterable);
        assert!(score.declared);
        assert!(score.strict);
        assert_eq!(score.conflicts, 1);
    }

    #[test]
    fn a_new_declaration_requires_a_type() {
        let mut schema = NamespaceSchema::new("tenant-1", "default", "spans");
        let error = schema
            .declare("attributes.score", &PathDeclaration::default())
            .expect_err("a new path needs a type");
        assert!(matches!(
            error,
            PathSchemaError::DeclarationNeedsType { .. }
        ));
    }

    #[test]
    fn an_invalid_stored_shape_is_refused() {
        let mut schema = NamespaceSchema::new("tenant-1", "default", "spans");
        schema.paths.insert(
            "attributes.user_id".to_string(),
            PathSchema {
                path: "attributes.user_id".to_string(),
                field_type: PathType::String,
                nullable: true,
                filterable: true,
                sortable: true,
                group_by: true,
                full_text_search: false,
                materialize: false,
                strict: false,
                declared: false,
                max_indexed_bytes: 0,
                epoch: 1,
                observations: 1,
                conflicts: 0,
                rollup: None,
            },
        );

        assert!(matches!(
            schema.validate_shape(),
            Err(PathSchemaError::InvalidIndexedBytes { .. })
        ));
    }
}
