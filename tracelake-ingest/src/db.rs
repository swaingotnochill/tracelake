use chrono::{DateTime, Utc};
use slatedb::object_store::{ObjectStore, memory::InMemory};
use slatedb::{Db, DbIterator, DbReader, WriteBatch};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use tracelake_core::{
    KeyError, Record, Span, TableSchema, Tombstone, TombstoneKey, decode_record_key,
    decode_tombstone_key, encode_record_key, encode_record_tombstone_key, encode_span_storage_key,
    encode_trace_tombstone_key, namespace_prefix, record_prefix, record_tombstone_prefix,
    span_root_prefix, tombstone_root_prefix, trace_prefix, trace_tombstone_prefix,
};

use std::sync::Arc;

use crate::ingest::IngestError;

/// One hot record plus the table coordinates decoded from its key.
#[derive(Debug, Clone, PartialEq)]
pub struct StoredRecord {
    /// Full storage key, used as the compaction watermark.
    pub key: String,
    pub tenant_id: String,
    pub namespace: String,
    pub table: String,
    pub record: Record,
}

/// Thin SlateDB wrapper for writing and reading hot trace spans.
/// Cloning shares the same underlying SlateDB handle.
enum HotHandle {
    Writer(Db),
    Reader(Box<DbReader>),
}

#[derive(Clone)]
pub struct TraceLakeDb {
    handle: Arc<HotHandle>,
    writes: Arc<AtomicU64>,
}

impl TraceLakeDb {
    /// Opens a hot store on any SlateDB object store. The path names a
    /// directory inside that store.
    pub async fn open(object_store: Arc<dyn ObjectStore>, path: &str) -> Result<Self, IngestError> {
        let db = Db::builder(path, object_store).build().await?;

        Ok(Self {
            handle: Arc::new(HotHandle::Writer(db)),
            writes: Arc::new(AtomicU64::new(0)),
        })
    }

    /// Opens a read-only hot store. A write returns [`IngestError::ReadOnly`].
    pub async fn open_read_only(
        object_store: Arc<dyn ObjectStore>,
        path: &str,
    ) -> Result<Self, IngestError> {
        let reader = DbReader::builder(path, object_store).build().await?;

        Ok(Self {
            handle: Arc::new(HotHandle::Reader(Box::new(reader))),
            writes: Arc::new(AtomicU64::new(0)),
        })
    }

    /// Opens a TraceLake database backed by SlateDB's in-memory object store.
    pub async fn open_in_memory(path: &str) -> Result<Self, IngestError> {
        Self::open(Arc::new(InMemory::new()), path).await
    }

    /// Whether this process opened the hot store for reads only.
    pub fn is_read_only(&self) -> bool {
        matches!(&*self.handle, HotHandle::Reader(_))
    }

    /// Flushes the writer's memtable and WAL. Read-only handles reject it.
    pub async fn flush(&self) -> Result<(), IngestError> {
        match &*self.handle {
            HotHandle::Writer(db) => {
                db.flush().await?;
                Ok(())
            }
            HotHandle::Reader(_) => Err(IngestError::ReadOnly),
        }
    }

    async fn get_key(&self, key: Vec<u8>) -> Result<Option<Vec<u8>>, IngestError> {
        let value = match &*self.handle {
            HotHandle::Writer(db) => db.get(key).await?,
            HotHandle::Reader(reader) => reader.get(key).await?,
        };
        Ok(value.map(|bytes| bytes.to_vec()))
    }

    async fn scan_prefix(&self, prefix: Vec<u8>) -> Result<DbIterator, IngestError> {
        Ok(match &*self.handle {
            HotHandle::Writer(db) => db.scan_prefix(prefix).await?,
            HotHandle::Reader(reader) => reader.scan_prefix(prefix).await?,
        })
    }

    async fn put_key(&self, key: Vec<u8>, value: Vec<u8>) -> Result<(), IngestError> {
        match &*self.handle {
            HotHandle::Writer(db) => {
                db.put(key, value).await?;
                self.record_write();
                Ok(())
            }
            HotHandle::Reader(_) => Err(IngestError::ReadOnly),
        }
    }

    async fn write_batch(&self, batch: WriteBatch) -> Result<(), IngestError> {
        match &*self.handle {
            HotHandle::Writer(db) => {
                db.write(batch).await?;
                self.record_write();
                Ok(())
            }
            HotHandle::Reader(_) => Err(IngestError::ReadOnly),
        }
    }

    /// Monotonic counter of writes to this hot store. Readers use it to know
    /// when a cached hot-text index is stale.
    pub fn write_version(&self) -> u64 {
        self.writes.load(Ordering::Acquire)
    }

    fn record_write(&self) {
        self.writes.fetch_add(1, Ordering::Release);
    }

    /// Writes one span under its canonical TraceLake storage key.
    pub async fn put_span(&self, span: &Span) -> Result<(), IngestError> {
        let key = encode_span_storage_key(span)?;
        let value = serde_json::to_vec(span)?;

        self.put_key(key, value).await
    }

    /// Writes multiple spans in one SlateDB batch.
    pub async fn put_spans(&self, spans: &[Span]) -> Result<(), IngestError> {
        let mut batch = WriteBatch::new();

        for span in spans {
            let key = encode_span_storage_key(span)?;
            let value = serde_json::to_vec(span)?;
            batch.put(key, value);
        }

        self.write_batch(batch).await
    }

    /// Reads all spans for one trace from the hot SlateDB store in key order.
    pub async fn get_trace_spans(
        &self,
        tenant_id: &str,
        namespace: &str,
        trace_id: &str,
    ) -> Result<Vec<Span>, IngestError> {
        let prefix = trace_prefix(tenant_id, namespace, trace_id)?;
        Self::scan_spans(self, prefix).await
    }

    /// Deletes every hot span of one trace and writes a tombstone that masks
    /// copies already published in segments. Returns the hot span count.
    pub async fn delete_trace(
        &self,
        tenant_id: &str,
        namespace: &str,
        trace_id: &str,
    ) -> Result<usize, IngestError> {
        let prefix = trace_prefix(tenant_id, namespace, trace_id)?;
        let mut iter = self.scan_prefix(prefix).await?;
        let mut batch = WriteBatch::new();
        let mut deleted = 0;

        while let Some(kv) = iter.next().await? {
            batch.delete(kv.key);
            deleted += 1;
        }

        batch.put(
            encode_trace_tombstone_key(tenant_id, namespace, trace_id)?,
            deleted_at_bytes(),
        );
        self.write_batch(batch).await?;

        Ok(deleted)
    }

    /// Deletes one hot record and writes a tombstone. Returns whether a hot
    /// copy existed; the tombstone is written either way so a compacted copy
    /// is masked too.
    pub async fn delete_record(
        &self,
        tenant_id: &str,
        namespace: &str,
        schema: &TableSchema,
        record_id: &str,
    ) -> Result<bool, IngestError> {
        let key = encode_record_key(tenant_id, namespace, &schema.table, record_id)?;
        let existed = self.get_key(key.clone()).await?.is_some();

        let mut batch = WriteBatch::new();
        batch.delete(key);
        batch.put(
            encode_record_tombstone_key(tenant_id, namespace, &schema.table, record_id)?,
            deleted_at_bytes(),
        );
        self.write_batch(batch).await?;

        Ok(existed)
    }

    /// Tombstones for one namespace, with their storage keys.
    pub async fn scan_trace_tombstones(
        &self,
        tenant_id: &str,
        namespace: &str,
    ) -> Result<Vec<(Vec<u8>, Tombstone)>, IngestError> {
        self.scan_tombstones(trace_tombstone_prefix(tenant_id, namespace)?)
            .await
    }

    /// Tombstones for one table, with their storage keys.
    pub async fn scan_record_tombstones(
        &self,
        tenant_id: &str,
        namespace: &str,
        table: &str,
    ) -> Result<Vec<(Vec<u8>, Tombstone)>, IngestError> {
        self.scan_tombstones(record_tombstone_prefix(tenant_id, namespace, table)?)
            .await
    }

    /// Every tombstone in the hot store, with its storage key.
    pub async fn scan_all_tombstones(&self) -> Result<Vec<(Vec<u8>, Tombstone)>, IngestError> {
        self.scan_tombstones(tombstone_root_prefix().to_vec()).await
    }

    async fn scan_tombstones(
        &self,
        prefix: Vec<u8>,
    ) -> Result<Vec<(Vec<u8>, Tombstone)>, IngestError> {
        let mut iter = self.scan_prefix(prefix).await?;
        let mut tombstones = Vec::new();

        while let Some(kv) = iter.next().await? {
            let key = decode_tombstone_key(&kv.key)?;
            let id = match key {
                TombstoneKey::Trace { trace_id, .. } => trace_id,
                TombstoneKey::Record { record_id, .. } => record_id,
            };
            tombstones.push((
                kv.key.to_vec(),
                Tombstone {
                    id,
                    deleted_at_ns: read_deleted_at(&kv.value),
                },
            ));
        }

        Ok(tombstones)
    }

    /// Deletes every trace whose latest span starts before `cutoff`. Returns
    /// the number of traces deleted. One batch is written; callers that delete
    /// a large range should repeat the call.
    pub async fn delete_traces_before(
        &self,
        tenant_id: &str,
        namespace: &str,
        cutoff: DateTime<Utc>,
    ) -> Result<usize, IngestError> {
        let mut iter = self
            .scan_prefix(namespace_prefix(tenant_id, namespace)?)
            .await?;
        let mut by_trace: HashMap<String, TracePending> = HashMap::new();

        while let Some(kv) = iter.next().await? {
            let span: Span = serde_json::from_slice(&kv.value)?;
            let entry = by_trace.entry(span.trace_id).or_default();
            if entry.latest.is_none_or(|latest| span.start_time > latest) {
                entry.latest = Some(span.start_time);
            }
            entry.keys.push(kv.key.to_vec());
        }

        let mut batch = WriteBatch::new();
        let mut deleted = 0;

        for (trace_id, pending) in by_trace {
            if pending.latest.is_none_or(|latest| latest >= cutoff) {
                continue;
            }

            for key in pending.keys {
                batch.delete(key);
            }
            batch.put(
                encode_trace_tombstone_key(tenant_id, namespace, &trace_id)?,
                deleted_at_bytes(),
            );
            deleted += 1;
        }

        self.write_batch(batch).await?;
        Ok(deleted)
    }

    /// Deletes keys after their contents are published in a segment. The
    /// manifest publish is the commit point, so a crash before this call leaves
    /// duplicates that the next compaction's watermark skips.
    pub async fn delete_keys(&self, keys: &[Vec<u8>]) -> Result<(), IngestError> {
        if keys.is_empty() {
            return Ok(());
        }

        let mut batch = WriteBatch::new();
        for key in keys {
            batch.delete(key.clone());
        }
        self.write_batch(batch).await
    }

    /// Reads every span for one (tenant, namespace) from the hot SlateDB
    /// store in key order.
    pub async fn get_namespace_spans(
        &self,
        tenant_id: &str,
        namespace: &str,
    ) -> Result<Vec<Span>, IngestError> {
        let prefix = namespace_prefix(tenant_id, namespace)?;
        Self::scan_spans(self, prefix).await
    }

    /// Scans every span in the hot store in key order: tenant, namespace,
    /// trace_id, then start time, then span_id.
    pub async fn scan_all_spans(&self) -> Result<Vec<Span>, IngestError> {
        Ok(self
            .scan_all_spans_with_keys()
            .await?
            .into_iter()
            .map(|(_, span)| span)
            .collect())
    }

    /// Scans every span with its storage key. The compactor uses the last key
    /// of a namespace as its watermark.
    pub async fn scan_all_spans_with_keys(&self) -> Result<Vec<(String, Span)>, IngestError> {
        let mut iter = self.scan_prefix(span_root_prefix().to_vec()).await?;
        let mut spans = Vec::new();

        while let Some(kv) = iter.next().await? {
            let key = String::from_utf8(kv.key.to_vec()).map_err(|_| KeyError::InvalidUtf8)?;
            spans.push((key, serde_json::from_slice(&kv.value)?));
        }

        Ok(spans)
    }

    /// Validates each record against `schema` and writes them in one batch.
    pub async fn put_records(
        &self,
        tenant_id: &str,
        namespace: &str,
        schema: &TableSchema,
        records: &[Record],
    ) -> Result<(), IngestError> {
        let mut batch = WriteBatch::new();

        for record in records {
            schema.validate(record)?;

            let record_id = schema.record_id(record)?;
            let key = encode_record_key(tenant_id, namespace, &schema.table, &record_id)?;
            batch.put(key, serde_json::to_vec(record)?);
        }

        self.write_batch(batch).await
    }

    /// Reads one record by primary key.
    pub async fn get_record(
        &self,
        tenant_id: &str,
        namespace: &str,
        schema: &TableSchema,
        record_id: &str,
    ) -> Result<Option<Record>, IngestError> {
        let key = encode_record_key(tenant_id, namespace, &schema.table, record_id)?;

        match self.get_key(key).await? {
            Some(bytes) => Ok(Some(serde_json::from_slice(&bytes)?)),
            None => Ok(None),
        }
    }

    /// Reads every record of one table in key order.
    pub async fn get_table_records(
        &self,
        tenant_id: &str,
        namespace: &str,
        table: &str,
    ) -> Result<Vec<Record>, IngestError> {
        let prefix = record_prefix(tenant_id, namespace, table)?;
        let mut iter = self.scan_prefix(prefix).await?;
        let mut records = Vec::new();

        while let Some(kv) = iter.next().await? {
            records.push(serde_json::from_slice(&kv.value)?);
        }

        Ok(records)
    }

    /// Reads every record in the hot store with the tenant, namespace, and
    /// table it was written under.
    pub async fn scan_all_records(&self) -> Result<Vec<StoredRecord>, IngestError> {
        let mut iter = self
            .scan_prefix(tracelake_core::record_root_prefix().to_vec())
            .await?;
        let mut records = Vec::new();

        while let Some(kv) = iter.next().await? {
            let key = decode_record_key(&kv.key)?;
            records.push(StoredRecord {
                key: String::from_utf8(kv.key.to_vec()).map_err(|_| KeyError::InvalidUtf8)?,
                tenant_id: key.tenant_id,
                namespace: key.namespace,
                table: key.table,
                record: serde_json::from_slice(&kv.value)?,
            });
        }

        Ok(records)
    }

    /// Scans one key prefix and deserializes every value into a span.
    async fn scan_spans(db: &TraceLakeDb, prefix: Vec<u8>) -> Result<Vec<Span>, IngestError> {
        let mut iter = db.scan_prefix(prefix).await?;

        let mut spans = Vec::new();

        while let Some(kv) = iter.next().await? {
            let span: Span = serde_json::from_slice(&kv.value)?;
            spans.push(span);
        }

        Ok(spans)
    }
}

#[derive(Default)]
struct TracePending {
    latest: Option<DateTime<Utc>>,
    keys: Vec<Vec<u8>>,
}

fn deleted_at_bytes() -> Vec<u8> {
    let now = Utc::now().timestamp_millis() * 1_000_000;
    now.to_le_bytes().to_vec()
}

fn read_deleted_at(value: &[u8]) -> i64 {
    value
        .get(..8)
        .and_then(|bytes| bytes.try_into().ok())
        .map(i64::from_le_bytes)
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{TimeZone, Utc};
    use serde_json::json;
    use std::time::Instant;
    use tracelake_core::{KeyError, Span, SpanStatus, SpanType, TokenUsage};

    fn get_example_span() -> Span {
        Span {
            tenant_id: "tenantid-1".to_string(),
            namespace: "default".to_string(),
            trace_id: "trace-1".to_string(),
            span_id: "span-1".to_string(),
            parent_span_id: None,
            span_type: SpanType::Llm,
            name: "gpt-4o".to_string(),
            start_time: Utc.with_ymd_and_hms(2026, 6, 4, 10, 30, 0).unwrap(),
            end_time: Some(Utc.with_ymd_and_hms(2026, 6, 4, 10, 30, 1).unwrap()),
            status: SpanStatus::Ok,
            attributes: serde_json::Value::Null,
            input: Some(json!({ "prompt": "hello" })),
            output: Some(json!({ "text": "world" })),
            tokens: Some(TokenUsage {
                prompt: 10,
                completion: 20,
                total: 30,
            }),
            cost_usd: Some(0.001),
            model: Some("gpt-4o".to_string()),
            provider: Some("openai".to_string()),
            error: None,
            tags: Vec::new(),
            scores: Vec::new(),
        }
    }

    #[tokio::test]
    async fn a_read_only_handle_reads_flushed_spans_and_rejects_writes() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let writer = TraceLakeDb::open(Arc::clone(&store), "hot")
            .await
            .expect("writer should open");
        let span = get_example_span();
        writer
            .put_spans(std::slice::from_ref(&span))
            .await
            .expect("span should write");
        writer.flush().await.expect("writer should flush");
        drop(writer);

        let reader = TraceLakeDb::open_read_only(store, "hot")
            .await
            .expect("reader should open");
        assert!(reader.is_read_only());
        let spans = reader
            .get_trace_spans("tenantid-1", "default", "trace-1")
            .await
            .expect("reader should read");
        assert_eq!(spans, vec![span.clone()]);

        assert!(matches!(
            reader.put_span(&span).await,
            Err(IngestError::ReadOnly)
        ));
    }

    #[tokio::test]
    async fn put_span_writes_valid_span() {
        let db = TraceLakeDb::open_in_memory("/test-put-span")
            .await
            .expect("db should open");

        let span = get_example_span();

        db.put_span(&span).await.expect("span should write");
    }

    #[tokio::test]
    async fn put_span_rejects_invalid_span_key() {
        let mut span = get_example_span();
        span.tenant_id = "".to_string();

        let db = TraceLakeDb::open_in_memory("/test-put-span")
            .await
            .expect("db should open");

        let error = db
            .put_span(&span)
            .await
            .expect_err("span with empty tenant_id should fail");

        assert!(matches!(
            error,
            IngestError::Key(KeyError::EmptySegment { field: "tenant_id" })
        ));
    }

    #[tokio::test]
    async fn put_span_stores_span_under_encoded_key() {
        let span = get_example_span();
        let key = encode_span_storage_key(&span).expect("key should encode");
        let db = TraceLakeDb::open_in_memory("/test-put-span")
            .await
            .expect("db should open");

        db.put_span(&span).await.expect("span should write");

        let stored = db
            .get_key(key)
            .await
            .expect("span should read")
            .expect("span should exist");

        let decoded: Span =
            serde_json::from_slice(&stored).expect("stored span should deserialize");

        assert_eq!(decoded, span);
    }

    #[tokio::test]
    async fn put_spans_writes_multiple_spans_in_one_batch() {
        let db = TraceLakeDb::open_in_memory("/test-put-spans")
            .await
            .expect("db should open");

        let mut first = get_example_span();
        first.span_id = "span-1".to_string();

        let mut second = get_example_span();
        second.span_id = "span-2".to_string();
        second.start_time = Utc
            .with_ymd_and_hms(2026, 6, 9, 20, 53, 1)
            .single()
            .expect("test timestamp should be valid");

        let spans = vec![first.clone(), second.clone()];

        db.put_spans(&spans)
            .await
            .expect("multiple spans should write");

        for span in spans {
            let key = encode_span_storage_key(&span).expect("key should encode");

            let stored = db
                .get_key(key)
                .await
                .expect("span should read")
                .expect("span should exist");

            let decoded: Span =
                serde_json::from_slice(&stored).expect("stored span should deserialize");

            assert_eq!(decoded, span);
        }
    }

    #[tokio::test]
    async fn get_trace_spans_read_only_in_key_order() {
        let db = TraceLakeDb::open_in_memory("/test-get-trace-spans")
            .await
            .expect("db should open");

        let mut later = get_example_span();
        later.span_id = "span-later".to_string();
        later.start_time = Utc
            .with_ymd_and_hms(2026, 6, 9, 21, 0, 2)
            .single()
            .expect("test timestamp should be valid");

        let mut earlier = get_example_span();
        earlier.span_id = "span-earlier".to_string();
        earlier.start_time = Utc
            .with_ymd_and_hms(2026, 6, 9, 21, 0, 1)
            .single()
            .expect("test timestamp should be valid");

        let mut other_trace = get_example_span();
        other_trace.span_id = "trace-other".to_string();
        other_trace.trace_id = "trace-2".to_string();

        db.put_spans(&[later.clone(), other_trace, earlier.clone()])
            .await
            .expect("spans should write");

        let spans = db
            .get_trace_spans("tenantid-1", "default", "trace-1")
            .await
            .expect("trace spans should read");

        assert_eq!(spans, vec![earlier, later]);
    }

    #[tokio::test]
    async fn get_trace_spans_isolated_by_tenant_and_namespace() {
        let db = TraceLakeDb::open_in_memory("/test-trace-isolation")
            .await
            .expect("db should open");

        let wanted = get_example_span();

        let mut other_tenant = wanted.clone();
        other_tenant.tenant_id = "tenantid-2".to_string();

        let mut other_namespace = wanted.clone();
        other_namespace.namespace = "other".to_string();

        db.put_spans(&[wanted.clone(), other_tenant, other_namespace])
            .await
            .expect("spans should write");

        let spans = db
            .get_trace_spans("tenantid-1", "default", "trace-1")
            .await
            .expect("trace spans should read");

        assert_eq!(spans, vec![wanted]);
    }

    #[tokio::test]
    async fn scan_all_spans_returns_every_span_in_key_order() {
        let db = TraceLakeDb::open_in_memory("/test-scan-all-spans")
            .await
            .expect("db should open");

        let mut first = get_example_span();
        first.span_id = "span-1".to_string();

        let mut second = get_example_span();
        second.span_id = "span-2".to_string();
        second.start_time = Utc
            .with_ymd_and_hms(2026, 6, 9, 21, 5, 0)
            .single()
            .expect("test timestamp should be valid");

        let mut other_trace = get_example_span();
        other_trace.trace_id = "trace-2".to_string();

        let mut other_namespace = get_example_span();
        other_namespace.namespace = "other".to_string();

        let mut other_tenant = get_example_span();
        other_tenant.tenant_id = "tenantid-2".to_string();

        db.put_spans(&[
            other_tenant.clone(),
            first.clone(),
            other_namespace.clone(),
            second.clone(),
            other_trace.clone(),
        ])
        .await
        .expect("spans should write");

        let spans = db.scan_all_spans().await.expect("scan should succeed");

        assert_eq!(
            spans,
            vec![first, second, other_trace, other_namespace, other_tenant]
        );
    }

    #[tokio::test]
    async fn spans_survive_a_reopen_on_a_local_store() {
        use slatedb::object_store::local::LocalFileSystem;

        let dir = tempfile::tempdir().expect("temp dir");
        let store: Arc<dyn ObjectStore> =
            Arc::new(LocalFileSystem::new_with_prefix(dir.path()).expect("local store"));
        let span = get_example_span();

        let db = TraceLakeDb::open(Arc::clone(&store), "hot")
            .await
            .expect("db should open");
        db.put_spans(std::slice::from_ref(&span))
            .await
            .expect("span should write");
        db.flush().await.expect("flush should succeed");
        drop(db);

        let reopened = TraceLakeDb::open(store, "hot")
            .await
            .expect("db should reopen");
        let spans = reopened
            .get_trace_spans("tenantid-1", "default", "trace-1")
            .await
            .expect("spans should read after reopen");

        assert_eq!(spans, vec![span]);
    }

    #[tokio::test]
    async fn span_and_record_scans_never_cross_into_each_other() {
        use tracelake_core::{FieldType, Record, TableSchema};

        let db = TraceLakeDb::open_in_memory("/test-span-record-isolation")
            .await
            .expect("db should open");

        let span = get_example_span();
        let schema = TableSchema::builder("notes")
            .field("id", FieldType::String)
            .field("body", FieldType::String)
            .primary_key("id")
            .build()
            .unwrap();
        let record = Record::new()
            .set("id", serde_json::json!("record-1"))
            .set("body", serde_json::json!("hello"));

        db.put_spans(std::slice::from_ref(&span))
            .await
            .expect("span should write");
        db.put_records(
            "tenantid-1",
            "default",
            &schema,
            std::slice::from_ref(&record),
        )
        .await
        .expect("record should write");

        let spans = db.scan_all_spans().await.expect("spans should scan");
        assert_eq!(spans, vec![span]);

        let records = db.scan_all_records().await.expect("records should scan");
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].table, "notes");
        assert_eq!(records[0].record, record);
    }

    #[tokio::test]
    #[ignore = "writes 100K spans; run manually for ingest scale check"]
    async fn writes_and_reads_100k_spans_grouped_by_traces() {
        const TRACE_COUNT: usize = 100;
        const SPANS_PER_TRACE: usize = 1_000;
        const SPAN_COUNT: usize = TRACE_COUNT * SPANS_PER_TRACE;

        let db = TraceLakeDb::open_in_memory("/test-100k-spans")
            .await
            .expect("db should open");

        let mut base = get_example_span();
        base.input = Some(json!({
            "prompt": "The user asks the support agent to explain the refund policy \
                       for order 8837 and escalate a duplicate charge. "
                .repeat(4)
        }));
        base.output = Some(json!({
            "text": "The agent explains that refunds post within five business days \
                     and opens a dispute for the duplicate charge. "
                .repeat(4)
        }));

        let mut spans = Vec::with_capacity(SPAN_COUNT);

        let generate_started = Instant::now();
        for trace_num in 0..TRACE_COUNT {
            for span_num in 0..SPANS_PER_TRACE {
                let mut span = base.clone();
                span.trace_id = format!("trace-{trace_num:03}");
                span.span_id = format!("span-{span_num:04}");
                span.start_time = base.start_time
                    + chrono::Duration::nanoseconds(
                        (trace_num * SPANS_PER_TRACE + span_num) as i64,
                    );
                spans.push(span);
            }
        }
        let generate_elapsed = generate_started.elapsed();

        // Measure each ingest phase separately so no single total hides the
        // bottleneck: key encoding, serialization, SlateDB put(), and the
        // scan_prefix() readback below.
        let encode_started = Instant::now();
        let keys: Vec<Vec<u8>> = spans
            .iter()
            .map(|span| encode_span_storage_key(span).expect("key should encode"))
            .collect();
        let encode_elapsed = encode_started.elapsed();

        let serialize_started = Instant::now();
        let values: Vec<Vec<u8>> = spans
            .iter()
            .map(|span| serde_json::to_vec(span).expect("span should serialize"))
            .collect();
        let serialize_elapsed = serialize_started.elapsed();

        let value_bytes: usize = values.iter().map(|value| value.len()).sum();
        drop(spans);

        let write_started = Instant::now();
        let mut batch = WriteBatch::new();
        for (key, value) in keys.into_iter().zip(values) {
            batch.put(key, value);
        }
        db.write_batch(batch)
            .await
            .expect("100k spans should write");
        let write_elapsed = write_started.elapsed();

        let read_started = Instant::now();
        let trace_spans = db
            .get_trace_spans("tenantid-1", "default", "trace-042")
            .await
            .expect("trace spans should read");
        let read_elapsed = read_started.elapsed();

        let encode_rate = SPAN_COUNT as f64 / encode_elapsed.as_secs_f64();
        let serialize_rate = SPAN_COUNT as f64 / serialize_elapsed.as_secs_f64();
        let write_rate = SPAN_COUNT as f64 / write_elapsed.as_secs_f64();

        println!(
            "100K ingest check: {TRACE_COUNT} traces x {SPANS_PER_TRACE} spans, \
             ~{} B/span value, one WriteBatch, in-memory object store",
            value_bytes / SPAN_COUNT
        );
        println!(
            "generate={generate_elapsed:?} encode={encode_elapsed:?} ({encode_rate:.0} keys/s) \
             serialize={serialize_elapsed:?} ({serialize_rate:.0} spans/s) \
             write={write_elapsed:?} ({write_rate:.0} puts/s) \
             read_1k_trace={read_elapsed:?}"
        );

        assert_eq!(trace_spans.len(), SPANS_PER_TRACE);

        for (index, span) in trace_spans.iter().enumerate() {
            assert_eq!(span.trace_id, "trace-042");
            assert_eq!(span.span_id, format!("span-{index:04}"));
        }

        // Every trace must read back with an exact span count: 100 x 1000 = 100K.
        for trace_num in 0..TRACE_COUNT {
            let trace_id = format!("trace-{trace_num:03}");
            let trace_all = db
                .get_trace_spans("tenantid-1", "default", &trace_id)
                .await
                .expect("trace spans should read");
            assert_eq!(
                trace_all.len(),
                SPANS_PER_TRACE,
                "trace {trace_id} should hold exactly {SPANS_PER_TRACE} spans"
            );
        }
    }
}
