use crate::bloom_writer::build_record_bloom;
use crate::compactor::{CompactError, SetAside};
use crate::failpoint;
use crate::manifest_lock::LocalManifests;
use crate::manifest_writer::{ManifestHold, publish_held, read_record_manifest};
use crate::record_stats_writer::build_record_stats;
use crate::schema_store::read_schema;
use slatedb::object_store::{ObjectStore, path::Path};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use tracelake_core::{
    Record, SegmentEntry, SegmentFile, SegmentFileKind, SegmentManifest, TableSchema, Tombstone,
    TombstoneKey, decode_record_key, decode_tombstone_key, encode_record_key, encode_record_pack,
};
use tracelake_ingest::TraceLakeDb;

/// Every hot record for one (tenant, namespace, table), with the schema they
/// must be read back under.
#[derive(Debug, Clone, PartialEq)]
pub struct RecordGroup {
    pub tenant_id: String,
    pub namespace: String,
    pub table: String,
    pub schema: TableSchema,
    pub records: Vec<Record>,
}

/// Groups every hot record by table, skipping records with a tombstone.
pub async fn collect_record_groups(
    db: &TraceLakeDb,
    store: &Arc<dyn ObjectStore>,
    base_path: &str,
    deleted: &HashMap<(String, String, String), HashSet<String>>,
) -> Result<Vec<RecordGroup>, CompactError> {
    let mut groups: Vec<RecordGroup> = Vec::new();

    for stored in db.scan_all_records().await? {
        let location = (
            stored.tenant_id.clone(),
            stored.namespace.clone(),
            stored.table.clone(),
        );

        let record_id = decode_record_key(stored.key.as_bytes())?.record_id;
        if deleted
            .get(&location)
            .is_some_and(|ids| ids.contains(&record_id))
        {
            continue;
        }

        let same_group = groups.last().is_some_and(|group| {
            group.tenant_id == stored.tenant_id
                && group.namespace == stored.namespace
                && group.table == stored.table
        });

        if !same_group {
            let schema = read_schema(
                store,
                base_path,
                &stored.tenant_id,
                &stored.namespace,
                &stored.table,
            )
            .await?
            .ok_or_else(|| CompactError::SchemaNotFound {
                table: stored.table.clone(),
            })?;

            groups.push(RecordGroup {
                tenant_id: stored.tenant_id.clone(),
                namespace: stored.namespace.clone(),
                table: stored.table.clone(),
                schema,
                records: Vec::new(),
            });
        }

        if let Some(group) = groups.last_mut() {
            group.records.push(stored.record);
        }
    }

    Ok(groups)
}

/// Writes one immutable record segment per table: a typed pack, a bloom filter
/// over record ids, and per-field stats, then publishes the table manifest.
pub struct RecordCompactor {
    store: Arc<dyn ObjectStore>,
    base_path: String,
    owner: String,
    local: Option<LocalManifests>,
}

impl RecordCompactor {
    pub fn new(store: Arc<dyn ObjectStore>, base_path: impl Into<String>) -> Self {
        Self {
            store,
            base_path: base_path.into(),
            owner: crate::process_owner(),
            local: None,
        }
    }

    /// Tells the compactor that its store is a local filesystem rooted at
    /// `local`'s directory; see [`crate::Compactor::with_local_manifests`].
    /// The lock file of a table is in the table's directory.
    pub fn with_local_manifests(mut self, local: LocalManifests) -> Self {
        self.owner = local.owner().to_string();
        self.local = Some(local);
        self
    }

    /// Holds a table's manifest directory for one compaction step.
    async fn hold(
        &self,
        tenant_id: &str,
        namespace: &str,
        table: &str,
    ) -> Result<ManifestHold, CompactError> {
        ManifestHold::take(
            self.local.as_ref(),
            &self.base_path,
            tenant_id,
            namespace,
            Some(table),
        )
        .await
    }

    /// Compacts every hot record, applies tombstones, and returns the segments
    /// written. A pass first finishes any hot-key deletion a crash
    /// interrupted: segments named by a manifest's `hot_deletes_pending` have
    /// their hot copies removed while they still hold the published record.
    /// It ends by rewriting the segments of every stored table whose manifest
    /// still lists deleted records and that the pass did not visit. A table
    /// in which a sweep fails is reported and left alone for the pass, as
    /// [`crate::Compactor::compact`] describes for namespaces.
    pub async fn compact(&self, db: &TraceLakeDb) -> Result<Vec<SegmentEntry>, CompactError> {
        if self.local.as_ref().is_some_and(LocalManifests::is_retired) {
            return Err(CompactError::Retired);
        }
        let stored = self.stored_tables().await?;
        let mut set_aside = SetAside::default();
        self.finish_hot_deletes(db, &stored, &mut set_aside).await;

        let tombstones = self.collect_tombstones(db).await?;
        let deleted = deleted_ids(&tombstones);
        let groups = collect_record_groups(db, &self.store, &self.base_path, &deleted).await?;

        let mut written = Vec::with_capacity(groups.len());
        let mut handled: BTreeSet<(String, String, String)> = BTreeSet::new();

        for group in &groups {
            let location = (
                group.tenant_id.clone(),
                group.namespace.clone(),
                group.table.clone(),
            );
            if set_aside.contains(&location) {
                continue;
            }
            let table_tombstones = tombstones
                .get(&location)
                .map(Vec::as_slice)
                .unwrap_or_default();
            match self.compact_group(db, group, table_tombstones).await {
                Ok(entry) => {
                    written.push(entry);
                    handled.insert(location);
                }
                Err(error) => set_aside.unless_locked(location, error)?,
            }
        }

        for (location, table_tombstones) in &tombstones {
            if handled.contains(location) || set_aside.contains(location) {
                continue;
            }
            match self
                .persist_tombstones(db, location, table_tombstones)
                .await
            {
                Ok(()) => {
                    handled.insert(location.clone());
                }
                Err(error) => set_aside.unless_locked(location.clone(), error)?,
            }
        }

        for location in stored.difference(&handled) {
            if set_aside.contains(location) {
                continue;
            }
            if let Err(error) = self.finish_rewrite(db, location).await {
                let label = format!("table {}/{}/{}", location.0, location.1, location.2);
                set_aside.after_sweep(location.clone(), &label, error);
            }
        }

        set_aside.finish(written)
    }

    /// Every table directory under the configured segment root.
    async fn stored_tables(&self) -> Result<BTreeSet<(String, String, String)>, CompactError> {
        let mut tables = BTreeSet::new();
        for (tenant_id, namespace) in
            crate::list_namespace_dirs(&self.store, &self.base_path, None).await?
        {
            match crate::list_table_dirs(&self.store, &self.base_path, &tenant_id, &namespace).await
            {
                Ok(found) => {
                    for table in found {
                        tables.insert((tenant_id.clone(), namespace.clone(), table));
                    }
                }
                Err(error) => {
                    eprintln!(
                        "compaction leaves the tables of {tenant_id}/{namespace} alone in this pass: {error}"
                    );
                }
            }
        }
        Ok(tables)
    }

    /// Finishes the pending hot key deletions of every stored table.
    async fn finish_hot_deletes(
        &self,
        db: &TraceLakeDb,
        stored: &BTreeSet<(String, String, String)>,
        set_aside: &mut SetAside<(String, String, String)>,
    ) {
        for location in stored {
            if let Err(error) = self.finish_table_hot_deletes(db, location).await {
                let label = format!("table {}/{}/{}", location.0, location.1, location.2);
                set_aside.after_sweep(location.clone(), &label, error);
            }
        }
    }

    /// Deletes the hot copies of every segment named by one table's pending
    /// deletion marks, then clears those marks.
    async fn finish_table_hot_deletes(
        &self,
        db: &TraceLakeDb,
        location: &(String, String, String),
    ) -> Result<(), CompactError> {
        let (tenant_id, namespace, table) = location;
        let pending =
            read_record_manifest(&self.store, &self.base_path, tenant_id, namespace, table)
                .await?
                .is_some_and(|manifest| !manifest.hot_deletes_pending.is_empty());
        if !pending {
            return Ok(());
        }
        let hold = self.hold(tenant_id, namespace, table).await?;
        let Some(manifest) =
            read_record_manifest(&self.store, &self.base_path, tenant_id, namespace, table).await?
        else {
            return Ok(());
        };
        if manifest.hot_deletes_pending.is_empty() {
            return Ok(());
        }
        let schema = read_schema(&self.store, &self.base_path, tenant_id, namespace, table)
            .await?
            .ok_or_else(|| CompactError::SchemaNotFound {
                table: table.clone(),
            })?;
        for segment_id in &manifest.hot_deletes_pending {
            let Some(entry) = manifest
                .segments
                .iter()
                .find(|entry| &entry.segment_id == segment_id)
            else {
                continue;
            };
            let records = self.read_pack_records(entry, &schema).await?;
            let keyed = keyed_records(tenant_id, namespace, table, &schema, &records)?;
            failpoint::hit(failpoint::BEFORE_HOT_KEY_DELETE);
            db.delete_compacted_records(&keyed).await?;
        }
        self.clear_hot_deletes(
            tenant_id,
            namespace,
            table,
            &manifest.hot_deletes_pending,
            &hold,
        )
        .await
    }

    /// Removes segment ids from a table manifest's pending hot deletions once
    /// their hot keys are deleted.
    async fn clear_hot_deletes(
        &self,
        tenant_id: &str,
        namespace: &str,
        table: &str,
        done: &[String],
        hold: &ManifestHold,
    ) -> Result<(), CompactError> {
        let Some(mut manifest) =
            read_record_manifest(&self.store, &self.base_path, tenant_id, namespace, table).await?
        else {
            return Ok(());
        };
        manifest
            .hot_deletes_pending
            .retain(|segment_id| !done.contains(segment_id));
        manifest.owner = self.owner.clone();
        publish_held(&self.store, &self.base_path, &manifest, hold).await
    }

    /// Rewrites the segments of a table whose manifest lists deleted records
    /// and that this pass has not visited.
    async fn finish_rewrite(
        &self,
        db: &TraceLakeDb,
        location: &(String, String, String),
    ) -> Result<(), CompactError> {
        let (tenant_id, namespace, table) = location;
        let deleted =
            read_record_manifest(&self.store, &self.base_path, tenant_id, namespace, table)
                .await?
                .is_some_and(|manifest| !manifest.deleted.is_empty());
        if !deleted {
            return Ok(());
        }
        let hold = self.hold(tenant_id, namespace, table).await?;
        self.rewrite_segments(db, tenant_id, namespace, table, &hold)
            .await
    }

    async fn collect_tombstones(&self, db: &TraceLakeDb) -> Result<TableTombstones, CompactError> {
        let mut tombstones: TableTombstones = HashMap::new();

        for (key, tombstone) in db.scan_all_tombstones().await? {
            if let TombstoneKey::Record {
                tenant_id,
                namespace,
                table,
                ..
            } = decode_tombstone_key(&key)?
            {
                tombstones
                    .entry((tenant_id, namespace, table))
                    .or_default()
                    .push((key, tombstone));
            }
        }

        Ok(tombstones)
    }

    async fn persist_tombstones(
        &self,
        db: &TraceLakeDb,
        location: &(String, String, String),
        tombstones: &[(Vec<u8>, Tombstone)],
    ) -> Result<(), CompactError> {
        let (tenant_id, namespace, table) = location;
        let hold = self.hold(tenant_id, namespace, table).await?;
        let mut manifest =
            read_record_manifest(&self.store, &self.base_path, tenant_id, namespace, table)
                .await?
                .unwrap_or_else(|| SegmentManifest::new_table(tenant_id, namespace, table));

        manifest.apply_tombstones(&tombstone_values(tombstones));
        manifest.watermark = None;
        manifest.owner = self.owner.clone();
        publish_held(&self.store, &self.base_path, &manifest, &hold).await?;

        failpoint::hit(failpoint::BEFORE_HOT_KEY_DELETE);
        db.delete_keys(&tombstone_keys(tombstones)).await?;
        self.rewrite_segments(db, tenant_id, namespace, table, &hold)
            .await?;
        Ok(())
    }

    async fn compact_group(
        &self,
        db: &TraceLakeDb,
        group: &RecordGroup,
        tombstones: &[(Vec<u8>, Tombstone)],
    ) -> Result<SegmentEntry, CompactError> {
        // A group carries the registry snapshot from collection. Never
        // register it again: a stale snapshot must not roll back a concurrent
        // schema update or trigger a migration from inside compaction.
        let hold = self
            .hold(&group.tenant_id, &group.namespace, &group.table)
            .await?;
        let schema = read_schema(
            &self.store,
            &self.base_path,
            &group.tenant_id,
            &group.namespace,
            &group.table,
        )
        .await?
        .ok_or_else(|| CompactError::SchemaNotFound {
            table: group.table.clone(),
        })?;
        if schema.version != group.schema.version || !schema.same_shape(&group.schema) {
            return Err(CompactError::SchemaConflict {
                table: group.table.clone(),
            });
        }

        let mut manifest = crate::manifest_writer::read_record_manifest(
            &self.store,
            &self.base_path,
            &group.tenant_id,
            &group.namespace,
            &group.table,
        )
        .await?
        .unwrap_or_else(|| {
            SegmentManifest::new_table(&group.tenant_id, &group.namespace, &group.table)
        });

        let segment_id = tracelake_core::segment_id(manifest.next_segment_number()?);
        let entry = self
            .write_segment_files(group, &schema, &segment_id, &hold)
            .await?;

        manifest.segments.push(entry.clone());
        manifest.watermark = None;
        manifest.hot_deletes_pending.push(entry.segment_id.clone());
        manifest.apply_tombstones(&tombstone_values(tombstones));
        manifest.owner = self.owner.clone();
        publish_held(&self.store, &self.base_path, &manifest, &hold).await?;

        let keyed = keyed_records(
            &group.tenant_id,
            &group.namespace,
            &group.table,
            &schema,
            &group.records,
        )?;
        failpoint::hit(failpoint::BEFORE_HOT_KEY_DELETE);
        db.delete_compacted_records(&keyed).await?;
        if !tombstones.is_empty() {
            db.delete_keys(&tombstone_keys(tombstones)).await?;
        }
        self.clear_hot_deletes(
            &group.tenant_id,
            &group.namespace,
            &group.table,
            std::slice::from_ref(&entry.segment_id),
            &hold,
        )
        .await?;

        self.rewrite_segments(db, &group.tenant_id, &group.namespace, &group.table, &hold)
            .await?;

        Ok(entry)
    }

    /// Rewrites every segment of one table under a new schema. Values are
    /// converted through the pack decoder; a value that cannot convert stops
    /// the migration before anything is written.
    pub async fn migrate(
        &self,
        tenant_id: &str,
        namespace: &str,
        table: &str,
        new_schema: &TableSchema,
    ) -> Result<Vec<SegmentEntry>, CompactError> {
        // Looked at without the hold first, so that a table with nothing
        // compacted needs no lock file.
        let empty = read_record_manifest(&self.store, &self.base_path, tenant_id, namespace, table)
            .await?
            .is_none_or(|manifest| manifest.segments.is_empty());
        if empty {
            return Ok(Vec::new());
        }
        let hold = self.hold(tenant_id, namespace, table).await?;
        self.migrate_held(tenant_id, namespace, table, new_schema, &hold)
            .await
    }

    /// Rewrites while the caller holds the table directory. Schema updates use
    /// this to keep the registry read, migration, and conditional write under
    /// one local hold; the caller's remote manifest CAS protects this publish.
    pub(crate) async fn migrate_held(
        &self,
        tenant_id: &str,
        namespace: &str,
        table: &str,
        new_schema: &TableSchema,
        hold: &ManifestHold,
    ) -> Result<Vec<SegmentEntry>, CompactError> {
        let Some(mut manifest) =
            read_record_manifest(&self.store, &self.base_path, tenant_id, namespace, table).await?
        else {
            return Ok(Vec::new());
        };
        if manifest.segments.is_empty() {
            return Ok(Vec::new());
        }

        // Dry run: every segment is read and converted before any write, so a
        // failed conversion leaves the stored table untouched.
        let mut staged = Vec::with_capacity(manifest.segments.len());
        for entry in &manifest.segments {
            let records = self.read_pack_records(entry, new_schema).await?;
            staged.push((entry.clone(), records));
        }

        let mut next_segment = manifest.next_segment_number()?;
        let mut removed_files = Vec::new();
        let mut segments = Vec::with_capacity(staged.len());

        for (entry, records) in staged {
            removed_files.extend(entry.files.iter().map(|file| file.path.clone()));
            if records.is_empty() {
                continue;
            }

            let segment_id = tracelake_core::segment_id(next_segment);
            next_segment = next_segment.checked_add(1).ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "segment number overflow during record migration",
                )
            })?;
            let group = RecordGroup {
                tenant_id: tenant_id.to_string(),
                namespace: namespace.to_string(),
                table: table.to_string(),
                schema: new_schema.clone(),
                records,
            };
            segments.push(
                self.write_segment_files(&group, new_schema, &segment_id, hold)
                    .await?,
            );
        }

        manifest.segments = segments;
        manifest.watermark = None;
        manifest.owner = self.owner.clone();
        publish_held(&self.store, &self.base_path, &manifest, hold).await?;
        self.delete_files(&removed_files).await?;

        Ok(manifest.segments)
    }

    /// Writes every file of one record segment and returns its manifest
    /// entry. On a local filesystem the files are under their staged names
    /// until `hold` publishes a manifest that names them.
    async fn write_segment_files(
        &self,
        group: &RecordGroup,
        schema: &TableSchema,
        segment_id: &str,
        hold: &ManifestHold,
    ) -> Result<SegmentEntry, CompactError> {
        let pack_file = self
            .put_file(
                hold,
                group,
                segment_id,
                SegmentFileKind::RecordPack,
                encode_record_pack(schema, &group.records)?,
            )
            .await?;
        let bloom_file = self
            .put_file(
                hold,
                group,
                segment_id,
                SegmentFileKind::Bloom,
                build_record_bloom(schema, &group.records)?,
            )
            .await?;

        let record_stats = build_record_stats(schema, &group.records)?;
        let stats_file = self
            .put_file(
                hold,
                group,
                segment_id,
                SegmentFileKind::Stats,
                serde_json::to_vec(&record_stats)?,
            )
            .await?;

        let columns_file = self
            .put_file(
                hold,
                group,
                segment_id,
                SegmentFileKind::Columns,
                crate::column_writer::encode_parquet(&crate::column_writer::build_record_batch(
                    schema,
                    &group.records,
                )?)?,
            )
            .await?;

        failpoint::hit(failpoint::AFTER_SEGMENT_CREATE);
        Ok(SegmentEntry {
            segment_id: segment_id.to_string(),
            trace_count: 0,
            span_count: 0,
            tier: Default::default(),
            files: vec![pack_file, bloom_file, stats_file, columns_file],
            stats: tracelake_core::SegmentStats::default(),
            record_stats: Some(record_stats),
        })
    }

    /// Rewrites segments that still hold tombstoned records, then deletes the
    /// old files. An empty replacement removes the segment.
    async fn rewrite_segments(
        &self,
        db: &TraceLakeDb,
        tenant_id: &str,
        namespace: &str,
        table: &str,
        hold: &ManifestHold,
    ) -> Result<(), CompactError> {
        let Some(mut manifest) =
            read_record_manifest(&self.store, &self.base_path, tenant_id, namespace, table).await?
        else {
            return Ok(());
        };
        if manifest.deleted.is_empty() {
            return Ok(());
        }

        let Some(schema) =
            read_schema(&self.store, &self.base_path, tenant_id, namespace, table).await?
        else {
            return Ok(());
        };
        let deleted: HashSet<String> = manifest
            .deleted
            .iter()
            .map(|tombstone| tombstone.id.clone())
            .collect();

        let mut next_segment = manifest.next_segment_number()?;
        let mut segments = Vec::with_capacity(manifest.segments.len());
        let mut removed_files = Vec::new();
        let mut changed = false;

        for entry in &manifest.segments {
            if !self.segment_may_hold(entry, &deleted).await? {
                segments.push(entry.clone());
                continue;
            }

            let records = self.read_pack_records(entry, &schema).await?;
            let mut kept = Vec::new();
            for record in records {
                let record_id = schema.record_id(&record)?;
                if !deleted.contains(&record_id) {
                    kept.push(record);
                }
            }

            if kept.is_empty() {
                removed_files.extend(entry.files.iter().map(|file| file.path.clone()));
                changed = true;
                continue;
            }

            let segment_id = tracelake_core::segment_id(next_segment);
            next_segment = next_segment.checked_add(1).ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "segment number overflow during record rewrite",
                )
            })?;
            let group = RecordGroup {
                tenant_id: tenant_id.to_string(),
                namespace: namespace.to_string(),
                table: table.to_string(),
                schema: schema.clone(),
                records: kept,
            };
            let replacement = self
                .write_segment_files(&group, &schema, &segment_id, hold)
                .await?;
            removed_files.extend(entry.files.iter().map(|file| file.path.clone()));
            segments.push(replacement);
            changed = true;
        }

        let hot_records: HashSet<String> = db
            .get_table_records(tenant_id, namespace, table)
            .await?
            .iter()
            .filter_map(|record| schema.record_id(record).ok())
            .collect();
        let before = manifest.deleted.len();
        manifest
            .deleted
            .retain(|tombstone| hot_records.contains(&tombstone.id));
        if manifest.deleted.len() != before {
            changed = true;
        }

        if !changed {
            return Ok(());
        }

        manifest.segments = segments;
        manifest.watermark = None;
        manifest.owner = self.owner.clone();
        publish_held(&self.store, &self.base_path, &manifest, hold).await?;
        self.delete_files(&removed_files).await?;

        Ok(())
    }

    async fn segment_may_hold(
        &self,
        entry: &SegmentEntry,
        deleted: &HashSet<String>,
    ) -> Result<bool, CompactError> {
        let Some(bloom_file) = entry
            .files
            .iter()
            .find(|file| file.kind == SegmentFileKind::Bloom)
        else {
            return Ok(true);
        };

        let bytes = self
            .store
            .get(&Path::from(bloom_file.path.as_str()))
            .await?
            .bytes()
            .await?;
        let bloom = tracelake_core::BloomFilter::decode(&bytes)?;

        Ok(deleted
            .iter()
            .any(|record_id| bloom.contains(record_id.as_bytes())))
    }

    async fn read_pack_records(
        &self,
        entry: &SegmentEntry,
        schema: &TableSchema,
    ) -> Result<Vec<Record>, CompactError> {
        let pack_file = entry
            .files
            .iter()
            .find(|file| file.kind == SegmentFileKind::RecordPack)
            .ok_or_else(|| CompactError::MissingRecordPack {
                segment_id: entry.segment_id.clone(),
            })?;
        let bytes = self
            .store
            .get(&Path::from(pack_file.path.as_str()))
            .await?
            .bytes()
            .await?;
        let fields: Vec<&str> = schema
            .fields
            .iter()
            .map(|field| field.name.as_str())
            .collect();

        Ok(tracelake_core::decode_record_pack(&bytes)?.scan(schema, &fields)?)
    }

    /// Deletes the files of segments a rewrite or a migration has replaced.
    /// No later manifest can name them again (a segment number is never
    /// given out a second time), so this is safe even for a compactor that
    /// lost the directory right after its publish.
    async fn delete_files(&self, paths: &[String]) -> Result<(), CompactError> {
        for path in paths {
            match self.store.delete(&Path::from(path.as_str())).await {
                Ok(()) => {}
                Err(slatedb::object_store::Error::NotFound { .. }) => {}
                Err(error) => return Err(error.into()),
            }
        }

        Ok(())
    }

    /// Writes one segment file where `hold` says and returns its manifest
    /// record, which carries the name the file has once it is published.
    async fn put_file(
        &self,
        hold: &ManifestHold,
        group: &RecordGroup,
        segment_id: &str,
        kind: SegmentFileKind,
        bytes: Vec<u8>,
    ) -> Result<SegmentFile, CompactError> {
        let path = format!(
            "{}/{}/{}/tables/{}/{segment_id}.{}",
            self.base_path,
            group.tenant_id,
            group.namespace,
            group.table,
            kind.extension()
        );
        let written = hold.write_path(&path);
        let path = hold.published_path(&path);
        let crc32 = crc32fast::hash(&bytes);
        let size_bytes = bytes.len() as u64;

        self.store.put(&Path::from(written), bytes.into()).await?;

        Ok(SegmentFile {
            kind,
            path,
            size_bytes,
            crc32,
        })
    }
}

fn keyed_records(
    tenant_id: &str,
    namespace: &str,
    table: &str,
    schema: &TableSchema,
    records: &[Record],
) -> Result<Vec<(Vec<u8>, Record)>, CompactError> {
    records
        .iter()
        .map(|record| {
            let record_id = schema.record_id(record)?;
            let key = encode_record_key(tenant_id, namespace, table, &record_id)?;
            Ok((key, record.clone()))
        })
        .collect()
}

/// Hot record tombstones grouped by table, with storage keys.
type TableTombstones = HashMap<(String, String, String), Vec<(Vec<u8>, Tombstone)>>;

fn tombstone_values(tombstones: &[(Vec<u8>, Tombstone)]) -> Vec<Tombstone> {
    tombstones
        .iter()
        .map(|(_, tombstone)| tombstone.clone())
        .collect()
}

fn tombstone_keys(tombstones: &[(Vec<u8>, Tombstone)]) -> Vec<Vec<u8>> {
    tombstones.iter().map(|(key, _)| key.clone()).collect()
}

fn deleted_ids(tombstones: &TableTombstones) -> HashMap<(String, String, String), HashSet<String>> {
    tombstones
        .iter()
        .map(|(location, values)| {
            (
                location.clone(),
                values
                    .iter()
                    .map(|(_, tombstone)| tombstone.id.clone())
                    .collect(),
            )
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tracelake_core::{FieldType, Record, TableSchema};

    const BASE_PATH: &str = "tracelake/segments";

    #[tokio::test]
    async fn a_second_record_compaction_without_new_records_writes_nothing() {
        let store: Arc<dyn ObjectStore> = Arc::new(slatedb::object_store::memory::InMemory::new());
        let schema = TableSchema::builder("notes")
            .field("id", FieldType::String)
            .primary_key("id")
            .build()
            .expect("schema builds");
        crate::schema_store::put_schema(&store, BASE_PATH, "tenant-1", "default", &schema)
            .await
            .expect("schema registers");

        let db = TraceLakeDb::open_in_memory("/record-watermark")
            .await
            .expect("db should open");
        let records: Vec<Record> = (0..2)
            .map(|index| Record::new().set("id", json!(format!("record-{index}"))))
            .collect();
        db.put_records("tenant-1", "default", &schema, &records)
            .await
            .expect("records should write");

        let compactor = RecordCompactor::new(Arc::clone(&store), BASE_PATH);
        let first = compactor
            .compact(&db)
            .await
            .expect("compaction should succeed");
        assert_eq!(first.len(), 1);

        let manifest = read_record_manifest(&store, BASE_PATH, "tenant-1", "default", "notes")
            .await
            .expect("manifest should read")
            .expect("manifest should exist");
        assert_eq!(manifest.watermark, None);
        assert!(manifest.hot_deletes_pending.is_empty());

        assert!(
            db.scan_all_records().await.expect("scan").is_empty(),
            "compacted hot keys are dropped"
        );

        let second = compactor
            .compact(&db)
            .await
            .expect("second compaction should succeed");
        assert!(second.is_empty(), "nothing new to compact");
        let manifest = read_record_manifest(&store, BASE_PATH, "tenant-1", "default", "notes")
            .await
            .expect("manifest should read")
            .expect("manifest should exist");
        assert!(manifest.hot_deletes_pending.is_empty());
        assert_eq!(manifest.segments.len(), 1);
    }

    #[tokio::test]
    async fn a_late_record_below_the_old_watermark_is_compacted() {
        let store: Arc<dyn ObjectStore> = Arc::new(slatedb::object_store::memory::InMemory::new());
        let schema = notes_schema();
        crate::schema_store::put_schema(&store, BASE_PATH, "tenant-1", "default", &schema)
            .await
            .expect("schema registers");
        let db = TraceLakeDb::open_in_memory("/record-late-key")
            .await
            .expect("db should open");
        let compactor = RecordCompactor::new(Arc::clone(&store), BASE_PATH);
        db.put_records("tenant-1", "default", &schema, &notes(&["record-5"]))
            .await
            .expect("record should write");
        compactor.compact(&db).await.expect("first compaction");

        let mut manifest = read_record_manifest(&store, BASE_PATH, "tenant-1", "default", "notes")
            .await
            .unwrap()
            .unwrap();
        let high_key = encode_record_key("tenant-1", "default", "notes", "record-9").unwrap();
        manifest.watermark = Some(String::from_utf8(high_key).unwrap());
        crate::publish_manifest(&store, BASE_PATH, &manifest)
            .await
            .unwrap();

        db.put_records("tenant-1", "default", &schema, &notes(&["record-1"]))
            .await
            .expect("late record should write");
        let written = compactor.compact(&db).await.expect("second compaction");
        assert_eq!(written.len(), 1);
        assert_eq!(written[0].segment_id, "segment-000002");
        assert!(db.scan_all_records().await.unwrap().is_empty());
        let manifest = read_record_manifest(&store, BASE_PATH, "tenant-1", "default", "notes")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(manifest.watermark, None);
        assert!(manifest.hot_deletes_pending.is_empty());
        assert_eq!(manifest.segments.len(), 2);
    }

    #[tokio::test]
    async fn a_crash_between_publish_and_delete_keeps_a_newer_record() {
        let store: Arc<dyn ObjectStore> = Arc::new(slatedb::object_store::memory::InMemory::new());
        let schema = TableSchema::builder("notes")
            .field("id", FieldType::String)
            .field("score", FieldType::F64)
            .primary_key("id")
            .build()
            .expect("schema builds");
        crate::schema_store::put_schema(&store, BASE_PATH, "tenant-1", "default", &schema)
            .await
            .expect("schema registers");
        let db = TraceLakeDb::open_in_memory("/record-crash-after-publish")
            .await
            .expect("db should open");
        let compactor = RecordCompactor::new(Arc::clone(&store), BASE_PATH);
        let original = Record::new()
            .set("id", json!("kept"))
            .set("score", json!(1.0));
        db.put_records(
            "tenant-1",
            "default",
            &schema,
            std::slice::from_ref(&original),
        )
        .await
        .unwrap();

        // Simulate a crash after publishing a segment whose hot deletes are
        // still pending.
        let group = collect_record_groups(&db, &store, BASE_PATH, &HashMap::new())
            .await
            .unwrap()
            .remove(0);
        let hold = compactor
            .hold("tenant-1", "default", "notes")
            .await
            .unwrap();
        let entry = compactor
            .write_segment_files(&group, &schema, "segment-000001", &hold)
            .await
            .unwrap();
        let mut manifest = SegmentManifest::new_table("tenant-1", "default", "notes");
        manifest.segments.push(entry.clone());
        manifest.hot_deletes_pending.push(entry.segment_id.clone());
        publish_held(&store, BASE_PATH, &manifest, &hold)
            .await
            .unwrap();
        drop(hold);

        // A newer record for the same id is written before recovery.
        let newer = Record::new()
            .set("id", json!("kept"))
            .set("score", json!(2.0));
        db.put_records("tenant-1", "default", &schema, std::slice::from_ref(&newer))
            .await
            .unwrap();

        let written = compactor.compact(&db).await.expect("recovering pass");
        assert_eq!(written.len(), 1);
        assert!(db.scan_all_records().await.unwrap().is_empty());
        let manifest = read_record_manifest(&store, BASE_PATH, "tenant-1", "default", "notes")
            .await
            .unwrap()
            .unwrap();
        assert!(manifest.hot_deletes_pending.is_empty());
        assert_eq!(manifest.segments.len(), 2);
        let latest = manifest.segments.last().unwrap();
        let records = compactor
            .read_pack_records(latest, &schema)
            .await
            .expect("pack should read");
        assert_eq!(records, vec![newer]);
    }

    #[tokio::test]
    async fn a_crash_after_publish_does_not_duplicate_a_record() {
        let store: Arc<dyn ObjectStore> = Arc::new(slatedb::object_store::memory::InMemory::new());
        let schema = notes_schema();
        crate::schema_store::put_schema(&store, BASE_PATH, "tenant-1", "default", &schema)
            .await
            .expect("schema registers");
        let db = TraceLakeDb::open_in_memory("/record-crash-pending")
            .await
            .expect("db should open");
        let compactor = RecordCompactor::new(Arc::clone(&store), BASE_PATH);
        db.put_records("tenant-1", "default", &schema, &notes(&["same"]))
            .await
            .unwrap();
        let group = collect_record_groups(&db, &store, BASE_PATH, &HashMap::new())
            .await
            .unwrap()
            .remove(0);
        let hold = compactor
            .hold("tenant-1", "default", "notes")
            .await
            .unwrap();
        let entry = compactor
            .write_segment_files(&group, &group.schema, "segment-000001", &hold)
            .await
            .unwrap();
        let mut manifest = SegmentManifest::new_table("tenant-1", "default", "notes");
        manifest.segments.push(entry.clone());
        manifest.hot_deletes_pending.push(entry.segment_id.clone());
        publish_held(&store, BASE_PATH, &manifest, &hold)
            .await
            .unwrap();
        drop(hold);

        let written = compactor.compact(&db).await.expect("recovering pass");
        assert!(written.is_empty(), "no second segment for the same record");
        assert!(db.scan_all_records().await.unwrap().is_empty());
        let manifest = read_record_manifest(&store, BASE_PATH, "tenant-1", "default", "notes")
            .await
            .unwrap()
            .unwrap();
        assert!(manifest.hot_deletes_pending.is_empty());
        assert_eq!(manifest.segments.len(), 1);
    }

    fn notes_schema() -> TableSchema {
        TableSchema::builder("notes")
            .field("id", FieldType::String)
            .primary_key("id")
            .build()
            .expect("schema builds")
    }

    fn notes(ids: &[&str]) -> Vec<Record> {
        ids.iter()
            .map(|id| Record::new().set("id", json!(id)))
            .collect()
    }

    #[tokio::test]
    async fn record_compaction_rejects_a_stale_schema_snapshot_without_reverting_it() {
        let store: Arc<dyn ObjectStore> = Arc::new(slatedb::object_store::memory::InMemory::new());
        let stale = crate::schema_store::put_schema(
            &store,
            BASE_PATH,
            "tenant-1",
            "default",
            &notes_schema(),
        )
        .await
        .expect("schema registers");
        let records = notes(&["still-hot"]);
        let db = TraceLakeDb::open_in_memory("/record-stale-schema")
            .await
            .expect("db opens");
        db.put_records("tenant-1", "default", &stale, &records)
            .await
            .expect("hot record writes");
        let group = RecordGroup {
            tenant_id: "tenant-1".to_string(),
            namespace: "default".to_string(),
            table: "notes".to_string(),
            schema: stale,
            records,
        };
        let current = TableSchema::builder("notes")
            .field("id", FieldType::String)
            .field("author", FieldType::String)
            .primary_key("id")
            .build()
            .expect("evolved schema builds");
        let current =
            crate::schema_store::put_schema(&store, BASE_PATH, "tenant-1", "default", &current)
                .await
                .expect("concurrent schema update succeeds");

        let error = RecordCompactor::new(Arc::clone(&store), BASE_PATH)
            .compact_group(&db, &group, &[])
            .await
            .expect_err("stale group must be left for a later pass");
        assert!(matches!(error, CompactError::SchemaConflict { .. }));
        assert_eq!(
            read_schema(&store, BASE_PATH, "tenant-1", "default", "notes")
                .await
                .unwrap(),
            Some(current)
        );
        assert_eq!(db.scan_all_records().await.unwrap().len(), 1);
        assert!(
            read_record_manifest(&store, BASE_PATH, "tenant-1", "default", "notes")
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn record_tombstones_a_crash_left_in_a_manifest_are_applied_by_the_next_pass() {
        let store: Arc<dyn ObjectStore> = Arc::new(slatedb::object_store::memory::InMemory::new());
        let schema = notes_schema();
        crate::schema_store::put_schema(&store, BASE_PATH, "tenant-1", "default", &schema)
            .await
            .expect("schema registers");
        let db = TraceLakeDb::open_in_memory("/record-crash-before-rewrite")
            .await
            .expect("db should open");
        db.put_records("tenant-1", "default", &schema, &notes(&["gone", "kept"]))
            .await
            .expect("records should write");
        let compactor = RecordCompactor::new(Arc::clone(&store), BASE_PATH);
        compactor.compact(&db).await.expect("first compaction");
        db.delete_record("tenant-1", "default", &schema, "gone")
            .await
            .expect("delete should succeed");

        // The crash: the manifest lists the tombstone and the hot tombstone
        // key is deleted; the segment still holds the record.
        let tombstones = db.scan_all_tombstones().await.unwrap();
        let mut manifest = read_record_manifest(&store, BASE_PATH, "tenant-1", "default", "notes")
            .await
            .unwrap()
            .unwrap();
        manifest.apply_tombstones(&tombstone_values(&tombstones));
        crate::publish_manifest(&store, BASE_PATH, &manifest)
            .await
            .unwrap();
        db.delete_keys(&tombstone_keys(&tombstones)).await.unwrap();
        assert!(db.scan_all_tombstones().await.unwrap().is_empty());

        let written = compactor.compact(&db).await.expect("recovering pass");
        assert!(written.is_empty());
        let manifest = read_record_manifest(&store, BASE_PATH, "tenant-1", "default", "notes")
            .await
            .unwrap()
            .unwrap();
        assert!(manifest.deleted.is_empty());
        assert_eq!(manifest.segments.len(), 1);
        let records = compactor
            .read_pack_records(&manifest.segments[0], &schema)
            .await
            .expect("pack should read");
        assert_eq!(records, notes(&["kept"]));
    }

    #[tokio::test]
    async fn of_two_record_compactors_in_one_local_directory_only_one_ever_publishes() {
        let root = tempfile::TempDir::new().expect("temp dir");
        let store = || -> Arc<dyn ObjectStore> {
            Arc::new(
                slatedb::object_store::local::LocalFileSystem::new_with_prefix(root.path())
                    .expect("local store should open"),
            )
        };
        let compactor = |owner: &str| {
            RecordCompactor::new(store(), "segments")
                .with_local_manifests(LocalManifests::new(root.path(), owner))
        };
        let (first, second) = (compactor("compactor-a"), compactor("compactor-b"));
        let schema = notes_schema();
        crate::schema_store::put_schema(&store(), "segments", "tenant-1", "default", &schema)
            .await
            .expect("schema registers");
        let first_db = TraceLakeDb::open_in_memory("/record-two-compactors-a")
            .await
            .expect("db should open");
        let second_db = TraceLakeDb::open_in_memory("/record-two-compactors-b")
            .await
            .expect("db should open");
        first_db
            .put_records("tenant-1", "default", &schema, &notes(&["a-1"]))
            .await
            .expect("records should write");
        second_db
            .put_records("tenant-1", "default", &schema, &notes(&["b-1"]))
            .await
            .expect("records should write");

        assert_eq!(
            first.compact(&first_db).await.expect("a publishes").len(),
            1
        );
        for _ in 0..3 {
            let error = second
                .compact(&second_db)
                .await
                .expect_err("b must be refused");
            assert!(
                matches!(error, CompactError::ManifestLocked { ref owner, .. } if owner == "compactor-a"),
                "{error}"
            );
        }

        let manifest = read_record_manifest(&store(), "segments", "tenant-1", "default", "notes")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(manifest.owner, "compactor-a");
        assert_eq!(manifest.segments.len(), 1);
        let table = root.path().join("segments/tenant-1/default/tables/notes");
        let lock = crate::manifest_lock::read_lock_file(&table)
            .expect("lock file should read")
            .expect("lock file should exist");
        assert_eq!(lock.owner, "compactor-a");
        assert_eq!(second_db.scan_all_records().await.unwrap().len(), 1);

        // A migration is a publish too: the second owner's is refused.
        let changed = TableSchema::builder("notes")
            .field("id", FieldType::String)
            .field("score", FieldType::F64)
            .primary_key("id")
            .build()
            .expect("schema builds");
        let error = second
            .migrate("tenant-1", "default", "notes", &changed)
            .await
            .expect_err("b must be refused");
        assert!(matches!(error, CompactError::ManifestLocked { .. }));
        assert_eq!(
            first
                .migrate("tenant-1", "default", "notes", &changed)
                .await
                .expect("a migrates")
                .len(),
            1
        );
        assert_named_files_are_whole(root.path(), &store(), 1).await;
    }

    /// Checks a local table directory of "notes" against its manifest: it
    /// names `segments` segments, every file it names has the size and
    /// checksum it records, and no staged file is left.
    async fn assert_named_files_are_whole(
        root: &std::path::Path,
        store: &Arc<dyn ObjectStore>,
        segments: usize,
    ) {
        let manifest = read_record_manifest(store, "segments", "tenant-1", "default", "notes")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(manifest.segments.len(), segments);
        for file in manifest.segments.iter().flat_map(|entry| &entry.files) {
            let stored = std::fs::read(root.join(&file.path)).expect("named file should read");
            assert_eq!(stored.len() as u64, file.size_bytes, "{}", file.path);
            assert_eq!(crc32fast::hash(&stored), file.crc32, "{}", file.path);
        }
        let table = root.join("segments/tenant-1/default/tables/notes");
        for entry in std::fs::read_dir(table).expect("directory should list") {
            let name = entry.unwrap().file_name().to_string_lossy().into_owned();
            assert!(!name.ends_with(".staged"), "{name}");
        }
    }

    #[tokio::test]
    async fn on_a_local_store_record_segments_rewrites_and_migrations_name_whole_files() {
        let root = tempfile::TempDir::new().expect("temp dir");
        let store: Arc<dyn ObjectStore> = Arc::new(
            slatedb::object_store::local::LocalFileSystem::new_with_prefix(root.path())
                .expect("local store should open"),
        );
        let compactor = RecordCompactor::new(Arc::clone(&store), "segments")
            .with_local_manifests(LocalManifests::new(root.path(), "compactor-a"));
        let schema = notes_schema();
        crate::schema_store::put_schema(&store, "segments", "tenant-1", "default", &schema)
            .await
            .expect("schema registers");
        let db = TraceLakeDb::open_in_memory("/record-local-staged")
            .await
            .expect("db should open");

        // A segment.
        db.put_records("tenant-1", "default", &schema, &notes(&["gone", "kept"]))
            .await
            .expect("records should write");
        assert_eq!(compactor.compact(&db).await.expect("compaction").len(), 1);
        assert_named_files_are_whole(root.path(), &store, 1).await;

        // A rewrite: the segment is replaced by one without the deleted
        // record.
        db.delete_record("tenant-1", "default", &schema, "gone")
            .await
            .expect("delete should write");
        compactor.compact(&db).await.expect("rewrite");
        assert_named_files_are_whole(root.path(), &store, 1).await;
        let manifest = read_record_manifest(&store, "segments", "tenant-1", "default", "notes")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(manifest.segments[0].segment_id, "segment-000002");
        assert!(manifest.deleted.is_empty());

        // A migration: every segment is written again under the new types.
        let changed = TableSchema::builder("notes")
            .field("id", FieldType::String)
            .field("score", FieldType::F64)
            .primary_key("id")
            .build()
            .expect("schema builds");
        let migrated = compactor
            .migrate("tenant-1", "default", "notes", &changed)
            .await
            .expect("migration");
        assert_eq!(migrated.len(), 1);
        assert_eq!(migrated[0].segment_id, "segment-000003");
        assert_named_files_are_whole(root.path(), &store, 1).await;
    }

    #[tokio::test]
    async fn a_record_segment_id_is_never_given_to_a_second_segment() {
        let store: Arc<dyn ObjectStore> = Arc::new(slatedb::object_store::memory::InMemory::new());
        let schema = notes_schema();
        crate::schema_store::put_schema(&store, BASE_PATH, "tenant-1", "default", &schema)
            .await
            .expect("schema registers");
        let db = TraceLakeDb::open_in_memory("/record-segment-id-reuse")
            .await
            .expect("db should open");
        let compactor = RecordCompactor::new(Arc::clone(&store), BASE_PATH);
        let segment_ids = async || -> Vec<String> {
            read_record_manifest(&store, BASE_PATH, "tenant-1", "default", "notes")
                .await
                .unwrap()
                .unwrap()
                .segments
                .into_iter()
                .map(|entry| entry.segment_id)
                .collect()
        };

        db.put_records("tenant-1", "default", &schema, &notes(&["a"]))
            .await
            .unwrap();
        compactor.compact(&db).await.expect("first pass");
        assert_eq!(segment_ids().await, ["segment-000001"]);

        // Deleting its only record removes the newest segment.
        db.delete_record("tenant-1", "default", &schema, "a")
            .await
            .unwrap();
        compactor.compact(&db).await.expect("rewrite");
        assert!(segment_ids().await.is_empty());

        db.put_records("tenant-1", "default", &schema, &notes(&["b", "c"]))
            .await
            .unwrap();
        compactor.compact(&db).await.expect("second segment");
        assert_eq!(segment_ids().await, ["segment-000002"]);

        // Deleting one record replaces the newest segment.
        db.delete_record("tenant-1", "default", &schema, "b")
            .await
            .unwrap();
        compactor.compact(&db).await.expect("rewrite");
        assert_eq!(segment_ids().await, ["segment-000003"]);

        // A migration replaces every segment.
        let changed = TableSchema::builder("notes")
            .field("id", FieldType::String)
            .field("score", FieldType::F64)
            .primary_key("id")
            .build()
            .expect("schema builds");
        compactor
            .migrate("tenant-1", "default", "notes", &changed)
            .await
            .expect("migration");
        assert_eq!(segment_ids().await, ["segment-000004"]);
    }
}
