use serde_json::{Value, json};
use std::fs;
use std::io::{self, Read};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use telostate::custodian::Custodian;
use telostate::dialogue::{
    AppendEntryRequest, CreateDialogueRequest, ForkDialogueRequest, INLINE_PAYLOAD_LIMIT,
    PutDocumentRequest, UpdateEntryRequest,
};
use telostate::{
    BlobPool, ProjectedTargetKind, QueryBySchemaFieldRequest, Result, SchemaScalarValue,
    SchemaSpec, SchemaTarget, Store, TelostateError,
};

struct Root(PathBuf);
impl Root {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "telostate-schema-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}
impl Drop for Root {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

fn notes() -> SchemaSpec {
    serde_json::from_value(json!({
        "schema_id":"notes","target":{"entry_kind":"note"},
        "validation":{"type":"object","required":["state"],"additionalProperties":false,
            "properties":{
                "state":{"type":"string","enum":["new","done"]},
                "owner":{"type":"object","properties":{"id":{"type":"integer"}}},
                "enabled":{"type":"boolean"},
                "labels":{"type":"array","items":{"type":"string"}},
                "items":{"type":"array","items":{"type":"object","required":["name"],"properties":{"name":{"type":"string"}}}},
                "body":{"type":"string","nullable":true},
                "a/b":{"type":"object","additional_properties":{"type":"number"}}
            }
        },
        "indexes":[
            {"field_name":"state","path":"state","kind":"text"},
            {"field_name":"id","path":"$.owner.id","scalar_kind":"int"},
            {"field_name":"enabled","path":"/enabled","value_kind":"bool"},
            {"field_name":"label","path":"labels","value_kind":"text"},
            {"field_name":"name","path":"items.[].name","value_kind":"text"},
            {"field_name":"star","path":"/items/*/name","value_kind":"text"},
            {"field_name":"second","path":"items.1.name","value_kind":"text"},
            {"field_name":"escaped","path":"/a~1b/~0key","value_kind":"int"}
        ]
    })).unwrap()
}

fn docs() -> SchemaSpec {
    serde_json::from_value(json!({
        "schema_id":"docs","target":{"document_namespace":"config"},
        "validation":{"type":"object","required":["active"],"properties":{"active":{"type":"boolean"}}},
        "indexes":[{"field_name":"active","path":"active","value_kind":"bool"}]
    })).unwrap()
}

fn dialogue(store: &mut Store) -> Result<()> {
    store.create_dialogue(CreateDialogueRequest {
        dialogue_id: "a".into(),
        ..Default::default()
    })?;
    Ok(())
}
fn entry(payload: Value) -> AppendEntryRequest {
    AppendEntryRequest {
        dialogue_id: "a".into(),
        kind: "note".into(),
        payload,
        ..Default::default()
    }
}
fn doc(id: &str, snapshot: Value) -> PutDocumentRequest {
    PutDocumentRequest {
        dialogue_id: id.into(),
        doc_id: "x".into(),
        doc_kind: "config".into(),
        snapshot,
        ..Default::default()
    }
}
fn query(
    schema: &str,
    field: &str,
    value: impl Into<SchemaScalarValue>,
) -> QueryBySchemaFieldRequest {
    QueryBySchemaFieldRequest {
        schema_id: schema.into(),
        field_name: field.into(),
        value: value.into(),
        dialogue_id: None,
        limit: None,
        offset: None,
        include_payload: false,
    }
}

#[test]
fn registry_backfills_replaces_and_mirrors_an_explicit_clear() {
    let root = Root::new();
    let path = root.0.join("schemas.json");
    let mut store = Store::open_root(&root.0).unwrap();
    dialogue(&mut store).unwrap();
    store
        .append_entry(entry(json!({"state":"new","body":"x".repeat(20000)})))
        .unwrap();
    store.put_document(doc("", json!({"active":true}))).unwrap();
    let specs = [notes(), docs()];
    store.register_schemas(&specs).unwrap();
    let before = fs::read(&path).unwrap();
    store.register_schemas(&specs).unwrap();
    assert_eq!(before, fs::read(&path).unwrap());
    assert_eq!(store.list_schemas().unwrap().len(), 2);
    assert_eq!(
        store
            .query_by_schema_field(query("docs", "active", true))
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        store
            .query_by_schema_field(query("notes", "state", "new"))
            .unwrap()
            .len(),
        1
    );
    let mut changed = notes();
    changed.indexes[0].field_name = "status".into();
    store.register_schema(&changed).unwrap();
    assert!(
        store
            .query_by_schema_field(query("notes", "state", "new"))
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store
            .query_by_schema_field(query("notes", "status", "new"))
            .unwrap()
            .len(),
        1
    );
    changed.schema_id = "replacement".into();
    store.register_schema(&changed).unwrap();
    assert!(matches!(
        store.get_schema("notes"),
        Err(TelostateError::NotFound(_))
    ));
    assert!(
        store
            .query_by_schema_field(query("notes", "status", "new"))
            .unwrap()
            .is_empty()
    );
    drop(store);
    let mut store = Store::open(root.0.join("telostate.sqlite3")).unwrap();
    assert_eq!(store.get_schema("replacement").unwrap(), changed);
    assert_eq!(
        store
            .query_by_schema_field(query("replacement", "status", "new"))
            .unwrap()
            .len(),
        1
    );
    changed.target = SchemaTarget::DocumentNamespace("config".into());
    changed.indexes = docs().indexes;
    store.register_schema(&changed).unwrap();
    assert_eq!(store.list_schemas().unwrap(), vec![changed]);
    assert!(
        store
            .query_by_schema_field(query("replacement", "status", "new"))
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store
            .query_by_schema_field(query("replacement", "active", true))
            .unwrap()
            .len(),
        1
    );
    assert!(store.unregister_schema("replacement").unwrap());
    assert!(!store.unregister_schema("replacement").unwrap());
    let cleared: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(cleared["schemas"], json!([]));
    assert_eq!(cleared["revision"], 5);
    assert_eq!(cleared["digest"].as_str().unwrap().len(), 64);
    assert!(
        store
            .query_by_schema_field(query("replacement", "active", true))
            .unwrap()
            .is_empty()
    );
}

#[test]
fn invalid_definitions_and_mirror_failure_roll_back_registration() {
    let root = Root::new();
    let mut store = Store::open_root(&root.0).unwrap();
    for path in ["", "x..y", "/x~2", "x[abc]"] {
        let mut bad = notes();
        bad.indexes[0].path = path.into();
        assert!(matches!(
            store.register_schemas(&[docs(), bad]),
            Err(TelostateError::InvalidArgument(_))
        ));
    }
    let mut bad = notes();
    bad.indexes.push(bad.indexes[0].clone());
    assert!(matches!(
        store.register_schema(&bad),
        Err(TelostateError::InvalidArgument(_))
    ));
    bad = notes();
    bad.validation.required.push("unknown".into());
    assert!(matches!(
        store.register_schema(&bad),
        Err(TelostateError::InvalidArgument(_))
    ));
    fs::create_dir(root.0.join("schemas.json")).unwrap();
    assert!(matches!(
        store.register_schema(&docs()),
        Err(TelostateError::Io(_))
    ));
    assert!(store.list_schemas().unwrap().is_empty());
    assert!(
        !fs::read_dir(&root.0).unwrap().any(|p| p
            .unwrap()
            .path()
            .extension()
            .is_some_and(|s| s == "tmp"))
    );
}

#[test]
fn validation_precedes_writes_and_unregistered_payloads_stay_open() {
    let root = Root::new();
    let mut store = Store::open_root(&root.0).unwrap();
    dialogue(&mut store).unwrap();
    store.register_schemas(&[notes(), docs()]).unwrap();
    let log = root.0.join("entries/a.jsonl");
    let before = fs::read(&log).unwrap();
    for (payload, path) in [
        (json!({}), "$.state"),
        (json!({"state":42}), "$.state"),
        (json!({"state":"bad"}), "$.state"),
        (json!({"state":"new","extra":"z".repeat(20000)}), "$.extra"),
        (
            json!({"state":"new","items":[{"name":4}]}),
            "$.items[0].name",
        ),
        (json!({"state":"new","items":[1]}), "$.items[0]"),
        (json!({"state":"new","owner":{"id":1.2}}), "$.owner.id"),
        (json!({"state":"new","a/b":{"wrong":false}}), "$.a/b.wrong"),
    ] {
        assert!(matches!(store.append_entry(entry(payload)),
            Err(TelostateError::SchemaValidation{schema_id,reason,..}) if schema_id=="notes" && reason.contains(path)));
    }
    assert_eq!(fs::read(&log).unwrap(), before);
    assert_eq!(fs::read_dir(root.0.join("blobs")).unwrap().count(), 1);
    let first = store
        .append_entry(entry(
            json!({"state":"new","body":null,"owner":{"id":u64::MAX},"a/b":{"z":1.5}}),
        ))
        .unwrap();
    let before = fs::read(&log).unwrap();
    let update: UpdateEntryRequest =
        serde_json::from_value(json!({"entry_id":first.entry_id,"dialogue_id":"a","payload":null}))
            .unwrap();
    assert!(matches!(
        store.finalize_entry(update),
        Err(TelostateError::SchemaValidation { .. })
    ));
    assert_eq!(fs::read(&log).unwrap(), before);
    assert_eq!(
        store.get_entry(&first.entry_id).unwrap().payload,
        first.payload
    );
    assert!(matches!(
        store.put_document(doc("", json!({}))),
        Err(TelostateError::SchemaValidation { .. })
    ));
    let free = store
        .append_entry(AppendEntryRequest {
            kind: "other".into(),
            ..entry(json!([1, null, "a"]))
        })
        .unwrap();
    store
        .put_document(PutDocumentRequest {
            doc_kind: "other".into(),
            ..doc("", json!(5))
        })
        .unwrap();
    store
        .update_entry(UpdateEntryRequest {
            dialogue_id: "a".into(),
            entry_id: free.entry_id.clone(),
            payload: Some(Value::Null),
            ..Default::default()
        })
        .unwrap();
    store.rebuild_index_from_jsonl().unwrap();
    assert!(store.get_entry(&free.entry_id).unwrap().payload.is_null());
}

#[test]
fn scalar_types_paths_pagination_fork_updates_and_deletes() {
    let mut store = Store::open_in_memory().unwrap();
    dialogue(&mut store).unwrap();
    store.register_schema(&notes()).unwrap();
    let payload = json!({"state":"new","owner":{"id":-3},"enabled":true,"labels":["x","x","y"],
        "items":[{"name":"first"},{"name":"last"}],"a/b":{"~key":7},"body":"z".repeat(20000)});
    let first = store.append_entry(entry(payload.clone())).unwrap();
    for (field, value, int) in [
        ("id", SchemaScalarValue::Int(-3), Some(-3)),
        ("enabled", true.into(), Some(1)),
        ("escaped", 7_i64.into(), Some(7)),
        ("label", "x".into(), None),
        ("label", "y".into(), None),
        ("second", "last".into(), None),
        ("star", "first".into(), None),
        ("name", "last".into(), None),
    ] {
        let rows = store
            .query_by_schema_field(query("notes", field, value))
            .unwrap();
        assert_eq!(rows.len(), 1, "{field}");
        assert_eq!(rows[0].target_id, first.entry_id);
        assert_eq!(rows[0].target_kind, ProjectedTargetKind::Entry);
        assert_eq!(rows[0].val_int, int);
        assert_eq!(rows[0].payload, None);
    }
    assert!(
        store
            .query_by_schema_field(query("notes", "id", "-3"))
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .query_by_schema_field(query("notes", "enabled", "true"))
            .unwrap()
            .is_empty()
    );
    store
        .fork_dialogue(ForkDialogueRequest {
            source_dialogue_id: "a".into(),
            new_dialogue_id: "b".into(),
            ..Default::default()
        })
        .unwrap();
    let mut q = query("notes", "label", "x");
    assert_eq!(store.query_by_schema_field(q.clone()).unwrap().len(), 2);
    q.include_payload = true;
    q.offset = Some(1);
    q.limit = Some(1);
    let page = store.query_by_schema_field(q.clone()).unwrap();
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].target_id, "b:1");
    assert_eq!(page[0].payload.as_ref(), Some(&payload));
    q.offset = None;
    q.dialogue_id = Some("a".into());
    assert_eq!(store.query_by_schema_field(q.clone()).unwrap().len(), 1);
    let mut update = UpdateEntryRequest {
        dialogue_id: "a".into(),
        entry_id: first.entry_id,
        payload: Some(json!({"state":"done"})),
        ..Default::default()
    };
    store.update_entry(update.clone()).unwrap();
    assert!(store.query_by_schema_field(q.clone()).unwrap().is_empty());
    assert_eq!(
        store
            .query_by_schema_field(query("notes", "state", "done"))
            .unwrap()
            .len(),
        1
    );
    update.payload = Some(json!({"state":"new"}));
    store.finalize_entry(update).unwrap();
    assert!(
        store
            .query_by_schema_field(query("notes", "state", "done"))
            .unwrap()
            .is_empty()
    );
    assert!(store.delete_dialogue("b").unwrap());
    q.dialogue_id = None;
    assert!(store.query_by_schema_field(q).unwrap().is_empty());
}

#[test]
fn documents_track_merged_snapshots_namespaces_and_dialogues() {
    let mut store = Store::open_in_memory().unwrap();
    dialogue(&mut store).unwrap();
    store.register_schema(&docs()).unwrap();
    let global = store
        .put_document(doc("", json!({"active":false})))
        .unwrap();
    store
        .put_document(doc("a", json!({"active":false})))
        .unwrap();
    let old = query("docs", "active", false);
    let mut new = query("docs", "active", true);
    new.include_payload = true;
    assert_eq!(store.query_by_schema_field(old.clone()).unwrap().len(), 2);
    assert!(matches!(
        store.merge_document("a", "x", json!({"active":null}), Some(1), None, None),
        Err(TelostateError::SchemaValidation { .. })
    ));
    assert_eq!(store.query_by_schema_field(old.clone()).unwrap().len(), 2);
    let merged = store
        .merge_document("a", "x", json!({"active":true}), Some(1), None, None)
        .unwrap();
    let rows = store.query_by_schema_field(new.clone()).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].target_kind, ProjectedTargetKind::Document);
    assert_eq!(rows[0].payload.as_ref(), Some(&merged.snapshot));
    assert_eq!(rows[0].dialogue_id, "a");
    assert_eq!(
        store.query_by_schema_field(old.clone()).unwrap()[0].dialogue_id,
        global.dialogue_id
    );
    store
        .put_document(PutDocumentRequest {
            doc_kind: "free".into(),
            ..doc("a", json!("free"))
        })
        .unwrap();
    assert!(store.query_by_schema_field(new.clone()).unwrap().is_empty());
    store
        .put_document(doc("a", json!({"active":true})))
        .unwrap();
    assert!(store.delete_document("", "x").unwrap());
    assert!(store.query_by_schema_field(old).unwrap().is_empty());
    assert!(store.delete_dialogue("a").unwrap());
    assert!(store.query_by_schema_field(new).unwrap().is_empty());
}

#[test]
fn rebuild_and_database_loss_restore_inline_and_offloaded_entries() {
    let root = Root::new();
    let db = root.0.join("telostate.sqlite3");
    let mut store = Store::open_root(&root.0).unwrap();
    dialogue(&mut store).unwrap();
    store.register_schemas(&[notes(), docs()]).unwrap();
    let small = store.append_entry(entry(json!({"state":"new"}))).unwrap();
    let big = store
        .append_entry(entry(
            json!({"state":"done","body":"x".repeat(INLINE_PAYLOAD_LIMIT+1)}),
        ))
        .unwrap();
    assert!(small.blobs.is_empty());
    assert_eq!(big.blobs.len(), 1);
    store.put_document(doc("", json!({"active":true}))).unwrap();
    let check = |s: &Store| {
        assert_eq!(s.get_schema("notes").unwrap(), notes());
        for e in [&small, &big] {
            let mut q = query("notes", "state", e.payload["state"].as_str().unwrap());
            q.include_payload = true;
            let rows = s.query_by_schema_field(q).unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].target_id, e.entry_id);
            assert_eq!(rows[0].payload.as_ref(), Some(&e.payload));
        }
    };
    store
        .with_immediate_tx(|tx| {
            tx.execute("DELETE FROM schema_projections", [])?;
            Ok(())
        })
        .unwrap();
    assert_eq!(store.rebuild_index_from_jsonl().unwrap().entries_rebuilt, 2);
    check(&store);
    let q = query("docs", "active", true);
    assert_eq!(store.query_by_schema_field(q.clone()).unwrap().len(), 1);
    store
        .with_immediate_tx(|tx| {
            tx.execute("DELETE FROM telostate_schemas", [])?;
            tx.execute("DELETE FROM schema_projections", [])?;
            Ok(())
        })
        .unwrap();
    assert_eq!(store.reconcile_jsonl_index().unwrap().entries_rebuilt, 0);
    check(&store);
    assert_eq!(store.query_by_schema_field(q).unwrap().len(), 1);
    drop(store);
    fs::remove_file(&db).unwrap();
    let mut store = Store::open_root(&root.0).unwrap();
    check(&store);
    assert!(matches!(
        store.append_entry(entry(json!({}))),
        Err(TelostateError::SchemaValidation { .. })
    ));
    drop(store);
    fs::remove_file(&db).unwrap();
    check(&Store::open(db).unwrap());
}

#[test]
fn streamed_blobs_are_shared_deduplicated_and_cleaned_up() {
    let root = Root::new();
    let cust = Custodian::new(Store::open_root(&root.0).unwrap());
    let dir = cust.blobs_dir().unwrap();
    let pool = BlobPool::open(dir).unwrap();
    assert_eq!(pool.blobs_dir(), cust.blob_pool().unwrap().blobs_dir());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        for path in [dir.to_owned(), dir.join("tmp")] {
            assert_eq!(
                fs::metadata(path).unwrap().permissions().mode() & 0o777,
                0o700
            );
        }
    }
    struct Chunked {
        remaining: usize,
        fail: bool,
    }
    impl Read for Chunked {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            if buf.len() != 64 * 1024 {
                return Err(io::Error::other("unexpected read size"));
            }
            if self.remaining == 0 && self.fail {
                return Err(io::Error::other("reader failed"));
            }
            let n = buf.len().min(self.remaining);
            self.remaining -= n;
            buf[..n].fill(45);
            Ok(n)
        }
    }
    let bytes = vec![45; 3 * 65536 + 17];
    let blob = pool
        .put_reader(Chunked {
            remaining: bytes.len(),
            fail: false,
        })
        .unwrap();
    assert_eq!(blob.digest, blake3::hash(&bytes).to_hex().to_string());
    assert_eq!(blob.size_bytes, u64::try_from(bytes.len()).unwrap());
    let shard = dir.join(&blob.digest[..2]);
    let path = shard.join(&blob.digest);
    assert_eq!(pool.blob_path(&blob.digest).unwrap(), path);
    assert_eq!(cust.blob_path(&blob.digest).unwrap(), Some(path.clone()));
    assert!(!fs::metadata(path).unwrap().permissions().readonly());
    assert_eq!(pool.put_bytes(&bytes).unwrap(), blob);
    assert_eq!(
        cust.put_blob_reader(bytes.as_slice(), "application/octet-stream")
            .unwrap()
            .digest,
        blob.digest
    );
    assert!(pool.has_blob(&blob.digest).unwrap() && cust.has_blob(&blob.digest).unwrap());
    assert_eq!(cust.get_blob(&blob.digest).unwrap(), bytes);
    assert_eq!(pool.get_bytes(&blob.digest).unwrap(), bytes);
    let mut read = Vec::new();
    pool.open_reader(&blob.digest)
        .unwrap()
        .read_to_end(&mut read)
        .unwrap();
    assert_eq!(read, bytes);
    assert!(matches!(
        pool.put_reader(Chunked {
            remaining: 7,
            fail: true
        }),
        Err(TelostateError::Io(_))
    ));
    assert_eq!(fs::read_dir(dir.join("tmp")).unwrap().count(), 0);
    assert_eq!(fs::read_dir(shard).unwrap().count(), 1);
    let missing = "0".repeat(64);
    assert!(!pool.has_blob(&missing).unwrap());
    assert!(matches!(
        pool.open_reader(&missing),
        Err(TelostateError::NotFound(_))
    ));
    assert!(matches!(
        pool.get_bytes(&missing),
        Err(TelostateError::NotFound(_))
    ));
    let mem = Store::open_in_memory().unwrap();
    assert!(mem.blob_pool().is_none() && mem.blobs_dir().is_none());
    assert!(mem.blob_path(&blob.digest).unwrap().is_none());
    assert!(!mem.has_blob(&blob.digest).unwrap());
    mem.put_blob_reader(bytes.as_slice(), "text/plain").unwrap();
    assert!(mem.has_blob(&blob.digest).unwrap());
    assert_eq!(mem.get_blob(&blob.digest).unwrap(), bytes);
    for invalid in [
        "../x".to_owned(),
        "a".repeat(63),
        "B".repeat(64),
        "g".repeat(64),
    ] {
        assert!(matches!(
            pool.blob_path(&invalid),
            Err(TelostateError::InvalidArgument(_))
        ));
        assert!(pool.has_blob(&invalid).is_err() && mem.has_blob(&invalid).is_err());
    }
}

#[test]
fn compact_protocol_rejects_malformed_policy_and_preserves_inline_objects() {
    use telostate::protocol::handle_compact_line;
    let mut cust = Custodian::new(Store::open_in_memory().unwrap());
    let mut id = 0;
    let mut call = |req: Value| handle_compact_line(&mut cust, &req.to_string(), &mut id);

    let bad = call(
        json!({"op":"register_schema","schema_id":"bad","target":{"entry_kind":"bad"},
        "validation":{"additional_properties":[]}}),
    );
    assert_eq!(bad.error.unwrap().code, "invalid_argument");
    assert!(call(json!({"op":"create_dialogue","dialogue_id":"d"})).ok);
    let value = json!({"$telostate_blob":{"digest":"ordinary text"}});
    assert!(call(json!({"op":"append_entry","kind":"free","entry_id":"e","dialogue_id":"d","payload":value})).ok);
    let loaded = call(json!({"op":"get_entry","entry_id":"e"}));
    assert_eq!(loaded.result.unwrap()["payload"], value);
    assert!(
        call(
            json!({"op":"register_schema","schemaId":"free","target":{"entry_kind":"free"},
        "indexes":[{"field_name":"digest","path":"/$telostate_blob/digest","kind":"text"}]})
        )
        .ok
    );
    let found = call(
        json!({"op":"query_by_schema_field","schemaId":"free","fieldName":"digest",
        "dialogueId":"d","value":"ordinary text","includePayload":true}),
    );
    assert_eq!(found.result.unwrap()[0]["payload"], value);
}

#[test]
fn mirror_repairs_stale_and_partial_files_but_rejects_damaged_cold_start() {
    let root = Root::new();
    let path = root.0.join("schemas.json");
    let db = root.0.join("telostate.sqlite3");
    let mut store = Store::open_root(&root.0).unwrap();
    store.register_schema(&notes()).unwrap();
    let old = fs::read(&path).unwrap();
    store.register_schema(&docs()).unwrap();
    let current = fs::read(&path).unwrap();
    drop(store);

    let mut partial: Value = serde_json::from_slice(&current).unwrap();
    partial["schemas"].as_array_mut().unwrap().pop();
    let partial = serde_json::to_vec(&partial).unwrap();
    for bad in [&old, &partial, &b"{".to_vec()] {
        fs::write(&path, bad).unwrap();
        let store = Store::open_root(&root.0).unwrap();
        assert_eq!(store.list_schemas().unwrap(), vec![docs(), notes()]);
        assert_eq!(fs::read(&path).unwrap(), current);
    }
    fs::remove_file(&db).unwrap();
    fs::write(&path, &partial).unwrap();
    assert!(Store::open_root(&root.0).is_err());
    assert_eq!(fs::read(&path).unwrap(), partial);
    fs::write(&path, &current).unwrap();
    let mut store = Store::open_root(&root.0).unwrap();
    assert_eq!(store.list_schemas().unwrap(), vec![docs(), notes()]);
    store.unregister_schema("notes").unwrap();
    store.unregister_schema("docs").unwrap();
    drop(store);
    let empty = fs::read(&path).unwrap();
    fs::write(&path, old).unwrap();
    assert!(
        Store::open_root(&root.0)
            .unwrap()
            .list_schemas()
            .unwrap()
            .is_empty()
    );
    assert_eq!(fs::read(&path).unwrap(), empty);
    fs::remove_file(&db).unwrap();
    let mut store = Store::open_root(&root.0).unwrap();
    assert!(store.list_schemas().unwrap().is_empty());
    store.register_schema(&notes()).unwrap();
    let mirror: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(mirror["revision"], 5);
}

#[test]
fn legacy_unmarked_root_upgrades_without_cross_database_replay() {
    let root = Root::new();
    let db = root.0.join("alpha.sqlite");
    let other = root.0.join("beta.sqlite");
    let path = root.0.join("schemas.json");
    let mut store = Store::open(&db).unwrap();
    dialogue(&mut store).unwrap();
    store.register_schema(&docs()).unwrap();
    store
        .with_immediate_tx(|tx| {
            tx.execute_batch("DROP TABLE telostate_schema_head; DROP TABLE telostate_log_heads;")?;
            Ok(())
        })
        .unwrap();
    drop(store);
    fs::remove_file(root.0.join(".telostate-owner")).unwrap();
    fs::write(&path, serde_json::to_vec(&[notes()]).unwrap()).unwrap();
    assert!(Store::open(&other).is_err());
    assert!(!other.exists());
    let store = Store::open(&db).unwrap();
    assert_eq!(store.list_schemas().unwrap(), vec![docs()]);
    assert!(store.get_dialogue("a").is_ok());
    assert!(Store::open(&other).is_err());
    assert!(Store::open_root(&root.0).is_err());
    assert!(!other.exists());
    drop(store);
    fs::remove_file(&db).unwrap();
    assert!(Store::open(&other).is_err());
    fs::write(&path, serde_json::to_vec(&[notes()]).unwrap()).unwrap();
    assert_eq!(
        Store::open(&db).unwrap().list_schemas().unwrap(),
        vec![notes()]
    );
    let mirror: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(mirror["revision"], 1);
}

#[test]
fn concurrent_first_open_has_exactly_one_owner() {
    let root = Root::new();
    let barrier = std::sync::Barrier::new(2);
    std::thread::scope(|scope| {
        let open = |name: &str| {
            barrier.wait();
            Store::open(root.0.join(name)).is_ok()
        };
        let first = scope.spawn(move || open("alpha.sqlite"));
        let second = open("beta.sqlite");
        assert_ne!(first.join().unwrap(), second);
    });
    assert_ne!(
        root.0.join("alpha.sqlite").exists(),
        root.0.join("beta.sqlite").exists()
    );
}

#[test]
fn replay_cannot_repair_a_tail_while_another_connection_owns_the_writer_lock() {
    let root = Root::new();
    let mut writer = Store::open_root(&root.0).unwrap();
    dialogue(&mut writer).unwrap();
    let mut reader = Store::open_root(&root.0).unwrap();
    reader
        .with_immediate_tx(|tx| {
            tx.busy_timeout(std::time::Duration::ZERO)?;
            Ok(())
        })
        .unwrap();
    let log = root.0.join("entries/a.jsonl");
    let complete = fs::read(&log).unwrap();
    let mut torn = complete.clone();
    torn.extend_from_slice(br#"{"op":"append""#);
    writer
        .with_immediate_tx(|_| {
            fs::write(&log, &torn)?;
            assert!(matches!(
                reader.reconcile_jsonl_index(),
                Err(TelostateError::Storage(_))
            ));
            assert_eq!(fs::read(&log)?, torn);
            Ok(())
        })
        .unwrap();
    assert_eq!(
        reader.reconcile_jsonl_index().unwrap().truncated_torn_lines,
        1
    );
    assert_eq!(fs::read(log).unwrap(), complete);
}

#[test]
fn concurrent_rebuilds_preserve_the_latest_committed_revision() {
    let root = Root::new();
    let mut writer = Store::open_root(&root.0).unwrap();
    dialogue(&mut writer).unwrap();
    let mut reader = Store::open_root(&root.0).unwrap();
    let barrier = std::sync::Barrier::new(2);
    std::thread::scope(|scope| {
        let sync = &barrier;
        scope.spawn(move || {
            sync.wait();
            for n in 0..20 {
                writer.append_entry(entry(json!(n))).unwrap();
            }
        });
        barrier.wait();
        for _ in 0..10 {
            reader.rebuild_index_from_jsonl().unwrap();
        }
    });
    assert_eq!(reader.get_dialogue("a").unwrap().revision, 21);
    assert_eq!(reader.reconcile_jsonl_index().unwrap().entries_rebuilt, 0);
    assert_eq!(
        fs::read_to_string(root.0.join("entries/a.jsonl"))
            .unwrap()
            .lines()
            .count(),
        21
    );
}

#[test]
fn stale_logs_cannot_erase_entries_and_equal_revision_requires_matching_digest() {
    let root = Root::new();
    let log = root.0.join("entries/a.jsonl");
    let mut store = Store::open_root(&root.0).unwrap();
    dialogue(&mut store).unwrap();
    let stale = fs::read(&log).unwrap();
    let latest = store.append_entry(entry(json!("fresh"))).unwrap();
    let complete = fs::read_to_string(&log).unwrap();
    fs::write(&log, stale).unwrap();
    assert_eq!(store.reconcile_jsonl_index().unwrap().entries_rebuilt, 0);
    assert_eq!(store.rebuild_index_from_jsonl().unwrap().entries_rebuilt, 0);
    assert_eq!(store.get_dialogue("a").unwrap().revision, 2);
    assert_eq!(store.get_entry(&latest.entry_id).unwrap(), latest);
    fs::write(&log, complete.replace("fresh", "stale")).unwrap();
    assert!(store.reconcile_jsonl_index().is_err());
    assert_eq!(store.get_entry(&latest.entry_id).unwrap(), latest);
    fs::write(&log, complete).unwrap();
    store
        .with_immediate_tx(|tx| {
            tx.execute("UPDATE telostate_entries SET payload_json = 'null'", [])?;
            Ok(())
        })
        .unwrap();
    assert_eq!(store.reconcile_jsonl_index().unwrap().entries_rebuilt, 1);
    assert_eq!(store.get_entry(&latest.entry_id).unwrap(), latest);
}

#[test]
fn failed_commits_never_publish_appends_or_remove_logs() {
    let root = Root::new();
    let log = root.0.join("entries/a.jsonl");
    let mut store = Store::open_root(&root.0).unwrap();
    dialogue(&mut store).unwrap();
    let before = fs::read(&log).unwrap();
    store.with_immediate_tx(|tx| {
        tx.execute_batch("CREATE TABLE fail_commit (ref TEXT REFERENCES telostate_dialogues(dialogue_id) DEFERRABLE INITIALLY DEFERRED);
            CREATE TRIGGER fail_write AFTER INSERT ON telostate_pending_log
            BEGIN INSERT INTO fail_commit VALUES ('missing'); END;")?;
        Ok(())
    }).unwrap();
    assert!(store.append_entry(entry(json!("rejected"))).is_err());
    assert!(store.delete_dialogue("a").is_err());
    assert_eq!(fs::read(&log).unwrap(), before);
    drop(store);
    let store = Store::open_root(&root.0).unwrap();
    assert_eq!(store.get_dialogue("a").unwrap().revision, 1);
}

#[test]
fn interrupted_sync_resumes_partial_append_once_and_retries_committed_delete() {
    let root = Root::new();
    let log = root.0.join("entries/a.jsonl");
    let mut store = Store::open_root(&root.0).unwrap();
    dialogue(&mut store).unwrap();
    let before = fs::read(&log).unwrap();
    store.append_entry(entry(json!(1))).unwrap();
    let complete = fs::read(&log).unwrap();
    for end in [before.len() + 5, complete.len()] {
        store
            .with_immediate_tx(|tx| {
                tx.execute(
                    "INSERT INTO telostate_pending_log VALUES (1,'a',?1,?2)",
                    rusqlite::params![before.len(), &complete[before.len()..]],
                )?;
                Ok(())
            })
            .unwrap();
        fs::write(&log, &complete[..end]).unwrap();
        drop(store);
        store = Store::open_root(&root.0).unwrap();
        assert_eq!(fs::read(&log).unwrap(), complete);
        assert_eq!(store.get_dialogue("a").unwrap().revision, 2);
    }
    fs::remove_file(&log).unwrap();
    fs::create_dir(&log).unwrap();
    let error = store.delete_dialogue("a").unwrap_err();
    assert!(error.to_string().contains("SQLite committed"));
    assert!(matches!(
        store.get_dialogue("a"),
        Err(TelostateError::NotFound(_))
    ));
    drop(store);
    fs::remove_dir(&log).unwrap();
    fs::write(&log, &complete).unwrap();
    let mut store = Store::open_root(&root.0).unwrap();
    assert!(!log.exists());
    assert!(store.get_dialogue("a").is_err());
    dialogue(&mut store).unwrap();
    assert_eq!(store.get_dialogue("a").unwrap().revision, 1);
}
