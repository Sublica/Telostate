//! Runtime validation and field indexes for entry payloads and document snapshots.
use crate::dialogue::{backfill_schema, now_unix_ms, page_value, require_non_empty};
use crate::store::StorageBackend;
use crate::{Result, Store, TelostateError};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SchemaTarget {
    EntryKind(String),
    DocumentNamespace(String),
}

impl SchemaTarget {
    pub fn target_kind_str(&self) -> &'static str {
        match self {
            Self::EntryKind(_) => "entry",
            Self::DocumentNamespace(_) => "document",
        }
    }

    pub fn target_name(&self) -> &str {
        match self {
            Self::EntryKind(name) | Self::DocumentNamespace(name) => name,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SchemaValueType {
    String,
    Integer,
    Number,
    Boolean,
    Array,
    Object,
}

impl SchemaValueType {
    fn matches(self, value: &Value) -> bool {
        match self {
            Self::String => value.is_string(),
            Self::Integer => value.is_i64() || value.is_u64(),
            Self::Number => value.is_number(),
            Self::Boolean => value.is_boolean(),
            Self::Array => value.is_array(),
            Self::Object => value.is_object(),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub enum AdditionalPropertiesPolicy {
    #[default]
    Allow,
    Deny,
    Schema(Box<PayloadSchema>),
}

impl Serialize for AdditionalPropertiesPolicy {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        match self {
            Self::Allow => serializer.serialize_bool(true),
            Self::Deny => serializer.serialize_bool(false),
            Self::Schema(schema) => schema.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for AdditionalPropertiesPolicy {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        struct PolicyVisitor;
        impl<'de> serde::de::Visitor<'de> for PolicyVisitor {
            type Value = AdditionalPropertiesPolicy;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a boolean or a schema object")
            }

            fn visit_bool<E>(self, allow: bool) -> std::result::Result<Self::Value, E> {
                Ok(if allow {
                    Self::Value::Allow
                } else {
                    Self::Value::Deny
                })
            }

            fn visit_map<M: serde::de::MapAccess<'de>>(
                self,
                map: M,
            ) -> std::result::Result<Self::Value, M::Error> {
                let schema =
                    PayloadSchema::deserialize(serde::de::value::MapAccessDeserializer::new(map))?;
                Ok(Self::Value::Schema(Box::new(schema)))
            }
        }
        deserializer.deserialize_any(PolicyVisitor)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PayloadSchema {
    #[serde(rename = "type", default, skip_serializing_if = "Option::is_none")]
    pub value_type: Option<SchemaValueType>,
    #[serde(default)]
    pub nullable: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub required: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub properties: BTreeMap<String, PayloadSchema>,
    #[serde(default, alias = "additionalProperties")]
    pub additional_properties: AdditionalPropertiesPolicy,
    #[serde(
        rename = "enum",
        default,
        alias = "enum_values",
        skip_serializing_if = "Option::is_none"
    )]
    pub enum_values: Option<Vec<Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub items: Option<Box<PayloadSchema>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IndexValueKind {
    Text,
    Int,
    Bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexFieldSpec {
    pub field_name: String,
    pub path: String,
    #[serde(alias = "kind", alias = "scalar_kind")]
    pub value_kind: IndexValueKind,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SchemaSpec {
    pub schema_id: String,
    pub target: SchemaTarget,
    #[serde(default)]
    pub validation: PayloadSchema,
    #[serde(default)]
    pub indexes: Vec<IndexFieldSpec>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum SchemaScalarValue {
    Bool(bool),
    Int(i64),
    Text(String),
}

impl From<&str> for SchemaScalarValue {
    fn from(value: &str) -> Self {
        Self::Text(value.to_owned())
    }
}
impl From<String> for SchemaScalarValue {
    fn from(value: String) -> Self {
        Self::Text(value)
    }
}
impl From<i64> for SchemaScalarValue {
    fn from(value: i64) -> Self {
        Self::Int(value)
    }
}
impl From<bool> for SchemaScalarValue {
    fn from(value: bool) -> Self {
        Self::Bool(value)
    }
}

impl SchemaScalarValue {
    fn encode(self) -> (String, Option<i64>) {
        match self {
            Self::Text(s) => (s, None),
            Self::Int(i) => (i.to_string(), Some(i)),
            Self::Bool(b) => (b.to_string(), Some(i64::from(b))),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProjectedTargetKind {
    Entry,
    Document,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueryBySchemaFieldRequest {
    #[serde(alias = "schemaId")]
    pub schema_id: String,
    #[serde(alias = "fieldName")]
    pub field_name: String,
    pub value: SchemaScalarValue,
    #[serde(default, alias = "dialogueId")]
    pub dialogue_id: Option<String>,
    #[serde(default)]
    pub limit: Option<usize>,
    #[serde(default)]
    pub offset: Option<usize>,
    #[serde(default, alias = "includePayload")]
    pub include_payload: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SchemaProjectionMatch {
    pub target_kind: ProjectedTargetKind,
    pub target_id: String,
    pub dialogue_id: String,
    pub schema_id: String,
    pub field_name: String,
    pub val_text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub val_int: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload: Option<Value>,
}

impl PayloadSchema {
    fn object_rules(&self) -> bool {
        !self.properties.is_empty()
            || !self.required.is_empty()
            || self.additional_properties != AdditionalPropertiesPolicy::Allow
    }

    fn check_definition(&self, path: &str) -> Result<()> {
        let invalid = |reason: &str| TelostateError::InvalidArgument(format!("{path}: {reason}"));
        if self.object_rules()
            && (self.items.is_some()
                || self
                    .value_type
                    .is_some_and(|t| t != SchemaValueType::Object))
        {
            return Err(invalid("object constraints require an object"));
        }
        if self.items.is_some() && self.value_type.is_some_and(|t| t != SchemaValueType::Array) {
            return Err(invalid("items requires an array"));
        }
        let mut seen = BTreeSet::new();
        for name in &self.required {
            require_non_empty("required field", name)?;
            if !seen.insert(name) {
                return Err(invalid("duplicate required field"));
            }
            if self.additional_properties == AdditionalPropertiesPolicy::Deny
                && !self.properties.contains_key(name)
            {
                return Err(invalid(
                    "required field disallowed by additional_properties",
                ));
            }
        }
        for (name, sub) in &self.properties {
            sub.check_definition(&format!("{path}.{name}"))?;
        }
        if let AdditionalPropertiesPolicy::Schema(sub) = &self.additional_properties {
            sub.check_definition(&format!("{path}.*"))?;
        }
        if let Some(items) = &self.items {
            items.check_definition(&format!("{path}[]"))?;
        }
        if let Some(values) = &self.enum_values {
            if values.is_empty() {
                return Err(invalid("enum cannot be empty"));
            }
            for value in values {
                self.validate(value, path)
                    .map_err(TelostateError::InvalidArgument)?;
            }
        }
        Ok(())
    }

    fn validate(&self, value: &Value, path: &str) -> std::result::Result<(), String> {
        if value.is_null() && self.nullable {
            return Ok(());
        }
        if let Some(ty) = self.value_type
            && !ty.matches(value)
        {
            return Err(format!("{path}: expected {ty:?}"));
        }
        if self
            .enum_values
            .as_ref()
            .is_some_and(|values| !values.contains(value))
        {
            return Err(format!("{path}: value outside enum"));
        }
        if self.object_rules() {
            let obj = value
                .as_object()
                .ok_or_else(|| format!("{path}: expected object"))?;
            for key in &self.required {
                if !obj.contains_key(key) {
                    return Err(format!("{path}.{key}: missing required field"));
                }
            }
            for (key, child) in obj {
                let sub = match self.properties.get(key) {
                    Some(sub) => sub,
                    None => match &self.additional_properties {
                        AdditionalPropertiesPolicy::Allow => continue,
                        AdditionalPropertiesPolicy::Deny => {
                            return Err(format!("{path}.{key}: additional property denied"));
                        }
                        AdditionalPropertiesPolicy::Schema(sub) => sub,
                    },
                };
                sub.validate(child, &format!("{path}.{key}"))?;
            }
        }
        if let Some(items) = &self.items {
            let array = value
                .as_array()
                .ok_or_else(|| format!("{path}: expected array"))?;
            for (i, item) in array.iter().enumerate() {
                items.validate(item, &format!("{path}[{i}]"))?;
            }
        }
        Ok(())
    }
}

impl IndexFieldSpec {
    fn segments(&self) -> Result<Vec<String>> {
        let path = self.path.as_str();
        let invalid = || TelostateError::InvalidArgument(format!("invalid index path: {path}"));
        require_non_empty("index path", path)?;
        if let Some(pointer) = path.strip_prefix('/') {
            return pointer
                .split('/')
                .map(|token| {
                    let mut chars = token.chars();
                    let mut key = String::new();
                    while let Some(c) = chars.next() {
                        key.push(if c == '~' {
                            match chars.next() {
                                Some('0') => '~',
                                Some('1') => '/',
                                _ => return Err(invalid()),
                            }
                        } else {
                            c
                        });
                    }
                    Ok(key)
                })
                .collect();
        }
        if path == "$" {
            return Ok(Vec::new());
        }
        let mut keys = Vec::new();
        for segment in path.strip_prefix("$.").unwrap_or(path).split('.') {
            if segment.is_empty() {
                return Err(invalid());
            }
            let (key, mut rest) = segment.split_at(segment.find('[').unwrap_or(segment.len()));
            if key.contains(']') {
                return Err(invalid());
            }
            if !key.is_empty() {
                keys.push(key.to_owned());
            }
            while !rest.is_empty() {
                let (idx, tail) = rest
                    .strip_prefix('[')
                    .and_then(|s| s.split_once(']'))
                    .ok_or_else(invalid)?;
                if idx.is_empty() || idx == "*" {
                    keys.push("*".into());
                } else if idx.parse::<usize>().is_ok() {
                    keys.push(idx.to_owned());
                } else {
                    return Err(invalid());
                }
                rest = tail;
            }
        }
        Ok(keys)
    }

    fn project(
        &self,
        payload: &Value,
        mut emit: impl FnMut(SchemaScalarValue) -> Result<()>,
    ) -> Result<()> {
        let mut values = vec![payload];
        for key in self.segments()? {
            let mut next = Vec::new();
            for value in values {
                match value {
                    Value::Array(array) if key == "*" || key == "[]" => next.extend(array),
                    Value::Array(array) => {
                        if let Ok(i) = key.parse::<usize>()
                            && key == i.to_string()
                        {
                            next.extend(array.get(i));
                        }
                    }
                    Value::Object(map) => next.extend(map.get(&key)),
                    _ => {}
                }
            }
            values = next;
        }
        for value in values {
            let elements = value
                .as_array()
                .map_or_else(|| std::slice::from_ref(value), Vec::as_slice);
            for element in elements {
                let scalar = match self.value_kind {
                    IndexValueKind::Text => element.as_str().map(SchemaScalarValue::from),
                    IndexValueKind::Bool => element.as_bool().map(SchemaScalarValue::Bool),
                    IndexValueKind::Int => element.as_i64().map(SchemaScalarValue::Int),
                };
                if let Some(scalar) = scalar {
                    emit(scalar)?;
                }
            }
        }
        Ok(())
    }
}

impl SchemaSpec {
    fn check_definition(&self) -> Result<()> {
        require_non_empty("schema_id", &self.schema_id)?;
        require_non_empty("target name", self.target.target_name())?;
        self.validation.check_definition("$")?;
        let mut fields = BTreeSet::new();
        for index in &self.indexes {
            require_non_empty("field_name", &index.field_name)?;
            if !fields.insert(&index.field_name) {
                return Err(TelostateError::InvalidArgument(format!(
                    "duplicate index field: {}",
                    index.field_name
                )));
            }
            index.segments()?;
        }
        Ok(())
    }

    pub(crate) fn project(
        &self,
        tx: &Transaction<'_>,
        dialogue_id: &str,
        id: &str,
        value: &Value,
    ) -> Result<()> {
        if self.indexes.is_empty() {
            return Ok(());
        }
        let mut stmt = tx.prepare_cached(
            "INSERT INTO schema_projections
             (target_kind, target_id, dialogue_id, schema_id, field_name, val_text, val_int)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7) ON CONFLICT DO NOTHING",
        )?;
        for index in &self.indexes {
            index.project(value, |scalar| {
                let (text, int) = scalar.encode();
                stmt.execute(params![
                    self.target.target_kind_str(),
                    id,
                    dialogue_id,
                    self.schema_id,
                    index.field_name,
                    text,
                    int
                ])?;
                Ok(())
            })?;
        }
        Ok(())
    }
}

pub(crate) fn active_schema(
    conn: &Connection,
    kind: &str,
    name: &str,
) -> Result<Option<SchemaSpec>> {
    let spec = conn
        .prepare_cached(
            "SELECT spec_json FROM telostate_schemas WHERE target_kind = ?1 AND target_name = ?2",
        )?
        .query_row([kind, name], |row| row.get::<_, String>(0))
        .optional()?;
    Ok(spec.map(|s| serde_json::from_str(&s)).transpose()?)
}

pub(crate) fn clear_target(
    tx: &Transaction<'_>,
    kind: &str,
    dialogue_id: &str,
    id: &str,
) -> Result<()> {
    tx.execute("DELETE FROM schema_projections WHERE target_kind = ?1 AND dialogue_id = ?2 AND target_id = ?3",
               [kind, dialogue_id, id])?;
    Ok(())
}

pub(crate) fn validate_and_project(
    tx: &Transaction<'_>,
    kind: &str,
    name: &str,
    dialogue_id: &str,
    id: &str,
    value: &Value,
) -> Result<()> {
    let spec = active_schema(tx, kind, name)?;
    if let Some(spec) = &spec {
        spec.validation.validate(value, "$").map_err(|reason| {
            TelostateError::SchemaValidation {
                schema_id: spec.schema_id.clone(),
                target: format!("{kind}:{name}"),
                reason,
            }
        })?;
    }
    // A document may have changed namespaces, including to an unregistered one.
    if kind == "document" || spec.is_some() {
        clear_target(tx, kind, dialogue_id, id)?;
    }
    if let Some(spec) = spec {
        spec.project(tx, dialogue_id, id, value)?;
    }
    Ok(())
}

pub(crate) fn read_specs(conn: &Connection) -> Result<Vec<SchemaSpec>> {
    let mut stmt = conn.prepare("SELECT spec_json FROM telostate_schemas ORDER BY schema_id")?;
    let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
    rows.map(|row| Ok(serde_json::from_str(&row?)?)).collect()
}

fn insert_spec(tx: &Transaction<'_>, spec: &SchemaSpec) -> Result<()> {
    tx.execute("INSERT INTO telostate_schemas (schema_id, target_kind, target_name, spec_json, updated_at_ms)
                VALUES (?1, ?2, ?3, ?4, ?5)",
                params![spec.schema_id, spec.target.target_kind_str(), spec.target.target_name(),
                        serde_json::to_string(spec)?, now_unix_ms()])?;
    Ok(())
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SchemaMirror {
    revision: u64,
    digest: String,
    schemas: Vec<SchemaSpec>,
}

fn schema_digest(revision: u64, specs: &[SchemaSpec]) -> Result<String> {
    Ok(blake3::hash(&serde_json::to_vec(&(revision, specs))?)
        .to_hex()
        .to_string())
}

fn schema_head(conn: &Connection) -> Result<Option<(u64, String)>> {
    Ok(conn
        .query_row(
            "SELECT revision, digest FROM telostate_schema_head WHERE singleton = 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?)
}

fn save_head(tx: &Transaction<'_>, revision: u64, specs: &[SchemaSpec]) -> Result<()> {
    tx.execute(
        "INSERT OR REPLACE INTO telostate_schema_head VALUES (1, ?1, ?2)",
        params![revision, schema_digest(revision, specs)?],
    )?;
    Ok(())
}

fn read_mirror(backend: &StorageBackend) -> Result<Option<Vec<u8>>> {
    let StorageBackend::Disk { schemas_path, .. } = backend else {
        return Ok(None);
    };
    match fs::read(schemas_path) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

fn invalid_registry() -> TelostateError {
    TelostateError::InvalidArgument(
        "schema registry does not match its committed revision and digest".into(),
    )
}

pub(crate) fn initialize_registry(
    tx: &Transaction<'_>,
    backend: &StorageBackend,
    cold: bool,
) -> Result<()> {
    if schema_head(tx)?.is_some() {
        return Ok(());
    }
    // Only a database without Telostate tables can bootstrap from an
    // unversioned file. An existing empty registry is authoritative.
    let mut specs = read_specs(tx)?;
    let mut revision = u64::from(!specs.is_empty());
    if cold && let Some(bytes) = read_mirror(backend)? {
        if bytes.trim_ascii_start().starts_with(b"[") {
            specs = serde_json::from_slice(&bytes)?;
            specs.sort_by(|a, b| a.schema_id.cmp(&b.schema_id));
            revision = 1;
        } else {
            let mirror: SchemaMirror = serde_json::from_slice(&bytes)?;
            if (mirror.revision == 0 && !mirror.schemas.is_empty())
                || mirror.digest != schema_digest(mirror.revision, &mirror.schemas)?
            {
                return Err(invalid_registry());
            }
            revision = mirror.revision;
            specs = mirror.schemas;
        }
        for spec in &specs {
            spec.check_definition()?;
            insert_spec(tx, spec)?;
        }
    }
    save_head(tx, revision, &specs)
}

// A damaged table may be repaired only from an exact copy of the committed
// registry. A stale or partially written mirror never gets a vote.
pub(crate) fn restore_schemas(tx: &Transaction<'_>, backend: &StorageBackend) -> Result<bool> {
    let (revision, digest) = schema_head(tx)?.ok_or_else(invalid_registry)?;
    let specs = read_specs(tx)?;
    if digest == schema_digest(revision, &specs)? {
        return Ok(false);
    }
    let bytes = read_mirror(backend)?.ok_or_else(invalid_registry)?;
    let mirror: SchemaMirror = serde_json::from_slice(&bytes)?;
    if revision != mirror.revision
        || digest != mirror.digest
        || digest != schema_digest(revision, &mirror.schemas)?
        || !specs.iter().all(|s| mirror.schemas.contains(s))
    {
        return Err(invalid_registry());
    }
    for spec in mirror.schemas.iter().filter(|s| !specs.contains(s)) {
        spec.check_definition()?;
        insert_spec(tx, spec)?;
    }
    Ok(true)
}

impl Store {
    pub(crate) fn sync_schema_mirror(&mut self) -> Result<()> {
        if matches!(self.backend, StorageBackend::Memory { .. }) {
            return Ok(());
        }
        // Re-read after commit so a delayed publisher cannot replace a
        // concurrent writer's newer mirror with its own snapshot.
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let (revision, digest) = schema_head(&tx)?.ok_or_else(invalid_registry)?;
        let previous = read_mirror(&self.backend)?;
        if revision == 0 && previous.is_none() {
            return Ok(());
        }
        let schemas = read_specs(&tx)?;
        if digest != schema_digest(revision, &schemas)? {
            return Err(invalid_registry());
        }
        let bytes = serde_json::to_vec(&SchemaMirror {
            revision,
            digest,
            schemas,
        })?;
        if previous.as_deref() != Some(&bytes) {
            self.backend.mirror_schemas(&bytes)?;
        }
        tx.commit()?;
        Ok(())
    }

    pub fn register_schema(&mut self, spec: &SchemaSpec) -> Result<()> {
        self.register_schemas(std::slice::from_ref(spec))
    }

    pub fn register_schemas(&mut self, specs: &[SchemaSpec]) -> Result<()> {
        for spec in specs {
            spec.check_definition()?;
        }
        self.edit_schemas(|current| {
            for spec in specs {
                current.retain(|s| s.schema_id != spec.schema_id && s.target != spec.target);
                current.push(spec.clone());
            }
        })?;
        Ok(())
    }

    pub fn unregister_schema(&mut self, schema_id: &str) -> Result<bool> {
        require_non_empty("schema_id", schema_id)?;
        self.edit_schemas(|specs| specs.retain(|s| s.schema_id != schema_id))
    }

    fn edit_schemas(&mut self, edit: impl FnOnce(&mut Vec<SchemaSpec>)) -> Result<bool> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let (revision, digest) = schema_head(&tx)?.ok_or_else(invalid_registry)?;
        let before = read_specs(&tx)?;
        if digest != schema_digest(revision, &before)? {
            return Err(invalid_registry());
        }
        let mut after = before.clone();
        edit(&mut after);
        after.sort_by(|a, b| a.schema_id.cmp(&b.schema_id));
        if before == after {
            tx.commit()?;
            self.sync_schema_mirror()?;
            return Ok(false);
        }

        for old in before.iter().filter(|s| !after.contains(s)) {
            tx.execute(
                "DELETE FROM schema_projections WHERE schema_id = ?1",
                [&old.schema_id],
            )?;
            tx.execute(
                "DELETE FROM telostate_schemas WHERE schema_id = ?1",
                [&old.schema_id],
            )?;
        }
        for new in after.iter().filter(|s| !before.contains(s)) {
            insert_spec(&tx, new)?;
            backfill_schema(&tx, &self.backend, new)?;
        }
        if let StorageBackend::Disk { schemas_path, .. } = &self.backend
            && schemas_path.is_dir()
        {
            return Err(std::io::Error::from(std::io::ErrorKind::IsADirectory).into());
        }
        save_head(
            &tx,
            revision.checked_add(1).ok_or_else(invalid_registry)?,
            &after,
        )?;
        tx.commit()?;
        self.sync_schema_mirror()
            .map_err(crate::store::pending_sync)?;
        Ok(true)
    }

    pub fn get_schema(&self, schema_id: &str) -> Result<SchemaSpec> {
        let raw: String = self
            .conn
            .query_row(
                "SELECT spec_json FROM telostate_schemas WHERE schema_id = ?1",
                [schema_id],
                |row| row.get(0),
            )
            .optional()?
            .ok_or_else(|| TelostateError::NotFound(format!("schema {schema_id}")))?;
        Ok(serde_json::from_str(&raw)?)
    }

    pub fn list_schemas(&self) -> Result<Vec<SchemaSpec>> {
        read_specs(&self.conn)
    }

    pub fn query_by_schema_field(
        &self,
        req: QueryBySchemaFieldRequest,
    ) -> Result<Vec<SchemaProjectionMatch>> {
        require_non_empty("schema_id", &req.schema_id)?;
        require_non_empty("field_name", &req.field_name)?;
        let (text, int) = req.value.encode();
        let limit = req.limit.map(page_value).transpose()?.unwrap_or(-1);
        let offset = page_value(req.offset.unwrap_or_default())?;
        // Compare both columns, including NULL, to distinguish text from integers and booleans.
        let mut sql = String::from(
            "SELECT target_kind, target_id, dialogue_id FROM schema_projections
            WHERE schema_id = ?1 AND field_name = ?2 AND val_text = ?3 AND val_int IS ?4",
        );
        if req.dialogue_id.is_some() {
            sql.push_str(" AND dialogue_id = ?7");
        }
        sql.push_str(" ORDER BY dialogue_id, target_id LIMIT ?5 OFFSET ?6");
        let mut stmt = self.conn.prepare_cached(&sql)?;
        let mut rows = if let Some(dialogue_id) = &req.dialogue_id {
            stmt.query(params![
                req.schema_id,
                req.field_name,
                text,
                int,
                limit,
                offset,
                dialogue_id
            ])?
        } else {
            stmt.query(params![
                req.schema_id,
                req.field_name,
                text,
                int,
                limit,
                offset
            ])?
        };
        let mut matches = Vec::new();
        while let Some(row) = rows.next()? {
            let target_kind = match row.get::<_, String>(0)?.as_str() {
                "entry" => ProjectedTargetKind::Entry,
                "document" => ProjectedTargetKind::Document,
                _ => return Err(TelostateError::Storage(rusqlite::Error::InvalidQuery)),
            };
            let target_id: String = row.get(1)?;
            let dialogue_id: String = row.get(2)?;
            let payload = if req.include_payload {
                Some(match target_kind {
                    ProjectedTargetKind::Entry => self.get_entry(&target_id)?.payload,
                    ProjectedTargetKind::Document => {
                        self.get_document(&dialogue_id, &target_id)?.snapshot
                    }
                })
            } else {
                None
            };
            matches.push(SchemaProjectionMatch {
                target_kind,
                target_id,
                dialogue_id,
                schema_id: req.schema_id.clone(),
                field_name: req.field_name.clone(),
                val_text: text.clone(),
                val_int: int,
                payload,
            });
        }
        Ok(matches)
    }
}
