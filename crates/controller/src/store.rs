use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use connect_core::logging::ErrorChain;
use connect_core::{NodeRegistration, StreamDefinition, StreamStatus, protocol_compatible};

#[derive(Debug, Clone, PartialEq)]
pub struct StoredStream {
    pub spec: StreamDefinition,
    pub generation: u64,
    pub revision: u64,
    pub source_revision: u64,
    pub owner: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct StoredStreamSet {
    pub owner: String,
    pub revision: u64,
    pub streams: Vec<StoredStream>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct StreamSetWrite {
    pub stream_set: StoredStreamSet,
    pub changed: bool,
    pub deleted: Vec<String>,
    pub actions: std::collections::BTreeMap<String, StreamSetMemberAction>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamSetMemberAction {
    Created,
    Updated,
    Unchanged,
}

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("connecting to database")]
    Connect(#[source] sqlx::Error),
    #[error("database query failed")]
    Query(#[source] sqlx::Error),
    #[error("decoding stored json")]
    Decode(#[source] sqlx::Error),
    #[error("stored {field} must be positive, got {value}")]
    InvalidCounter { field: &'static str, value: i64 },
    #[error("{field} exceeds the database counter range: {value}")]
    CounterTooLarge { field: &'static str, value: u64 },
    #[error("stream write precondition failed")]
    PreconditionFailed,
    #[error("stream {name:?} is owned by another workflow")]
    OwnershipConflict { name: String },
    #[error("stream set contains duplicate stream {name:?}")]
    DuplicateStreamName { name: String },
    #[error("this controller does not hold the controller lease")]
    NotLeader,
    #[error(
        "database schema is at version {found}; this controller supports version {supported}. \
         Run a controller release that supports version {found}, or point DATABASE_URL at another database"
    )]
    SchemaVersion { found: i32, supported: i32 },
}

const SCHEMA_VERSION: i32 = 5;

const LEASE_ADDRESS_MIGRATION: &str =
    "ALTER TABLE controller_lease ADD COLUMN IF NOT EXISTS address TEXT";

const LOCAL_ENDPOINT_MIGRATION: [&str; 2] = [
    "UPDATE streams
        SET definition = jsonb_set(definition, '{source}', jsonb_build_object('input',
              jsonb_build_object('id', 'camera') || (definition->'source'->'device')))
      WHERE definition->'source' ? 'device'",
    "UPDATE streams
        SET definition = jsonb_set(definition, '{destinations}', (
              SELECT jsonb_agg(
                       CASE WHEN destination ? 'device'
                            THEN (destination - 'device') || jsonb_build_object('output',
                                   jsonb_build_object('id', 'player') || (destination->'device'))
                            ELSE destination END
                       ORDER BY position)
                FROM jsonb_array_elements(definition->'destinations') WITH ORDINALITY AS t(destination, position)))
      WHERE EXISTS (
              SELECT 1 FROM jsonb_array_elements(definition->'destinations') AS destination
               WHERE destination ? 'device')",
];

const LOCAL_ENDPOINT_NETWORK_MIGRATION: [&str; 2] = [
    "UPDATE streams
        SET definition = definition #- '{source,input,network}'
      WHERE definition->'source'->'input' ? 'network'",
    "UPDATE streams
        SET definition = jsonb_set(definition, '{destinations}', (
              SELECT jsonb_agg(
                       CASE WHEN destination->'output' ? 'network'
                            THEN destination #- '{output,network}'
                            ELSE destination END
                       ORDER BY position)
                FROM jsonb_array_elements(definition->'destinations') WITH ORDINALITY AS t(destination, position)))
      WHERE EXISTS (
              SELECT 1 FROM jsonb_array_elements(definition->'destinations') AS destination
               WHERE destination->'output' ? 'network')",
];

fn positive_counter(value: i64, field: &'static str) -> Result<u64, StoreError> {
    if value <= 0 {
        return Err(StoreError::InvalidCounter { field, value });
    }
    Ok(value as u64)
}

fn database_counter(value: u64, field: &'static str) -> Result<i64, StoreError> {
    i64::try_from(value).map_err(|_| StoreError::CounterTooLarge { field, value })
}

#[async_trait]
#[allow(
    clippy::double_must_use,
    reason = "async_trait emits must_use on futures"
)]
pub trait StateStore: Send + Sync {
    async fn load_streams(&self) -> Result<Vec<StoredStream>, StoreError>;
    async fn load_stream_sets(&self) -> Result<Vec<StoredStreamSet>, StoreError>;
    async fn create_stream(&self, stream: &StreamDefinition) -> Result<StoredStream, StoreError>;
    async fn update_stream(
        &self,
        stream: &StreamDefinition,
        expected_revision: u64,
    ) -> Result<StoredStream, StoreError>;
    async fn delete_stream(&self, name: &str, expected_revision: u64) -> Result<(), StoreError>;
    async fn create_stream_set(
        &self,
        owner: &str,
        streams: &[StreamDefinition],
        prune: bool,
    ) -> Result<StreamSetWrite, StoreError>;
    async fn update_stream_set(
        &self,
        owner: &str,
        streams: &[StreamDefinition],
        prune: bool,
        expected_revision: u64,
    ) -> Result<StreamSetWrite, StoreError>;
    async fn load_nodes(&self) -> Result<Vec<NodeRegistration>, StoreError>;
    async fn upsert_node(&self, registration: &NodeRegistration) -> Result<(), StoreError>;
    async fn delete_node(&self, id: &str) -> Result<(), StoreError>;

    async fn load_stream_statuses(&self) -> Result<Vec<StreamStatus>, StoreError>;

    async fn save_stream_statuses(&self, statuses: &[StreamStatus]) -> Result<(), StoreError>;
}

fn decode_registrations(rows: Vec<(String, serde_json::Value)>) -> Vec<NodeRegistration> {
    rows.into_iter()
        .filter_map(
            |(id, value)| match serde_json::from_value::<NodeRegistration>(value) {
                Ok(registration) if !protocol_compatible(registration.protocol_version) => {
                    tracing::warn!(
                        node_id = %id,
                        protocol_version = registration.protocol_version,
                        "dropping a stored registration speaking a protocol version this build no longer serves; the node re-registers on its next heartbeat"
                    );
                    None
                }
                Ok(registration) => Some(registration),
                Err(error) => {
                    tracing::warn!(
                        node_id = %id,
                        error = %ErrorChain(&error),
                        "dropping a stored registration this build cannot read; the node re-registers on its next heartbeat"
                    );
                    None
                }
            },
        )
        .collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeaseTerm {
    pub epoch: u64,
}

pub struct PgStore {
    pool: sqlx::PgPool,

    epoch: Arc<AtomicU64>,

    term: u64,
}

impl PgStore {
    pub async fn connect(url: &str) -> Result<Self, StoreError> {
        let pool = Self::connect_with_retry(url, 30, Duration::from_secs(1)).await?;
        let store = Self {
            pool,
            epoch: Arc::new(AtomicU64::new(0)),
            term: 0,
        };
        store.ensure_schema().await?;
        Ok(store)
    }

    async fn connect_with_retry(
        url: &str,
        attempts: u32,
        backoff: Duration,
    ) -> Result<sqlx::PgPool, StoreError> {
        let options = sqlx::postgres::PgPoolOptions::new().max_connections(5);
        let mut last = None;
        for attempt in 1..=attempts {
            match options.clone().connect(url).await {
                Ok(pool) => return Ok(pool),
                Err(error) => {
                    tracing::warn!(attempt, error = %ErrorChain(&error), "postgres not ready, retrying");
                    last = Some(error);
                    tokio::time::sleep(backoff).await;
                }
            }
        }
        Err(StoreError::Connect(last.expect("attempts >= 1")))
    }

    async fn ensure_schema(&self) -> Result<(), StoreError> {
        let mut transaction = self.pool.begin().await.map_err(StoreError::Query)?;
        sqlx::query("SELECT pg_advisory_xact_lock(764704167169839731)")
            .execute(&mut *transaction)
            .await
            .map_err(StoreError::Query)?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS schema_version (
               id BOOLEAN PRIMARY KEY CHECK (id),
               version INTEGER NOT NULL
             )",
        )
        .execute(&mut *transaction)
        .await
        .map_err(StoreError::Query)?;
        let recorded: Option<i32> =
            sqlx::query_scalar("SELECT version FROM schema_version WHERE id")
                .fetch_optional(&mut *transaction)
                .await
                .map_err(StoreError::Query)?;
        if let Some(found) = recorded {
            if found == SCHEMA_VERSION {
                return Ok(());
            }
            if !(1..SCHEMA_VERSION).contains(&found) {
                return Err(StoreError::SchemaVersion {
                    found,
                    supported: SCHEMA_VERSION,
                });
            }
            let mut steps: Vec<&str> = Vec::new();
            if found < 2 {
                steps.extend([
                    "ALTER TABLE streams ADD COLUMN source_revision BIGINT",
                    "UPDATE streams SET source_revision = revision",
                    "ALTER TABLE streams ALTER COLUMN source_revision SET NOT NULL",
                ]);
            }
            if found < 3 {
                steps.extend(LOCAL_ENDPOINT_MIGRATION);
            }
            if found < 4 {
                steps.push(LEASE_ADDRESS_MIGRATION);
            }
            if found < 5 {
                steps.extend(LOCAL_ENDPOINT_NETWORK_MIGRATION);
            }
            for step in steps {
                sqlx::query(step)
                    .execute(&mut *transaction)
                    .await
                    .map_err(StoreError::Query)?;
            }
            sqlx::query("UPDATE schema_version SET version = $1 WHERE id")
                .bind(SCHEMA_VERSION)
                .execute(&mut *transaction)
                .await
                .map_err(StoreError::Query)?;
            transaction.commit().await.map_err(StoreError::Query)?;
            return Ok(());
        }
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS streams (name TEXT PRIMARY KEY, definition JSONB NOT NULL)",
        )
        .execute(&mut *transaction)
        .await
        .map_err(StoreError::Query)?;
        sqlx::query("CREATE SEQUENCE IF NOT EXISTS stream_revision_seq")
            .execute(&mut *transaction)
            .await
            .map_err(StoreError::Query)?;
        sqlx::query("ALTER TABLE streams ADD COLUMN IF NOT EXISTS generation BIGINT")
            .execute(&mut *transaction)
            .await
            .map_err(StoreError::Query)?;
        sqlx::query("ALTER TABLE streams ADD COLUMN IF NOT EXISTS revision BIGINT")
            .execute(&mut *transaction)
            .await
            .map_err(StoreError::Query)?;
        sqlx::query("UPDATE streams SET generation = 1 WHERE generation IS NULL")
            .execute(&mut *transaction)
            .await
            .map_err(StoreError::Query)?;
        sqlx::query(
            "UPDATE streams SET revision = nextval('stream_revision_seq') WHERE revision IS NULL",
        )
        .execute(&mut *transaction)
        .await
        .map_err(StoreError::Query)?;
        sqlx::query("ALTER TABLE streams ALTER COLUMN generation SET NOT NULL")
            .execute(&mut *transaction)
            .await
            .map_err(StoreError::Query)?;
        sqlx::query("ALTER TABLE streams ALTER COLUMN revision SET NOT NULL")
            .execute(&mut *transaction)
            .await
            .map_err(StoreError::Query)?;
        sqlx::query("ALTER TABLE streams ADD COLUMN IF NOT EXISTS source_revision BIGINT")
            .execute(&mut *transaction)
            .await
            .map_err(StoreError::Query)?;
        sqlx::query("UPDATE streams SET source_revision = revision WHERE source_revision IS NULL")
            .execute(&mut *transaction)
            .await
            .map_err(StoreError::Query)?;
        sqlx::query("ALTER TABLE streams ALTER COLUMN source_revision SET NOT NULL")
            .execute(&mut *transaction)
            .await
            .map_err(StoreError::Query)?;
        sqlx::query("CREATE SEQUENCE IF NOT EXISTS stream_set_revision_seq")
            .execute(&mut *transaction)
            .await
            .map_err(StoreError::Query)?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS stream_sets (
               owner TEXT PRIMARY KEY,
               revision BIGINT NOT NULL
             )",
        )
        .execute(&mut *transaction)
        .await
        .map_err(StoreError::Query)?;
        sqlx::query(
            "ALTER TABLE streams ADD COLUMN IF NOT EXISTS owner TEXT
             REFERENCES stream_sets(owner) ON DELETE RESTRICT",
        )
        .execute(&mut *transaction)
        .await
        .map_err(StoreError::Query)?;
        sqlx::query("CREATE INDEX IF NOT EXISTS streams_owner_idx ON streams(owner)")
            .execute(&mut *transaction)
            .await
            .map_err(StoreError::Query)?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS nodes (id TEXT PRIMARY KEY, registration JSONB NOT NULL)",
        )
        .execute(&mut *transaction)
        .await
        .map_err(StoreError::Query)?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS stream_status (
               name TEXT PRIMARY KEY REFERENCES streams(name) ON DELETE CASCADE,
               status JSONB NOT NULL
             )",
        )
        .execute(&mut *transaction)
        .await
        .map_err(StoreError::Query)?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS controller_lease (
               id BOOLEAN PRIMARY KEY CHECK (id),
               holder TEXT NOT NULL,
               epoch BIGINT NOT NULL,
               expires_at TIMESTAMPTZ NOT NULL,
               address TEXT
             )",
        )
        .execute(&mut *transaction)
        .await
        .map_err(StoreError::Query)?;
        sqlx::query(LEASE_ADDRESS_MIGRATION)
            .execute(&mut *transaction)
            .await
            .map_err(StoreError::Query)?;
        sqlx::query("INSERT INTO schema_version (id, version) VALUES (TRUE, $1)")
            .bind(SCHEMA_VERSION)
            .execute(&mut *transaction)
            .await
            .map_err(StoreError::Query)?;
        transaction.commit().await.map_err(StoreError::Query)?;
        Ok(())
    }

    pub async fn acquire_lease(
        &self,
        holder: &str,
        address: Option<&str>,
        ttl: Duration,
    ) -> Result<Option<LeaseTerm>, StoreError> {
        use sqlx::Row;

        let Some(row) = sqlx::query(
            "INSERT INTO controller_lease (id, holder, epoch, expires_at, address)
             VALUES (TRUE, $1, 1, now() + make_interval(secs => $2), $3)
             ON CONFLICT (id) DO UPDATE SET
               holder = EXCLUDED.holder,
               epoch = controller_lease.epoch + 1,
               expires_at = EXCLUDED.expires_at,
               address = EXCLUDED.address
             WHERE controller_lease.expires_at <= now()
             RETURNING epoch",
        )
        .bind(holder)
        .bind(ttl.as_secs_f64())
        .bind(address)
        .fetch_optional(&self.pool)
        .await
        .map_err(StoreError::Query)?
        else {
            return Ok(None);
        };
        let term = LeaseTerm {
            epoch: positive_counter(
                row.try_get::<i64, _>("epoch").map_err(StoreError::Decode)?,
                "lease epoch",
            )?,
        };
        self.epoch.store(term.epoch, Ordering::SeqCst);
        Ok(Some(term))
    }

    pub async fn leader_address(&self) -> Result<Option<String>, StoreError> {
        sqlx::query_scalar::<_, Option<String>>(
            "SELECT address FROM controller_lease WHERE id AND expires_at > now()",
        )
        .fetch_optional(&self.pool)
        .await
        .map(Option::flatten)
        .map_err(StoreError::Query)
    }

    pub async fn renew_lease(&self, ttl: Duration) -> Result<bool, StoreError> {
        let epoch = self.held_epoch()?;
        let renewed = sqlx::query(
            "UPDATE controller_lease SET expires_at = now() + make_interval(secs => $2)
             WHERE id AND epoch = $1 AND expires_at > now()",
        )
        .bind(epoch)
        .bind(ttl.as_secs_f64())
        .execute(&self.pool)
        .await
        .map_err(StoreError::Query)?
        .rows_affected()
            == 1;
        if !renewed {
            self.drop_lease();
        }
        Ok(renewed)
    }

    pub async fn release_lease(&self) -> Result<(), StoreError> {
        let epoch = self.epoch.swap(0, Ordering::SeqCst);
        if epoch == 0 {
            return Ok(());
        }
        sqlx::query(
            "UPDATE controller_lease SET expires_at = now()
             WHERE id AND epoch = $1 AND expires_at > now()",
        )
        .bind(database_counter(epoch, "lease epoch")?)
        .execute(&self.pool)
        .await
        .map_err(StoreError::Query)?;
        Ok(())
    }

    pub fn drop_lease(&self) {
        self.epoch.store(0, Ordering::SeqCst);
    }

    pub fn for_term(&self, epoch: u64) -> Self {
        Self {
            pool: self.pool.clone(),
            epoch: self.epoch.clone(),
            term: epoch,
        }
    }

    fn held_epoch(&self) -> Result<i64, StoreError> {
        match self.epoch.load(Ordering::SeqCst) {
            0 => Err(StoreError::NotLeader),
            epoch => database_counter(epoch, "lease epoch"),
        }
    }

    fn term_epoch(&self) -> Result<i64, StoreError> {
        if self.term == 0 || self.epoch.load(Ordering::SeqCst) != self.term {
            return Err(StoreError::NotLeader);
        }
        database_counter(self.term, "lease epoch")
    }

    async fn fence(
        &self,
        transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    ) -> Result<(), StoreError> {
        sqlx::query_scalar::<_, i64>(
            "SELECT epoch FROM controller_lease
             WHERE id AND epoch = $1 AND expires_at > now()
             FOR SHARE",
        )
        .bind(self.term_epoch()?)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(StoreError::Query)?
        .map(|_| ())
        .ok_or(StoreError::NotLeader)
    }

    async fn write_stream_set(
        &self,
        owner: &str,
        streams: &[StreamDefinition],
        prune: bool,
        expected_revision: Option<u64>,
    ) -> Result<StreamSetWrite, StoreError> {
        let desired = streams_by_name(streams)?;
        let desired_names: Vec<String> = desired.keys().cloned().collect();
        let mut transaction = self.pool.begin().await.map_err(StoreError::Query)?;
        self.fence(&mut transaction).await?;
        let (mut set_revision, created) = match expected_revision {
            None => {
                let revision = sqlx::query_scalar::<_, i64>(
                    "INSERT INTO stream_sets (owner, revision)
                     VALUES ($1, nextval('stream_set_revision_seq'))
                     ON CONFLICT (owner) DO NOTHING
                     RETURNING revision",
                )
                .bind(owner)
                .fetch_optional(&mut *transaction)
                .await
                .map_err(StoreError::Query)?
                .ok_or(StoreError::PreconditionFailed)?;
                (positive_counter(revision, "stream set revision")?, true)
            }
            Some(expected) => {
                let expected = database_counter(expected, "stream set revision")?;
                let revision = sqlx::query_scalar::<_, i64>(
                    "SELECT revision FROM stream_sets WHERE owner = $1 FOR UPDATE",
                )
                .bind(owner)
                .fetch_optional(&mut *transaction)
                .await
                .map_err(StoreError::Query)?
                .filter(|revision| *revision == expected)
                .ok_or(StoreError::PreconditionFailed)?;
                (positive_counter(revision, "stream set revision")?, false)
            }
        };

        let rows = sqlx::query(
            "SELECT definition, generation, revision, source_revision, owner
             FROM streams
             WHERE owner = $1 OR name = ANY($2)
             ORDER BY name
             FOR UPDATE",
        )
        .bind(owner)
        .bind(&desired_names)
        .fetch_all(&mut *transaction)
        .await
        .map_err(StoreError::Query)?;
        let mut existing = std::collections::BTreeMap::new();
        for row in &rows {
            let stored = decode_stored_stream(row)?;
            existing.insert(stored.spec.name.clone(), stored);
        }

        for name in desired.keys() {
            if existing
                .get(name)
                .is_some_and(|stream| stream.owner.as_deref() != Some(owner))
            {
                return Err(StoreError::OwnershipConflict { name: name.clone() });
            }
        }

        let mut result: std::collections::BTreeMap<String, StoredStream> = existing
            .values()
            .filter(|stream| stream.owner.as_deref() == Some(owner))
            .map(|stream| (stream.spec.name.clone(), stream.clone()))
            .collect();
        let mut changed = created;
        let mut actions = std::collections::BTreeMap::new();
        for (name, spec) in &desired {
            match result.get(name) {
                Some(current) if current.spec == *spec => {
                    actions.insert(name.clone(), StreamSetMemberAction::Unchanged);
                }
                Some(_) => {
                    let row = sqlx::query(
                        "UPDATE streams SET
                           definition = $2,
                           generation = generation + 1,
                           source_revision = CASE WHEN definition->'source' = $2::jsonb->'source' THEN source_revision ELSE nextval('stream_revision_seq') END,
                           revision = nextval('stream_revision_seq')
                         WHERE name = $1 AND owner = $3
                         RETURNING generation, revision, source_revision, owner",
                    )
                    .bind(name)
                    .bind(sqlx::types::Json(spec))
                    .bind(owner)
                    .fetch_one(&mut *transaction)
                    .await
                    .map_err(StoreError::Query)?;
                    result.insert(name.clone(), stored_stream_from_row(spec.clone(), &row)?);
                    actions.insert(name.clone(), StreamSetMemberAction::Updated);
                    changed = true;
                }
                None => {
                    let row = sqlx::query(
                        "INSERT INTO streams (name, definition, generation, revision, source_revision, owner)
                         SELECT $1, $2, 1, value, value, $3 FROM (SELECT nextval('stream_revision_seq') AS value) counter
                         ON CONFLICT (name) DO NOTHING
                         RETURNING generation, revision, source_revision, owner",
                    )
                    .bind(name)
                    .bind(sqlx::types::Json(spec))
                    .bind(owner)
                    .fetch_optional(&mut *transaction)
                    .await
                    .map_err(StoreError::Query)?
                    .ok_or_else(|| StoreError::OwnershipConflict { name: name.clone() })?;
                    result.insert(name.clone(), stored_stream_from_row(spec.clone(), &row)?);
                    actions.insert(name.clone(), StreamSetMemberAction::Created);
                    changed = true;
                }
            }
        }

        let deleted: Vec<String> = if prune {
            result
                .keys()
                .filter(|name| !desired.contains_key(*name))
                .cloned()
                .collect()
        } else {
            Vec::new()
        };
        for name in &deleted {
            sqlx::query("DELETE FROM streams WHERE name = $1 AND owner = $2")
                .bind(name)
                .bind(owner)
                .execute(&mut *transaction)
                .await
                .map_err(StoreError::Query)?;
            result.remove(name);
            changed = true;
        }
        for name in result.keys() {
            actions
                .entry(name.clone())
                .or_insert(StreamSetMemberAction::Unchanged);
        }

        if changed && !created {
            let revision = sqlx::query_scalar::<_, i64>(
                "UPDATE stream_sets SET revision = nextval('stream_set_revision_seq')
                 WHERE owner = $1
                 RETURNING revision",
            )
            .bind(owner)
            .fetch_one(&mut *transaction)
            .await
            .map_err(StoreError::Query)?;
            set_revision = positive_counter(revision, "stream set revision")?;
        }
        transaction.commit().await.map_err(StoreError::Query)?;
        Ok(StreamSetWrite {
            stream_set: StoredStreamSet {
                owner: owner.to_string(),
                revision: set_revision,
                streams: result.into_values().collect(),
            },
            changed,
            deleted,
            actions,
        })
    }
}

fn streams_by_name(
    streams: &[StreamDefinition],
) -> Result<std::collections::BTreeMap<String, StreamDefinition>, StoreError> {
    let mut by_name = std::collections::BTreeMap::new();
    for stream in streams {
        if by_name
            .insert(stream.name.clone(), stream.clone())
            .is_some()
        {
            return Err(StoreError::DuplicateStreamName {
                name: stream.name.clone(),
            });
        }
    }
    Ok(by_name)
}

enum StreamUpdate {
    Unchanged(Box<StoredStream>),
    Changed {
        generation: u64,
        source_revision: u64,
    },
}

impl StreamUpdate {
    fn resolve(
        current: Option<StoredStream>,
        stream: &StreamDefinition,
        expected_revision: u64,
    ) -> Result<Self, StoreError> {
        let current = current.ok_or(StoreError::PreconditionFailed)?;
        if current.owner.is_some() {
            return Err(StoreError::OwnershipConflict {
                name: stream.name.clone(),
            });
        }
        if current.revision != expected_revision {
            return Err(StoreError::PreconditionFailed);
        }
        if current.spec == *stream {
            return Ok(Self::Unchanged(Box::new(current)));
        }
        Ok(Self::Changed {
            generation: current.generation + 1,
            source_revision: if current.spec.source == stream.source {
                current.source_revision
            } else {
                0
            },
        })
    }
}

#[async_trait]
impl StateStore for PgStore {
    async fn load_streams(&self) -> Result<Vec<StoredStream>, StoreError> {
        sqlx::query("SELECT definition, generation, revision, source_revision, owner FROM streams ORDER BY name")
            .fetch_all(&self.pool)
            .await
            .map_err(StoreError::Query)?
            .iter()
            .map(decode_stored_stream)
            .collect()
    }

    async fn load_stream_sets(&self) -> Result<Vec<StoredStreamSet>, StoreError> {
        use sqlx::Row;

        let rows = sqlx::query(
            "SELECT
               stream_sets.owner AS set_owner,
               stream_sets.revision AS set_revision,
               streams.definition,
               streams.generation,
               streams.source_revision,
               streams.revision AS stream_revision
             FROM stream_sets
             LEFT JOIN streams ON streams.owner = stream_sets.owner
             ORDER BY stream_sets.owner, streams.name",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(StoreError::Query)?;
        let mut sets = std::collections::BTreeMap::new();
        for row in rows {
            let owner = row
                .try_get::<String, _>("set_owner")
                .map_err(StoreError::Decode)?;
            let revision = positive_counter(
                row.try_get::<i64, _>("set_revision")
                    .map_err(StoreError::Decode)?,
                "stream set revision",
            )?;
            let stream = row
                .try_get::<Option<sqlx::types::Json<StreamDefinition>>, _>("definition")
                .map_err(StoreError::Decode)?
                .map(|spec| {
                    Ok(StoredStream {
                        source_revision: positive_counter(
                            row.try_get::<i64, _>("source_revision")
                                .map_err(StoreError::Decode)?,
                            "source revision",
                        )?,
                        spec: spec.0,
                        generation: positive_counter(
                            row.try_get::<i64, _>("generation")
                                .map_err(StoreError::Decode)?,
                            "generation",
                        )?,
                        revision: positive_counter(
                            row.try_get::<i64, _>("stream_revision")
                                .map_err(StoreError::Decode)?,
                            "revision",
                        )?,
                        owner: Some(owner.clone()),
                    })
                })
                .transpose()?;
            let set = sets
                .entry(owner.clone())
                .or_insert_with(|| StoredStreamSet {
                    owner,
                    revision,
                    streams: Vec::new(),
                });
            if let Some(stream) = stream {
                set.streams.push(stream);
            }
        }
        Ok(sets.into_values().collect())
    }

    async fn create_stream(&self, stream: &StreamDefinition) -> Result<StoredStream, StoreError> {
        let mut transaction = self.pool.begin().await.map_err(StoreError::Query)?;
        self.fence(&mut transaction).await?;
        let row = sqlx::query(
            "INSERT INTO streams (name, definition, generation, revision, source_revision, owner)
             SELECT $1, $2, 1, value, value, NULL FROM (SELECT nextval('stream_revision_seq') AS value) counter
             ON CONFLICT (name) DO NOTHING
             RETURNING generation, revision, source_revision, owner",
        )
        .bind(&stream.name)
        .bind(sqlx::types::Json(stream))
        .fetch_optional(&mut *transaction)
        .await
        .map_err(StoreError::Query)?;
        if let Some(row) = row {
            let stored = stored_stream_from_row(stream.clone(), &row)?;
            transaction.commit().await.map_err(StoreError::Query)?;
            return Ok(stored);
        }
        let owner =
            sqlx::query_scalar::<_, Option<String>>("SELECT owner FROM streams WHERE name = $1")
                .bind(&stream.name)
                .fetch_optional(&mut *transaction)
                .await
                .map_err(StoreError::Query)?;
        match owner.flatten() {
            Some(_) => Err(StoreError::OwnershipConflict {
                name: stream.name.clone(),
            }),
            None => Err(StoreError::PreconditionFailed),
        }
    }

    async fn update_stream(
        &self,
        stream: &StreamDefinition,
        expected_revision: u64,
    ) -> Result<StoredStream, StoreError> {
        let mut transaction = self.pool.begin().await.map_err(StoreError::Query)?;
        self.fence(&mut transaction).await?;
        let current = sqlx::query(
            "SELECT definition, generation, revision, source_revision, owner FROM streams WHERE name = $1 FOR UPDATE",
        )
        .bind(&stream.name)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(StoreError::Query)?
        .as_ref()
        .map(decode_stored_stream)
        .transpose()?;
        let generation = match StreamUpdate::resolve(current, stream, expected_revision)? {
            StreamUpdate::Unchanged(current) => return Ok(*current),
            StreamUpdate::Changed { generation, .. } => generation,
        };
        let row = sqlx::query(
            "UPDATE streams SET
               definition = $2,
               generation = $3,
               source_revision = CASE WHEN definition->'source' = $2::jsonb->'source' THEN source_revision ELSE nextval('stream_revision_seq') END,
                           revision = nextval('stream_revision_seq')
             WHERE name = $1
             RETURNING generation, revision, source_revision, owner",
        )
        .bind(&stream.name)
        .bind(sqlx::types::Json(stream))
        .bind(database_counter(generation, "generation")?)
        .fetch_one(&mut *transaction)
        .await
        .map_err(StoreError::Query)?;
        let stored = stored_stream_from_row(stream.clone(), &row)?;
        transaction.commit().await.map_err(StoreError::Query)?;
        Ok(stored)
    }

    async fn delete_stream(&self, name: &str, expected_revision: u64) -> Result<(), StoreError> {
        let expected_revision = database_counter(expected_revision, "revision")?;
        let mut transaction = self.pool.begin().await.map_err(StoreError::Query)?;
        self.fence(&mut transaction).await?;
        let owner = sqlx::query_scalar::<_, Option<String>>(
            "SELECT owner FROM streams WHERE name = $1 FOR UPDATE",
        )
        .bind(name)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(StoreError::Query)?;
        if owner.is_some_and(|owner| owner.is_some()) {
            return Err(StoreError::OwnershipConflict {
                name: name.to_string(),
            });
        }
        let result =
            sqlx::query("DELETE FROM streams WHERE name = $1 AND revision = $2 AND owner IS NULL")
                .bind(name)
                .bind(expected_revision)
                .execute(&mut *transaction)
                .await
                .map_err(StoreError::Query)?;
        if result.rows_affected() == 0 {
            return Err(StoreError::PreconditionFailed);
        }
        transaction.commit().await.map_err(StoreError::Query)?;
        Ok(())
    }

    async fn create_stream_set(
        &self,
        owner: &str,
        streams: &[StreamDefinition],
        prune: bool,
    ) -> Result<StreamSetWrite, StoreError> {
        self.write_stream_set(owner, streams, prune, None).await
    }

    async fn update_stream_set(
        &self,
        owner: &str,
        streams: &[StreamDefinition],
        prune: bool,
        expected_revision: u64,
    ) -> Result<StreamSetWrite, StoreError> {
        self.write_stream_set(owner, streams, prune, Some(expected_revision))
            .await
    }

    async fn load_nodes(&self) -> Result<Vec<NodeRegistration>, StoreError> {
        use sqlx::Row;
        let rows = sqlx::query("SELECT id, registration FROM nodes")
            .fetch_all(&self.pool)
            .await
            .map_err(StoreError::Query)?;
        let rows = rows
            .into_iter()
            .map(|row| {
                Ok((
                    row.try_get::<String, _>("id").map_err(StoreError::Decode)?,
                    row.try_get::<sqlx::types::Json<serde_json::Value>, _>("registration")
                        .map_err(StoreError::Decode)?
                        .0,
                ))
            })
            .collect::<Result<Vec<_>, StoreError>>()?;
        Ok(decode_registrations(rows))
    }

    async fn upsert_node(&self, registration: &NodeRegistration) -> Result<(), StoreError> {
        let mut transaction = self.pool.begin().await.map_err(StoreError::Query)?;
        self.fence(&mut transaction).await?;
        sqlx::query(
            "INSERT INTO nodes (id, registration) VALUES ($1, $2)
             ON CONFLICT (id) DO UPDATE SET registration = EXCLUDED.registration",
        )
        .bind(&registration.node.id)
        .bind(sqlx::types::Json(registration))
        .execute(&mut *transaction)
        .await
        .map_err(StoreError::Query)?;
        transaction.commit().await.map_err(StoreError::Query)?;
        Ok(())
    }

    async fn delete_node(&self, id: &str) -> Result<(), StoreError> {
        let mut transaction = self.pool.begin().await.map_err(StoreError::Query)?;
        self.fence(&mut transaction).await?;
        sqlx::query("DELETE FROM nodes WHERE id = $1")
            .bind(id)
            .execute(&mut *transaction)
            .await
            .map_err(StoreError::Query)?;
        transaction.commit().await.map_err(StoreError::Query)?;
        Ok(())
    }

    async fn load_stream_statuses(&self) -> Result<Vec<StreamStatus>, StoreError> {
        let rows: Vec<(String, sqlx::types::Json<serde_json::Value>)> =
            sqlx::query_as("SELECT name, status FROM stream_status ORDER BY name")
                .fetch_all(&self.pool)
                .await
                .map_err(StoreError::Query)?;
        Ok(rows
            .into_iter()
            .filter_map(|(name, status)| {
                serde_json::from_value(status.0)
                    .inspect_err(|error| {
                        tracing::warn!(
                            stream = %name,
                            error = %ErrorChain(error),
                            "dropping a stored stream status this build cannot read; the next tick computes it afresh"
                        );
                    })
                    .ok()
            })
            .collect())
    }

    async fn save_stream_statuses(&self, statuses: &[StreamStatus]) -> Result<(), StoreError> {
        let mut transaction = self.pool.begin().await.map_err(StoreError::Query)?;
        self.fence(&mut transaction).await?;
        for status in statuses {
            sqlx::query(
                "INSERT INTO stream_status (name, status)
                 SELECT $1, $2 WHERE EXISTS (SELECT 1 FROM streams WHERE name = $1)
                 ON CONFLICT (name) DO UPDATE SET status = EXCLUDED.status",
            )
            .bind(&status.name)
            .bind(sqlx::types::Json(status))
            .execute(&mut *transaction)
            .await
            .map_err(StoreError::Query)?;
        }
        transaction.commit().await.map_err(StoreError::Query)?;
        Ok(())
    }
}

fn decode_stored_stream(row: &sqlx::postgres::PgRow) -> Result<StoredStream, StoreError> {
    use sqlx::Row;

    let spec = row
        .try_get::<sqlx::types::Json<StreamDefinition>, _>("definition")
        .map_err(StoreError::Decode)?
        .0;
    stored_stream_from_row(spec, row)
}

fn stored_stream_from_row(
    spec: StreamDefinition,
    row: &sqlx::postgres::PgRow,
) -> Result<StoredStream, StoreError> {
    use sqlx::Row;

    Ok(StoredStream {
        source_revision: positive_counter(
            row.try_get::<i64, _>("source_revision")
                .map_err(StoreError::Decode)?,
            "source revision",
        )?,
        spec,
        generation: positive_counter(
            row.try_get::<i64, _>("generation")
                .map_err(StoreError::Decode)?,
            "generation",
        )?,
        revision: positive_counter(
            row.try_get::<i64, _>("revision")
                .map_err(StoreError::Decode)?,
            "revision",
        )?,
        owner: row
            .try_get::<Option<String>, _>("owner")
            .map_err(StoreError::Decode)?,
    })
}

pub struct MemStore {
    inner: std::sync::Mutex<MemInner>,
    source_namespace: [u8; 16],
}

impl Default for MemStore {
    fn default() -> Self {
        let mut source_namespace = [0; 16];
        getrandom::fill(&mut source_namespace).expect("generating in-memory source namespace");
        Self {
            inner: std::sync::Mutex::default(),
            source_namespace,
        }
    }
}

#[derive(Default)]
struct MemInner {
    streams: std::collections::BTreeMap<String, StoredStream>,
    next_revision: u64,
    stream_sets: std::collections::BTreeMap<String, u64>,
    next_stream_set_revision: u64,
    nodes: std::collections::BTreeMap<String, NodeRegistration>,
    stream_statuses: std::collections::BTreeMap<String, StreamStatus>,
    #[cfg(test)]
    upsert_stream_calls: usize,
    #[cfg(test)]
    delete_stream_calls: usize,
    #[cfg(test)]
    upsert_node_calls: usize,
    #[cfg(test)]
    failing_writes: usize,
}

impl MemStore {
    fn source_revision(&self, revision: u64) -> u64 {
        use sha2::{Digest, Sha256};
        let mut hash = Sha256::new();
        hash.update(self.source_namespace);
        hash.update(revision.to_be_bytes());
        u64::from_be_bytes(hash.finalize()[..8].try_into().unwrap()).max(1)
    }

    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, MemInner> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn write_stream_set(
        &self,
        owner: &str,
        streams: &[StreamDefinition],
        prune: bool,
        expected_revision: Option<u64>,
    ) -> Result<StreamSetWrite, StoreError> {
        let desired = streams_by_name(streams)?;
        let mut inner = self.lock();
        let created = match (inner.stream_sets.get(owner), expected_revision) {
            (None, None) => true,
            (Some(current), Some(expected)) if *current == expected => false,
            _ => return Err(StoreError::PreconditionFailed),
        };
        for name in desired.keys() {
            if inner
                .streams
                .get(name)
                .is_some_and(|stream| stream.owner.as_deref() != Some(owner))
            {
                return Err(StoreError::OwnershipConflict { name: name.clone() });
            }
        }

        let deleted: Vec<String> = if prune {
            inner
                .streams
                .iter()
                .filter(|(name, stream)| {
                    stream.owner.as_deref() == Some(owner) && !desired.contains_key(*name)
                })
                .map(|(name, _)| name.clone())
                .collect()
        } else {
            Vec::new()
        };
        let specs_changed = desired.iter().any(|(name, spec)| {
            inner
                .streams
                .get(name)
                .is_none_or(|current| current.spec != *spec)
        });
        let changed = created || specs_changed || !deleted.is_empty();

        if created {
            inner.next_stream_set_revision += 1;
            let revision = inner.next_stream_set_revision;
            inner.stream_sets.insert(owner.to_string(), revision);
        }
        let mut actions = std::collections::BTreeMap::new();
        for (name, spec) in desired {
            match inner.streams.get(&name) {
                Some(current) if current.spec == spec => {
                    actions.insert(name, StreamSetMemberAction::Unchanged);
                }
                Some(current) => {
                    let generation = current.generation + 1;
                    let source_revision =
                        (current.spec.source == spec.source).then_some(current.source_revision);
                    inner.next_revision += 1;
                    let revision = inner.next_revision;
                    inner.streams.insert(
                        name.clone(),
                        StoredStream {
                            source_revision: source_revision
                                .unwrap_or_else(|| self.source_revision(revision)),
                            spec,
                            generation,
                            revision,
                            owner: Some(owner.to_string()),
                        },
                    );
                    actions.insert(name, StreamSetMemberAction::Updated);
                }
                None => {
                    inner.next_revision += 1;
                    let revision = inner.next_revision;
                    inner.streams.insert(
                        name.clone(),
                        StoredStream {
                            source_revision: self.source_revision(revision),
                            spec,
                            generation: 1,
                            revision,
                            owner: Some(owner.to_string()),
                        },
                    );
                    actions.insert(name, StreamSetMemberAction::Created);
                }
            }
        }
        for name in &deleted {
            inner.streams.remove(name);
            inner.stream_statuses.remove(name);
        }
        for (name, stream) in &inner.streams {
            if stream.owner.as_deref() == Some(owner) {
                actions
                    .entry(name.clone())
                    .or_insert(StreamSetMemberAction::Unchanged);
            }
        }
        if changed && !created {
            inner.next_stream_set_revision += 1;
            let revision = inner.next_stream_set_revision;
            inner.stream_sets.insert(owner.to_string(), revision);
        }
        let revision = inner.stream_sets[owner];
        let streams = inner
            .streams
            .values()
            .filter(|stream| stream.owner.as_deref() == Some(owner))
            .cloned()
            .collect();
        Ok(StreamSetWrite {
            stream_set: StoredStreamSet {
                owner: owner.to_string(),
                revision,
                streams,
            },
            changed,
            deleted,
            actions,
        })
    }

    #[cfg(test)]
    pub fn upsert_node_calls(&self) -> usize {
        self.lock().upsert_node_calls
    }

    #[cfg(test)]
    pub fn fail_writes(&self, count: usize) {
        self.lock().failing_writes = count;
    }

    #[cfg(test)]
    fn failing_write(inner: &mut MemInner) -> Result<(), StoreError> {
        if inner.failing_writes == 0 {
            return Ok(());
        }
        inner.failing_writes -= 1;
        Err(StoreError::Query(sqlx::Error::PoolTimedOut))
    }

    #[cfg(test)]
    pub fn upsert_stream_calls(&self) -> usize {
        self.lock().upsert_stream_calls
    }

    #[cfg(test)]
    pub fn delete_stream_calls(&self) -> usize {
        self.lock().delete_stream_calls
    }
}

#[async_trait]
impl StateStore for MemStore {
    async fn load_streams(&self) -> Result<Vec<StoredStream>, StoreError> {
        Ok(self.lock().streams.values().cloned().collect())
    }

    async fn load_stream_sets(&self) -> Result<Vec<StoredStreamSet>, StoreError> {
        let inner = self.lock();
        Ok(inner
            .stream_sets
            .iter()
            .map(|(owner, revision)| StoredStreamSet {
                owner: owner.clone(),
                revision: *revision,
                streams: inner
                    .streams
                    .values()
                    .filter(|stream| stream.owner.as_deref() == Some(owner))
                    .cloned()
                    .collect(),
            })
            .collect())
    }

    async fn create_stream(&self, stream: &StreamDefinition) -> Result<StoredStream, StoreError> {
        let mut inner = self.lock();
        #[cfg(test)]
        {
            inner.upsert_stream_calls += 1;
        }
        if let Some(current) = inner.streams.get(&stream.name) {
            return if current.owner.is_some() {
                Err(StoreError::OwnershipConflict {
                    name: stream.name.clone(),
                })
            } else {
                Err(StoreError::PreconditionFailed)
            };
        }
        inner.next_revision += 1;
        let stored = StoredStream {
            source_revision: self.source_revision(inner.next_revision),
            spec: stream.clone(),
            generation: 1,
            revision: inner.next_revision,
            owner: None,
        };
        inner.streams.insert(stream.name.clone(), stored.clone());
        Ok(stored)
    }

    async fn update_stream(
        &self,
        stream: &StreamDefinition,
        expected_revision: u64,
    ) -> Result<StoredStream, StoreError> {
        let mut inner = self.lock();
        #[cfg(test)]
        {
            inner.upsert_stream_calls += 1;
        }
        let current = inner.streams.get(&stream.name).cloned();
        let (generation, source_revision) =
            match StreamUpdate::resolve(current, stream, expected_revision)? {
                StreamUpdate::Unchanged(current) => return Ok(*current),
                StreamUpdate::Changed {
                    generation,
                    source_revision,
                } => (generation, source_revision),
            };
        inner.next_revision += 1;
        let stored = StoredStream {
            source_revision: if source_revision == 0 {
                self.source_revision(inner.next_revision)
            } else {
                source_revision
            },
            spec: stream.clone(),
            generation,
            revision: inner.next_revision,
            owner: None,
        };
        inner.streams.insert(stream.name.clone(), stored.clone());
        Ok(stored)
    }

    async fn delete_stream(&self, name: &str, expected_revision: u64) -> Result<(), StoreError> {
        let mut inner = self.lock();
        #[cfg(test)]
        {
            inner.delete_stream_calls += 1;
        }
        let current = inner
            .streams
            .get(name)
            .ok_or(StoreError::PreconditionFailed)?;
        if current.owner.is_some() {
            return Err(StoreError::OwnershipConflict {
                name: name.to_string(),
            });
        }
        if current.revision != expected_revision {
            return Err(StoreError::PreconditionFailed);
        }
        inner.streams.remove(name);
        inner.stream_statuses.remove(name);
        Ok(())
    }

    async fn create_stream_set(
        &self,
        owner: &str,
        streams: &[StreamDefinition],
        prune: bool,
    ) -> Result<StreamSetWrite, StoreError> {
        self.write_stream_set(owner, streams, prune, None)
    }

    async fn update_stream_set(
        &self,
        owner: &str,
        streams: &[StreamDefinition],
        prune: bool,
        expected_revision: u64,
    ) -> Result<StreamSetWrite, StoreError> {
        self.write_stream_set(owner, streams, prune, Some(expected_revision))
    }

    async fn load_nodes(&self) -> Result<Vec<NodeRegistration>, StoreError> {
        Ok(self.lock().nodes.values().cloned().collect())
    }

    async fn upsert_node(&self, registration: &NodeRegistration) -> Result<(), StoreError> {
        let mut inner = self.lock();
        #[cfg(test)]
        {
            inner.upsert_node_calls += 1;
            Self::failing_write(&mut inner)?;
        }
        inner
            .nodes
            .insert(registration.node.id.clone(), registration.clone());
        Ok(())
    }

    async fn delete_node(&self, id: &str) -> Result<(), StoreError> {
        self.lock().nodes.remove(id);
        Ok(())
    }

    async fn load_stream_statuses(&self) -> Result<Vec<StreamStatus>, StoreError> {
        Ok(self.lock().stream_statuses.values().cloned().collect())
    }

    async fn save_stream_statuses(&self, statuses: &[StreamStatus]) -> Result<(), StoreError> {
        let mut inner = self.lock();
        #[cfg(test)]
        Self::failing_write(&mut inner)?;
        for status in statuses {
            if inner.streams.contains_key(&status.name) {
                inner
                    .stream_statuses
                    .insert(status.name.clone(), status.clone());
            }
        }
        Ok(())
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use connect_core::{
        DeclaredTopology, NodeCapabilities, NodeDescriptor, NodeStatus, SrtEndpoint,
        StreamDestination, StreamTransport,
    };

    fn stream(name: &str) -> StreamDefinition {
        StreamDefinition {
            name: name.to_string(),
            enabled: true,
            format_policy: connect_core::FormatPolicy::Report,
            allow_cleartext_links: false,
            source: StreamTransport::Srt(SrtEndpoint {
                node: Some("strom-node-1".to_string()),
                remote: None,
                via: Vec::new(),
                format: None,
                accepts: None,
                network: None,
                latency: None,
                passphrase: None,
            }),
            destinations: vec![StreamDestination {
                delivery: None,
                id: "studio".to_string(),
                paths: 1,
                endpoint: StreamTransport::Srt(SrtEndpoint {
                    node: Some("strom-node-2".to_string()),
                    remote: None,
                    via: Vec::new(),
                    format: None,
                    accepts: None,
                    network: None,
                    latency: None,
                    passphrase: None,
                }),
            }],
        }
    }

    fn registration(id: &str) -> NodeRegistration {
        NodeRegistration {
            protocol_version: connect_core::PROTOCOL_VERSION,
            node: NodeDescriptor {
                inputs: Vec::new(),
                outputs: Vec::new(),
                id: id.to_string(),
                endpoint: "http://10.0.0.1:8080".to_string(),
                status: NodeStatus::Ready,
                capabilities: NodeCapabilities::default(),
                topology: DeclaredTopology::default(),
            },
            observation: None,
            endpoints: Vec::new(),
            hop_status: Vec::new(),
        }
    }

    #[test]
    fn stored_registrations_this_build_cannot_read_are_dropped() {
        let old_strom = serde_json::json!({
            "protocol_version": 1,
            "node": {
                "id": "strom-node-1",
                "endpoint": "http://172.26.0.11:8091",
                "status": "ready",
                "capabilities": {
                    "data_plane": {"default": {
                        "host": "172.26.0.10",
                        "reachability": "dialable",
                        "webrtc_base_url": "http://172.26.0.10:8080"
                    }}
                }
            }
        });
        let old_page = serde_json::json!({
            "protocol_version": 1,
            "node": {
                "id": "browser-8dc516f4",
                "endpoint": "browser://browser-8dc516f4",
                "status": "ready",
                "capabilities": {
                    "transports": [{"name": "device", "roles": ["listen", "connect"]}]
                }
            }
        });
        let current = serde_json::to_value(registration("strom-node-2")).unwrap();

        let loaded = decode_registrations(vec![
            ("strom-node-1".to_string(), old_strom),
            ("browser-8dc516f4".to_string(), old_page),
            ("strom-node-2".to_string(), current),
        ]);

        assert_eq!(
            loaded
                .iter()
                .map(|r| r.node.id.as_str())
                .collect::<Vec<_>>(),
            ["strom-node-2"],
            "the readable row survives and the boot continues"
        );
    }

    #[test]
    fn stored_registrations_from_a_retired_protocol_version_are_dropped() {
        let v1_but_readable = serde_json::json!({
            "protocol_version": 1,
            "node": {
                "id": "strom-node-1",
                "endpoint": "http://172.26.0.11:8091",
                "status": "ready",
                "capabilities": {
                    "transports": [{"name": "srt"}]
                }
            }
        });
        let current = serde_json::to_value(registration("strom-node-2")).unwrap();

        let loaded = decode_registrations(vec![
            ("strom-node-1".to_string(), v1_but_readable),
            ("strom-node-2".to_string(), current),
        ]);

        assert_eq!(
            loaded
                .iter()
                .map(|r| r.node.id.as_str())
                .collect::<Vec<_>>(),
            ["strom-node-2"],
            "the v1 row is dropped even though this build can still parse its shape"
        );
    }

    #[tokio::test]
    async fn memstore_streams_round_trip_and_delete() {
        let store = MemStore::new();
        let created = store.create_stream(&stream("basic")).await.unwrap();
        store.create_stream(&stream("other")).await.unwrap();

        let loaded = store.load_streams().await.unwrap();
        assert_eq!(loaded.len(), 2);
        assert!(loaded.iter().any(|s| s.spec.name == "basic"));
        assert_eq!(created.generation, 1);
        assert!(created.revision > 0);
        assert_eq!(created.owner, None);

        store
            .delete_stream("basic", created.revision)
            .await
            .unwrap();
        let loaded = store.load_streams().await.unwrap();
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].spec.name, "other");
        assert_eq!(store.upsert_stream_calls(), 2);
        assert_eq!(store.delete_stream_calls(), 1);
    }

    #[tokio::test]
    async fn memstore_tracks_semantic_generations_and_unique_revisions() {
        let store = MemStore::new();
        let original = stream("basic");
        let created = store.create_stream(&original).await.unwrap();
        let unchanged = store
            .update_stream(&original, created.revision)
            .await
            .unwrap();
        assert_eq!(unchanged.generation, created.generation);
        assert_eq!(unchanged.revision, created.revision);
        assert_eq!(unchanged.owner, None);

        let mut updated = original.clone();
        updated.enabled = false;
        let changed = store
            .update_stream(&updated, unchanged.revision)
            .await
            .unwrap();
        assert_eq!(changed.generation, created.generation + 1);
        assert!(changed.revision > created.revision);
        assert!(matches!(
            store.update_stream(&original, created.revision).await,
            Err(StoreError::PreconditionFailed)
        ));
        assert!(matches!(
            store.delete_stream("basic", created.revision).await,
            Err(StoreError::PreconditionFailed)
        ));

        store
            .delete_stream("basic", changed.revision)
            .await
            .unwrap();
        let recreated = store.create_stream(&original).await.unwrap();
        assert_eq!(recreated.generation, 1);
        assert!(recreated.revision > changed.revision);
    }

    #[tokio::test]
    async fn memstore_stream_sets_round_trip_in_stable_order() {
        let store = MemStore::new();
        let created = store
            .create_stream_set("production", &[stream("zulu"), stream("alpha")], true)
            .await
            .unwrap();

        assert!(created.changed);
        assert!(created.deleted.is_empty());
        assert_eq!(
            created.actions.values().copied().collect::<Vec<_>>(),
            [
                StreamSetMemberAction::Created,
                StreamSetMemberAction::Created
            ]
        );
        assert_eq!(created.stream_set.owner, "production");
        assert_eq!(created.stream_set.revision, 1);
        assert_eq!(
            created
                .stream_set
                .streams
                .iter()
                .map(|stream| stream.spec.name.as_str())
                .collect::<Vec<_>>(),
            ["alpha", "zulu"]
        );
        assert!(
            created
                .stream_set
                .streams
                .iter()
                .all(|stream| stream.owner.as_deref() == Some("production"))
        );
        assert_eq!(
            store.load_stream_sets().await.unwrap(),
            [created.stream_set]
        );
    }

    #[tokio::test]
    async fn memstore_stream_set_updates_are_atomic_and_semantic() {
        let store = MemStore::new();
        let created = store
            .create_stream_set(
                "production",
                &[stream("changed"), stream("removed"), stream("same")],
                true,
            )
            .await
            .unwrap();
        let before = created
            .stream_set
            .streams
            .iter()
            .map(|stream| (stream.spec.name.clone(), stream.clone()))
            .collect::<std::collections::BTreeMap<_, _>>();
        let mut changed = stream("changed");
        changed.enabled = false;

        let updated = store
            .update_stream_set(
                "production",
                &[stream("same"), changed, stream("new")],
                true,
                created.stream_set.revision,
            )
            .await
            .unwrap();

        assert!(updated.changed);
        assert_eq!(updated.deleted, ["removed"]);
        assert_eq!(
            updated.actions,
            std::collections::BTreeMap::from([
                ("changed".to_string(), StreamSetMemberAction::Updated),
                ("new".to_string(), StreamSetMemberAction::Created),
                ("same".to_string(), StreamSetMemberAction::Unchanged),
            ])
        );
        assert!(updated.stream_set.revision > created.stream_set.revision);
        let after = updated
            .stream_set
            .streams
            .iter()
            .map(|stream| (stream.spec.name.as_str(), stream))
            .collect::<std::collections::BTreeMap<_, _>>();
        assert_eq!(after["same"].generation, before["same"].generation);
        assert_eq!(after["same"].revision, before["same"].revision);
        assert_eq!(
            after["changed"].generation,
            before["changed"].generation + 1
        );
        assert!(after["changed"].revision > before["changed"].revision);
        assert_eq!(after["new"].generation, 1);
    }

    #[tokio::test]
    async fn memstore_stream_set_noop_preserves_every_revision() {
        let store = MemStore::new();
        let created = store
            .create_stream_set("production", &[stream("basic"), stream("retained")], false)
            .await
            .unwrap();
        let replayed = store
            .update_stream_set(
                "production",
                &[stream("basic")],
                false,
                created.stream_set.revision,
            )
            .await
            .unwrap();

        assert!(!replayed.changed);
        assert!(replayed.deleted.is_empty());
        assert_eq!(
            replayed.actions,
            std::collections::BTreeMap::from([
                ("basic".to_string(), StreamSetMemberAction::Unchanged),
                ("retained".to_string(), StreamSetMemberAction::Unchanged),
            ])
        );
        assert_eq!(replayed.stream_set, created.stream_set);
    }

    #[tokio::test]
    async fn memstore_stream_set_prune_stays_inside_owner_boundary() {
        let store = MemStore::new();
        let production = store
            .create_stream_set("production", &[stream("keep"), stream("remove")], true)
            .await
            .unwrap();
        store
            .create_stream_set("staging", &[stream("staging")], true)
            .await
            .unwrap();
        store.create_stream(&stream("unowned")).await.unwrap();

        let pruned = store
            .update_stream_set(
                "production",
                &[stream("keep")],
                true,
                production.stream_set.revision,
            )
            .await
            .unwrap();

        assert_eq!(pruned.deleted, ["remove"]);
        let loaded = store.load_streams().await.unwrap();
        assert_eq!(
            loaded
                .iter()
                .map(|stream| stream.spec.name.as_str())
                .collect::<Vec<_>>(),
            ["keep", "staging", "unowned"]
        );
    }

    #[tokio::test]
    async fn memstore_stream_set_conflicts_change_nothing() {
        let store = MemStore::new();
        store.create_stream(&stream("unowned")).await.unwrap();
        let existing = store
            .create_stream_set("staging", &[stream("owned")], true)
            .await
            .unwrap();
        let before_streams = store.load_streams().await.unwrap();
        let before_sets = store.load_stream_sets().await.unwrap();

        for name in ["unowned", "owned"] {
            assert!(matches!(
                store
                    .create_stream_set("production", &[stream("new"), stream(name)], true)
                    .await,
                Err(StoreError::OwnershipConflict { name: conflict }) if conflict == name
            ));
            assert_eq!(store.load_streams().await.unwrap(), before_streams);
            assert_eq!(store.load_stream_sets().await.unwrap(), before_sets);
        }
        assert!(matches!(
            store
                .update_stream_set(
                    "staging",
                    &[stream("replacement")],
                    true,
                    existing.stream_set.revision + 1,
                )
                .await,
            Err(StoreError::PreconditionFailed)
        ));
        assert_eq!(store.load_streams().await.unwrap(), before_streams);
    }

    #[tokio::test]
    async fn memstore_rejects_duplicate_set_members_without_creating_owner() {
        let store = MemStore::new();
        assert!(matches!(
            store
                .create_stream_set("production", &[stream("basic"), stream("basic")], true)
                .await,
            Err(StoreError::DuplicateStreamName { name }) if name == "basic"
        ));
        assert!(store.load_streams().await.unwrap().is_empty());
        assert!(store.load_stream_sets().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn memstore_retains_empty_sets_and_never_reuses_stream_revisions() {
        let store = MemStore::new();
        let created = store
            .create_stream_set("production", &[stream("basic")], true)
            .await
            .unwrap();
        let original = created.stream_set.streams[0].clone();
        let emptied = store
            .update_stream_set("production", &[], true, created.stream_set.revision)
            .await
            .unwrap();
        assert!(emptied.stream_set.streams.is_empty());
        assert_eq!(store.load_stream_sets().await.unwrap().len(), 1);

        let recreated = store
            .update_stream_set(
                "production",
                &[stream("basic")],
                true,
                emptied.stream_set.revision,
            )
            .await
            .unwrap();
        assert_eq!(recreated.stream_set.streams[0].generation, 1);
        assert!(recreated.stream_set.streams[0].revision > original.revision);
    }

    #[tokio::test]
    async fn memstore_single_writes_refuse_owned_streams() {
        let store = MemStore::new();
        let created = store
            .create_stream_set("production", &[stream("basic")], true)
            .await
            .unwrap();
        let owned = &created.stream_set.streams[0];

        assert!(matches!(
            store.create_stream(&stream("basic")).await,
            Err(StoreError::OwnershipConflict { name }) if name == "basic"
        ));
        assert!(matches!(
            store.update_stream(&stream("basic"), owned.revision).await,
            Err(StoreError::OwnershipConflict { name }) if name == "basic"
        ));
        assert!(matches!(
            store.delete_stream("basic", owned.revision).await,
            Err(StoreError::OwnershipConflict { name }) if name == "basic"
        ));
        assert_eq!(
            store.load_streams().await.unwrap().as_slice(),
            std::slice::from_ref(owned)
        );
    }

    #[tokio::test]
    async fn memstore_nodes_round_trip() {
        let store = MemStore::new();
        store
            .upsert_node(&registration("strom-node-1"))
            .await
            .unwrap();
        let loaded = store.load_nodes().await.unwrap();
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].node.id, "strom-node-1");
        assert_eq!(store.upsert_node_calls(), 1);

        store.delete_node("strom-node-1").await.unwrap();
        assert!(store.load_nodes().await.unwrap().is_empty());
    }

    pub(crate) async fn fresh_database() -> String {
        let url = std::env::var("DATABASE_URL").expect("DATABASE_URL set for ignored test");
        let mut suffix = [0u8; 8];
        getrandom::fill(&mut suffix).unwrap();
        let name = format!(
            "connect_test_{}",
            suffix
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>()
        );
        let admin = sqlx::PgPool::connect(&url).await.expect("connect");
        sqlx::query(&format!("CREATE DATABASE {name}"))
            .execute(&admin)
            .await
            .expect("create test database");
        admin.close().await;
        let (server, _) = url.rsplit_once('/').expect("DATABASE_URL names a database");
        format!("{server}/{name}")
    }

    async fn recorded_version(url: &str) -> i32 {
        let pool = sqlx::PgPool::connect(url).await.expect("connect");
        let version = sqlx::query_scalar("SELECT version FROM schema_version WHERE id")
            .fetch_one(&pool)
            .await
            .expect("version row");
        pool.close().await;
        version
    }

    pub(crate) async fn run_sql(url: &str, statement: &str) {
        let pool = sqlx::PgPool::connect(url).await.expect("connect");
        sqlx::query(statement).execute(&pool).await.expect("sql");
        pool.close().await;
    }

    #[tokio::test]
    #[ignore = "requires a running Postgres via DATABASE_URL"]
    async fn a_fresh_database_is_stamped_at_the_current_version() {
        let url = fresh_database().await;
        PgStore::connect(&url).await.expect("connect");
        assert_eq!(recorded_version(&url).await, SCHEMA_VERSION);
        PgStore::connect(&url).await.expect("connect again");
        assert_eq!(recorded_version(&url).await, SCHEMA_VERSION);
    }

    #[tokio::test]
    #[ignore = "requires a running Postgres via DATABASE_URL"]
    async fn version_two_migration_renames_device_endpoints_to_inputs_and_outputs() {
        let url = fresh_database().await;
        let store = leading_pg_store(&url).await;
        let kept = store.create_stream(&stream("kept")).await.unwrap();
        run_sql(
            &url,
            r#"INSERT INTO streams (name, definition, generation, revision, source_revision)
               VALUES ('cam', '{"name": "cam",
                                "source": {"device": {"node": "browser-a1b2"}},
                                "destinations": [
                                  {"id": "studio", "srt": {"node": "strom-node-2"}},
                                  {"id": "guest", "device": {"node": "browser-c3d4", "network": "internet"}}
                                ]}', 1, 900, 900)"#,
        )
        .await;
        run_sql(&url, "UPDATE schema_version SET version = 2").await;
        PgStore::connect(&url).await.unwrap();

        let loaded = store.load_streams().await.unwrap();
        let cam = loaded.iter().find(|s| s.spec.name == "cam").unwrap();
        assert_eq!(
            cam.spec.source,
            StreamTransport::Input(connect_core::LocalEndpoint {
                node: "browser-a1b2".into(),
                id: "camera".into(),
            })
        );
        assert!(matches!(
            cam.spec.destinations[0].endpoint,
            StreamTransport::Srt(_)
        ));
        assert_eq!(cam.spec.destinations[0].id, "studio");
        assert_eq!(
            cam.spec.destinations[1].endpoint,
            StreamTransport::Output(connect_core::OutputEndpoint {
                node: "browser-c3d4".into(),
                id: "player".into(),
                latency: None,
            })
        );
        assert_eq!((cam.generation, cam.revision), (1, 900));
        let kept_loaded = loaded.iter().find(|s| s.spec.name == "kept").unwrap();
        assert_eq!(kept_loaded.spec, kept.spec);
        assert_eq!(recorded_version(&url).await, SCHEMA_VERSION);
    }

    #[tokio::test]
    #[ignore = "requires a running Postgres via DATABASE_URL"]
    async fn version_one_migration_preserves_stream_state_and_seeds_source_revision() {
        let url = fresh_database().await;
        let store = leading_pg_store(&url).await;
        let created = store.create_stream(&stream("kept")).await.unwrap();
        run_sql(&url, "ALTER TABLE streams DROP COLUMN source_revision").await;
        run_sql(&url, "UPDATE schema_version SET version = 1").await;
        PgStore::connect(&url).await.unwrap();
        let loaded = store.load_streams().await.unwrap().remove(0);
        assert_eq!(loaded.spec, created.spec);
        assert_eq!(loaded.generation, created.generation);
        assert_eq!(loaded.revision, created.revision);
        assert_eq!(loaded.source_revision, created.revision);
        assert_eq!(recorded_version(&url).await, SCHEMA_VERSION);
    }

    #[tokio::test]
    #[ignore = "requires a running Postgres via DATABASE_URL"]
    async fn pg_source_revision_tracks_source_changes_and_recreation() {
        let store = leading_pg_store(&fresh_database().await).await;
        let mut definition = stream("identity");
        let created = store.create_stream(&definition).await.unwrap();
        definition.destinations[0].paths = 2;
        let changed = store
            .update_stream(&definition, created.revision)
            .await
            .unwrap();
        assert_eq!(changed.source_revision, created.source_revision);
        assert_ne!(changed.revision, created.revision);
        if let connect_core::StreamTransport::Srt(endpoint) = &mut definition.source {
            endpoint.node = Some("replacement".into());
        }
        let replaced = store
            .update_stream(&definition, changed.revision)
            .await
            .unwrap();
        assert_ne!(replaced.source_revision, created.source_revision);
        store
            .delete_stream(&definition.name, replaced.revision)
            .await
            .unwrap();
        let recreated = store.create_stream(&definition).await.unwrap();
        assert_ne!(recreated.source_revision, replaced.source_revision);
    }

    #[tokio::test]
    #[ignore = "requires a running Postgres via DATABASE_URL"]
    async fn an_unversioned_database_is_stamped_and_keeps_its_data() {
        let url = fresh_database().await;
        let store = leading_pg_store(&url).await;
        store
            .create_stream(&stream("kept"))
            .await
            .expect("create stream");
        store
            .upsert_node(&registration("kept-node"))
            .await
            .expect("upsert node");
        run_sql(&url, "DROP TABLE schema_version").await;

        PgStore::connect(&url).await.expect("connect");
        assert_eq!(recorded_version(&url).await, SCHEMA_VERSION);
        assert!(
            store
                .load_streams()
                .await
                .expect("load streams")
                .iter()
                .any(|s| s.spec.name == "kept")
        );
        assert!(
            store
                .load_nodes()
                .await
                .expect("load nodes")
                .iter()
                .any(|n| n.node.id == "kept-node")
        );
    }

    #[tokio::test]
    #[ignore = "requires a running Postgres via DATABASE_URL"]
    async fn a_newer_or_unknown_schema_version_is_refused() {
        for version in [SCHEMA_VERSION + 1, 0] {
            let url = fresh_database().await;
            PgStore::connect(&url).await.expect("connect");
            run_sql(
                &url,
                &format!("UPDATE schema_version SET version = {version}"),
            )
            .await;
            match PgStore::connect(&url).await {
                Err(StoreError::SchemaVersion { found, supported }) => {
                    assert_eq!(found, version);
                    assert_eq!(supported, SCHEMA_VERSION);
                }
                other => panic!("expected SchemaVersion, got {:?}", other.err()),
            }
            assert_eq!(recorded_version(&url).await, version);
        }
    }

    pub(crate) async fn leading_pg_store(url: &str) -> PgStore {
        let store = PgStore::connect(url).await.expect("connect");
        let term = store
            .acquire_lease("test", None, Duration::from_secs(60))
            .await
            .expect("acquire")
            .expect("nobody else holds the lease");
        store.for_term(term.epoch)
    }

    #[tokio::test]
    #[ignore = "requires a running Postgres via DATABASE_URL"]
    async fn pgstore_round_trips_streams_and_nodes() {
        let store = leading_pg_store(&fresh_database().await).await;

        let stored = store
            .create_stream(&stream("basic"))
            .await
            .expect("upsert stream");
        assert!(
            store
                .load_streams()
                .await
                .expect("load streams")
                .iter()
                .any(|s| s.spec.name == "basic")
        );

        store
            .upsert_node(&registration("strom-node-1"))
            .await
            .expect("upsert node");
        assert!(
            store
                .load_nodes()
                .await
                .expect("load nodes")
                .iter()
                .any(|n| n.node.id == "strom-node-1")
        );
        store
            .delete_node("strom-node-1")
            .await
            .expect("delete node");
        assert!(
            !store
                .load_nodes()
                .await
                .expect("load nodes")
                .iter()
                .any(|n| n.node.id == "strom-node-1")
        );

        store
            .delete_stream("basic", stored.revision)
            .await
            .expect("delete stream");
        assert!(
            !store
                .load_streams()
                .await
                .expect("load streams")
                .iter()
                .any(|s| s.spec.name == "basic")
        );
    }
    #[tokio::test]
    #[ignore = "requires a running Postgres via DATABASE_URL"]
    async fn pg_lease_has_one_holder_until_it_expires() {
        let url = fresh_database().await;
        let first = PgStore::connect(&url).await.unwrap();
        let second = PgStore::connect(&url).await.unwrap();
        let ttl = Duration::from_secs(3);

        let taken = first
            .acquire_lease("first", None, ttl)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            second.acquire_lease("second", None, ttl).await.unwrap(),
            None
        );
        assert!(first.renew_lease(ttl).await.unwrap());
        assert_eq!(
            second.acquire_lease("second", None, ttl).await.unwrap(),
            None
        );

        tokio::time::sleep(Duration::from_millis(3300)).await;
        let takeover = second
            .acquire_lease("second", None, ttl)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(takeover.epoch, taken.epoch + 1);
        assert!(
            !first.renew_lease(ttl).await.unwrap(),
            "an expired lease is not renewed once another store took it"
        );
        assert!(matches!(
            first.renew_lease(ttl).await,
            Err(StoreError::NotLeader)
        ));
    }

    #[tokio::test]
    #[ignore = "requires a running Postgres via DATABASE_URL"]
    async fn pg_lease_names_the_holders_address_only_while_it_lasts() {
        let url = fresh_database().await;
        let first = PgStore::connect(&url).await.unwrap();
        let second = PgStore::connect(&url).await.unwrap();
        let ttl = Duration::from_secs(2);
        assert_eq!(second.leader_address().await.unwrap(), None);

        first
            .acquire_lease("first", Some("http://controller-1:8082"), ttl)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            second.leader_address().await.unwrap().as_deref(),
            Some("http://controller-1:8082")
        );

        first.release_lease().await.unwrap();
        assert_eq!(second.leader_address().await.unwrap(), None);
        second
            .acquire_lease("second", None, ttl)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            first.leader_address().await.unwrap(),
            None,
            "a holder without an address replaces the previous one"
        );
    }

    #[tokio::test]
    #[ignore = "requires a running Postgres via DATABASE_URL"]
    async fn version_three_migration_adds_the_lease_address_and_keeps_the_lease() {
        let url = fresh_database().await;
        let store = leading_pg_store(&url).await;
        let kept = store.create_stream(&stream("kept")).await.unwrap();
        run_sql(&url, "ALTER TABLE controller_lease DROP COLUMN address").await;
        run_sql(&url, "UPDATE schema_version SET version = 3").await;

        let migrated = PgStore::connect(&url).await.unwrap();
        assert_eq!(recorded_version(&url).await, SCHEMA_VERSION);
        assert_eq!(migrated.leader_address().await.unwrap(), None);
        assert!(
            migrated
                .acquire_lease("other", Some("http://other:8082"), Duration::from_secs(60))
                .await
                .unwrap()
                .is_none(),
            "the lease taken before the migration still holds"
        );
        let loaded = store.load_streams().await.unwrap();
        assert_eq!(loaded[0].spec, kept.spec);
    }

    #[tokio::test]
    #[ignore = "requires a running Postgres via DATABASE_URL"]
    async fn version_four_migration_drops_the_network_of_inputs_and_outputs() {
        let url = fresh_database().await;
        let store = leading_pg_store(&url).await;
        let kept = store.create_stream(&stream("kept")).await.unwrap();
        run_sql(
            &url,
            r#"INSERT INTO streams (name, definition, generation, revision, source_revision)
               VALUES ('cam', '{"name": "cam",
                                "source": {"input": {"node": "browser-a1b2", "id": "camera", "network": "internet"}},
                                "destinations": [
                                  {"id": "studio", "srt": {"node": "strom-node-2", "network": "studio-lan"}},
                                  {"id": "guest", "output": {"node": "browser-c3d4", "id": "player", "network": "internet", "latency": 120}}
                                ]}', 3, 900, 900)"#,
        )
        .await;
        run_sql(&url, "UPDATE schema_version SET version = 4").await;
        PgStore::connect(&url).await.unwrap();

        let loaded = store.load_streams().await.unwrap();
        let cam = loaded.iter().find(|s| s.spec.name == "cam").unwrap();
        assert_eq!(
            cam.spec.source,
            StreamTransport::Input(connect_core::LocalEndpoint {
                node: "browser-a1b2".into(),
                id: "camera".into(),
            })
        );
        let StreamTransport::Srt(studio) = &cam.spec.destinations[0].endpoint else {
            panic!("expected an SRT destination");
        };
        assert_eq!(studio.network.as_deref(), Some("studio-lan"));
        assert_eq!(
            cam.spec.destinations[1].endpoint,
            StreamTransport::Output(connect_core::OutputEndpoint {
                node: "browser-c3d4".into(),
                id: "player".into(),
                latency: Some(120),
            })
        );
        assert_eq!((cam.generation, cam.revision), (3, 900));
        let kept_loaded = loaded.iter().find(|s| s.spec.name == "kept").unwrap();
        assert_eq!(kept_loaded.spec, kept.spec);
        assert_eq!(recorded_version(&url).await, SCHEMA_VERSION);
    }

    #[tokio::test]
    #[ignore = "requires a running Postgres via DATABASE_URL"]
    async fn pg_a_released_lease_is_taken_at_once() {
        let url = fresh_database().await;
        let first = PgStore::connect(&url).await.unwrap();
        let second = PgStore::connect(&url).await.unwrap();
        let ttl = Duration::from_secs(60);

        let taken = first
            .acquire_lease("first", None, ttl)
            .await
            .unwrap()
            .unwrap();
        first.release_lease().await.unwrap();
        assert!(
            second
                .acquire_lease("second", None, ttl)
                .await
                .unwrap()
                .is_some()
        );
        assert!(matches!(
            first
                .for_term(taken.epoch)
                .create_stream(&stream("basic"))
                .await,
            Err(StoreError::NotLeader)
        ));
    }

    #[tokio::test]
    #[ignore = "requires a running Postgres via DATABASE_URL"]
    async fn pg_every_write_is_fenced_by_the_lease() {
        let url = fresh_database().await;
        let old_store = PgStore::connect(&url).await.unwrap();
        let new_store = PgStore::connect(&url).await.unwrap();
        let ttl = Duration::from_secs(3);

        let taken = old_store
            .acquire_lease("old", None, ttl)
            .await
            .unwrap()
            .unwrap();
        let old = old_store.for_term(taken.epoch);
        let basic = old.create_stream(&stream("basic")).await.unwrap();
        let set = old
            .create_stream_set("production", &[stream("owned")], true)
            .await
            .unwrap();
        old.upsert_node(&registration("strom-node-1"))
            .await
            .unwrap();
        assert!(
            matches!(
                new_store.create_stream(&stream("other")).await,
                Err(StoreError::NotLeader)
            ),
            "a store that never took the lease writes nothing"
        );
        assert!(
            matches!(
                old_store.create_stream(&stream("other")).await,
                Err(StoreError::NotLeader)
            ),
            "the store that took it writes only through its term's handle"
        );

        tokio::time::sleep(Duration::from_millis(3300)).await;
        let takeover = new_store
            .acquire_lease("new", None, ttl)
            .await
            .unwrap()
            .unwrap();
        let new = new_store.for_term(takeover.epoch);
        let mut changed = stream("basic");
        changed.enabled = false;
        let refused = [
            old.create_stream(&stream("other")).await.err(),
            old.update_stream(&changed, basic.revision).await.err(),
            old.delete_stream("basic", basic.revision).await.err(),
            old.create_stream_set("staging", &[stream("staged")], true)
                .await
                .err(),
            old.update_stream_set("production", &[], true, set.stream_set.revision)
                .await
                .err(),
            old.upsert_node(&registration("strom-node-2")).await.err(),
            old.delete_node("strom-node-1").await.err(),
        ];
        for (index, error) in refused.into_iter().enumerate() {
            assert!(
                matches!(error, Some(StoreError::NotLeader)),
                "write {index}: {error:?}"
            );
        }

        assert_eq!(
            new.load_streams()
                .await
                .unwrap()
                .iter()
                .map(|stream| (stream.spec.name.as_str(), stream.revision))
                .collect::<Vec<_>>(),
            [
                ("basic", basic.revision),
                ("owned", set.stream_set.streams[0].revision)
            ]
        );
        assert_eq!(new.load_nodes().await.unwrap().len(), 1);
        new.update_stream(&changed, basic.revision).await.unwrap();
    }

    #[tokio::test]
    #[ignore = "requires a running Postgres via DATABASE_URL"]
    async fn pg_a_takeover_waits_for_a_write_past_its_fence() {
        let url = fresh_database().await;
        let old_store = PgStore::connect(&url).await.unwrap();
        let new = std::sync::Arc::new(PgStore::connect(&url).await.unwrap());
        let ttl = Duration::from_secs(3);
        let taken = old_store
            .acquire_lease("old", None, ttl)
            .await
            .unwrap()
            .unwrap();
        let old = old_store.for_term(taken.epoch);

        let mut transaction = old.pool.begin().await.unwrap();
        old.fence(&mut transaction).await.unwrap();
        sqlx::query("INSERT INTO nodes (id, registration) VALUES ('late', '{}')")
            .execute(&mut *transaction)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(3300)).await;
        let takeover = tokio::spawn({
            let new = new.clone();
            async move { new.acquire_lease("new", None, ttl).await }
        });
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(
            !takeover.is_finished(),
            "the takeover waits on the write's share lock"
        );

        transaction.commit().await.unwrap();
        assert!(takeover.await.unwrap().unwrap().is_some());
        let ids: Vec<String> = sqlx::query_scalar("SELECT id FROM nodes")
            .fetch_all(&new.pool)
            .await
            .unwrap();
        assert_eq!(
            ids,
            ["late"],
            "the new holder reads the write it waited for"
        );
    }
    fn status_of(name: &str) -> StreamStatus {
        StreamStatus {
            format_policy: connect_core::FormatPolicy::Report,
            name: name.to_string(),
            generation: 1,
            observed_generation: Some(1),
            status: connect_core::PathStatus::Flowing,
            nodes: Vec::new(),
            conditions: Vec::new(),
            ingress: None,
            destinations: Vec::new(),
        }
    }

    #[tokio::test]
    async fn memstore_stream_statuses_go_with_their_stream() {
        let store = MemStore::new();
        let basic = store.create_stream(&stream("basic")).await.unwrap();
        store
            .save_stream_statuses(&[status_of("basic"), status_of("gone")])
            .await
            .unwrap();
        assert_eq!(
            store.load_stream_statuses().await.unwrap(),
            [status_of("basic")]
        );
        store.delete_stream("basic", basic.revision).await.unwrap();
        assert!(store.load_stream_statuses().await.unwrap().is_empty());
    }

    #[tokio::test]
    #[ignore = "requires a running Postgres via DATABASE_URL"]
    async fn pg_stream_statuses_go_with_their_stream_and_are_fenced() {
        let url = fresh_database().await;
        let store = leading_pg_store(&url).await;
        let basic = store.create_stream(&stream("basic")).await.unwrap();
        store
            .create_stream_set("production", &[stream("owned")], true)
            .await
            .unwrap();
        store
            .save_stream_statuses(&[status_of("basic"), status_of("owned"), status_of("gone")])
            .await
            .unwrap();
        let mut flowing = status_of("basic");
        flowing.status = connect_core::PathStatus::Degraded;
        store
            .save_stream_statuses(std::slice::from_ref(&flowing))
            .await
            .unwrap();
        assert_eq!(
            store.load_stream_statuses().await.unwrap(),
            [flowing, status_of("owned")]
        );

        store.delete_stream("basic", basic.revision).await.unwrap();
        let set = store.load_stream_sets().await.unwrap();
        store
            .update_stream_set("production", &[], true, set[0].revision)
            .await
            .unwrap();
        assert!(store.load_stream_statuses().await.unwrap().is_empty());

        store.release_lease().await.unwrap();
        assert!(matches!(
            store.save_stream_statuses(&[status_of("basic")]).await,
            Err(StoreError::NotLeader)
        ));
    }
    #[tokio::test]
    #[ignore = "requires a running Postgres via DATABASE_URL"]
    async fn pg_an_earlier_term_writes_nothing_once_the_lease_is_taken_again() {
        let url = fresh_database().await;
        let store = PgStore::connect(&url).await.unwrap();
        let ttl = Duration::from_secs(60);
        let first = store
            .acquire_lease("one", None, ttl)
            .await
            .unwrap()
            .unwrap();
        let earlier = store.for_term(first.epoch);
        let basic = earlier.create_stream(&stream("basic")).await.unwrap();

        store.release_lease().await.unwrap();
        let second = store
            .acquire_lease("one", None, ttl)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(second.epoch, first.epoch + 1);
        assert!(matches!(
            earlier.delete_stream("basic", basic.revision).await,
            Err(StoreError::NotLeader)
        ));
        store
            .for_term(second.epoch)
            .delete_stream("basic", basic.revision)
            .await
            .unwrap();
    }
}
