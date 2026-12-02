//! SQLite incident store.
//!
//! The `incidents` table holds every row: a time, a kind, the profile and
//! codec around it, and the journal lines from the same window. The
//! `pending_incidents` table holds an episode until its window closes, so a
//! watcher crash does not lose it. The `off_episodes` table holds a written
//! off row until its card returns, so a restart does not write a second one;
//! `off_episode_levels` holds that episode's pre-off stream levels, so the
//! return can still be judged against them.

use std::path::Path;

use anyhow::{Context, Result, bail};
use rusqlite::{Connection, ErrorCode, OptionalExtension, params};

use crate::paths;

/// Bump this when the schema changes, and add the migration below.
pub const SCHEMA_VERSION: i64 = 4;

const SCHEMA_V1: &str = r#"
CREATE TABLE IF NOT EXISTS incidents (
    id             INTEGER PRIMARY KEY,
    at_unix        INTEGER NOT NULL,
    kind           TEXT    NOT NULL,
    device         TEXT,
    profile_before TEXT,
    profile_after  TEXT,
    codec          TEXT,
    detail         TEXT,
    journal        TEXT
);
CREATE INDEX IF NOT EXISTS incidents_at_unix ON incidents(at_unix);
"#;

/// The columns version 1 expects, with the type affinity SQLite must report
/// and whether the column rejects NULL. `id` is checked separately: it must
/// stay the `INTEGER PRIMARY KEY` rowid alias that `last_insert_rowid` returns.
const V1_COLUMNS: [(&str, Affinity, bool); 9] = [
    ("id", Affinity::Integer, false),
    ("at_unix", Affinity::Integer, true),
    ("kind", Affinity::Text, true),
    ("device", Affinity::Text, false),
    ("profile_before", Affinity::Text, false),
    ("profile_after", Affinity::Text, false),
    ("codec", Affinity::Text, false),
    ("detail", Affinity::Text, false),
    ("journal", Affinity::Text, false),
];

/// The columns version 2 expects for `pending_incidents`, with the type
/// affinity SQLite must report and whether the column rejects NULL. `id` is
/// checked separately: it must stay the `INTEGER PRIMARY KEY` rowid alias.
const PENDING_COLUMNS: [(&str, Affinity, bool); 12] = [
    ("id", Affinity::Integer, false),
    ("card_id", Affinity::Integer, true),
    ("at_unix", Affinity::Integer, true),
    ("kind", Affinity::Text, true),
    ("device", Affinity::Text, false),
    ("profile_before", Affinity::Text, false),
    ("profile_after", Affinity::Text, false),
    ("codec", Affinity::Text, false),
    ("detail", Affinity::Text, false),
    ("journal", Affinity::Text, false),
    ("deadline", Affinity::Integer, true),
    ("from_journal", Affinity::Integer, true),
];

/// The columns version 3 expects for `off_episodes`. The unique `card_id` is
/// checked as an index, because the column must stay a plain value, not a
/// rowid alias.
const OFF_EPISODE_COLUMNS: [(&str, Affinity, bool); 2] = [
    ("card_id", Affinity::Integer, true),
    ("row_id", Affinity::Integer, true),
];

/// Version 4 adds the off transition. A version 3 marker has no start, so the
/// row time is its fallback.
const OFF_EPISODE_V4_COLUMNS: [(&str, Affinity, bool); 3] = [
    ("card_id", Affinity::Integer, true),
    ("row_id", Affinity::Integer, true),
    ("start_unix", Affinity::Integer, false),
];

/// The columns version 4 expects for `off_episode_levels`. The levels are a
/// JSON array in one value, because the watcher's stream shape is its own.
const OFF_LEVEL_COLUMNS: [(&str, Affinity, bool); 2] = [
    ("card_id", Affinity::Integer, true),
    ("levels", Affinity::Text, true),
];

/// A pending episode must survive a watcher crash inside its teardown
/// window. The unique key makes a replayed journal line idempotent.
const SCHEMA_V2: &str = r#"
CREATE TABLE IF NOT EXISTS pending_incidents (
    id             INTEGER PRIMARY KEY,
    card_id        INTEGER NOT NULL,
    at_unix        INTEGER NOT NULL,
    kind           TEXT    NOT NULL,
    device         TEXT,
    profile_before TEXT,
    profile_after  TEXT,
    codec          TEXT,
    detail         TEXT,
    journal        TEXT,
    deadline       INTEGER NOT NULL,
    from_journal   INTEGER NOT NULL,
    UNIQUE(card_id, at_unix, kind)
);
"#;

/// A written off row must stay open across a watcher restart, or the next
/// watcher sees the card still off and writes a second row for one episode.
/// The unique `card_id` replaces the marker when a later episode writes.
const SCHEMA_V3: &str = r#"
CREATE TABLE IF NOT EXISTS off_episodes (
    card_id INTEGER NOT NULL UNIQUE,
    row_id  INTEGER NOT NULL
);
"#;

/// A transport row folded into an off episode keeps the transport time, not
/// the off transition. The marker must keep the transition, or a restarted
/// watcher treats a line before the off as part of it.
const SCHEMA_V4_START: &str = r#"
ALTER TABLE off_episodes ADD COLUMN start_unix INTEGER;
"#;

/// A restart during the off loses the in-memory stream levels, so the return
/// would be compared with the flat level during the off. Keep the pre-off
/// levels beside the marker. A v3 database gains only this table.
const SCHEMA_V4_LEVELS: &str = r#"
CREATE TABLE IF NOT EXISTS off_episode_levels (
    card_id INTEGER NOT NULL UNIQUE,
    levels  TEXT    NOT NULL
);
"#;

/// The incident kinds this tool records. Keep the list in sync with the README.
pub mod kind {
    pub const TRANSPORT_FAILURE: &str = "transport-failure";
    pub const SCO_ORPHAN: &str = "sco-orphan";
    pub const PROFILE_CHANGE: &str = "profile-change";
    pub const CODEC_CHANGE: &str = "codec-change";
    pub const BALANCE_DRIFT: &str = "balance-drift";
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Incident {
    /// Seconds since the Unix epoch, UTC.
    pub at_unix: i64,
    pub kind: String,
    pub device: Option<String>,
    pub profile_before: Option<String>,
    pub profile_after: Option<String>,
    pub codec: Option<String>,
    pub detail: Option<String>,
    pub journal: Option<String>,
}

/// A pending episode, kept in the store until its teardown window closes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingRow {
    pub id: i64,
    pub card_id: u64,
    pub deadline: i64,
    pub from_journal: bool,
    pub incident: Incident,
}

/// A written off row whose card has not returned.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffEpisodeRow {
    pub card_id: u64,
    pub row_id: i64,
    /// The off transition, which starts the open episode. For a version 3
    /// marker it is the row time, which is the transport time when one folded.
    pub start_unix: i64,
    /// The pre-off stream levels, as the watcher encoded them.
    pub levels: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Summary {
    pub total: i64,
    pub last_at: Option<i64>,
}

pub struct Store {
    conn: Connection,
}

/// `PRAGMA journal_mode=WAL` does not use SQLite's busy handler. Two first
/// opens can collide, so retry while another connection changes the mode.
fn enable_wal(conn: &Connection) -> Result<()> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        match conn.execute_batch("PRAGMA journal_mode=WAL;") {
            Ok(()) => return Ok(()),
            Err(error) => {
                let busy = matches!(
                    error.sqlite_error_code(),
                    Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked)
                );
                if busy && std::time::Instant::now() < deadline {
                    std::thread::sleep(std::time::Duration::from_millis(20));
                    continue;
                }
                return Err(error).context("enable WAL mode");
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Affinity {
    Integer,
    Text,
    Blob,
    Real,
    Numeric,
}

/// SQLite's declared-type-to-affinity rules.
fn affinity(declared_type: &str) -> Affinity {
    let declared_type = declared_type.to_ascii_uppercase();
    if declared_type.contains("INT") {
        Affinity::Integer
    } else if declared_type.contains("CHAR")
        || declared_type.contains("CLOB")
        || declared_type.contains("TEXT")
    {
        Affinity::Text
    } else if declared_type.contains("BLOB") || declared_type.is_empty() {
        Affinity::Blob
    } else if declared_type.contains("REAL")
        || declared_type.contains("FLOA")
        || declared_type.contains("DOUB")
    {
        Affinity::Real
    } else {
        Affinity::Numeric
    }
}

struct Column {
    name: String,
    declared_type: String,
    not_null: bool,
    has_default: bool,
    pk: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IncidentsTable {
    Missing,
    V1,
    WrongShape,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PendingTable {
    Missing,
    V2,
    WrongShape,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OffEpisodeTable {
    Missing,
    V3,
    V4,
    WrongShape,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OffLevelTable {
    Missing,
    V4,
    WrongShape,
}

/// Bring the database to the current schema version.
///
/// A table that cannot serve its contract is never dropped. It is renamed and
/// left beside the new table, so its rows stay available for recovery. A
/// version 1 database gains the pending table, the off episode table, and the
/// off episode levels table in the same step.
fn prepare_schema(conn: &mut Connection, path: &Path) -> Result<()> {
    let version = user_version(conn)?;
    check_schema_version(path, version)?;
    if version == SCHEMA_VERSION
        && incidents_table(conn)? == IncidentsTable::V1
        && pending_table(conn)? == PendingTable::V2
        && off_episode_table(conn)? == OffEpisodeTable::V4
        && off_level_table(conn)? == OffLevelTable::V4
    {
        return Ok(());
    }

    let transaction = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .context("start the schema transaction")?;

    // Recheck under the write lock: another process may have migrated the
    // database between the read above and this transaction.
    let version = user_version(&transaction)?;
    check_schema_version(path, version)?;

    if incidents_table(&transaction)? == IncidentsTable::WrongShape {
        let legacy = quarantine_incidents(&transaction)?;
        eprintln!(
            "btguard: the incidents table had an unexpected shape; moved it to {legacy} and kept its rows"
        );
    }
    if pending_table(&transaction)? == PendingTable::WrongShape {
        let legacy = quarantine_pending(&transaction)?;
        eprintln!(
            "btguard: the pending incidents table had an unexpected shape; moved it to {legacy} and kept its rows"
        );
    }
    if off_episode_table(&transaction)? == OffEpisodeTable::WrongShape {
        let legacy = quarantine_off_episodes(&transaction)?;
        eprintln!(
            "btguard: the off episode table had an unexpected shape; moved it to {legacy} and kept its rows"
        );
    }
    if off_level_table(&transaction)? == OffLevelTable::WrongShape {
        let legacy = quarantine_off_levels(&transaction)?;
        eprintln!(
            "btguard: the off episode levels table had an unexpected shape; moved it to {legacy} and kept its rows"
        );
    }

    transaction
        .execute_batch(SCHEMA_V1)
        .context("create the incident schema")?;
    transaction
        .execute_batch(SCHEMA_V2)
        .context("create the pending incident schema")?;
    transaction
        .execute_batch(SCHEMA_V3)
        .context("create the off episode schema")?;
    // A version 1 or 2 database creates the table above; a version 3
    // database already has it. Either way it gains the off transition here,
    // under the same write lock. A v4 database from the other migration has
    // the column already and skips it.
    if off_episode_table(&transaction)? == OffEpisodeTable::V3 {
        transaction
            .execute_batch(SCHEMA_V4_START)
            .context("add the off episode start column")?;
    }
    transaction
        .execute_batch(SCHEMA_V4_LEVELS)
        .context("create the off episode levels schema")?;
    transaction.pragma_update(None, "user_version", SCHEMA_VERSION)?;
    transaction
        .commit()
        .context("commit the schema transaction")?;
    Ok(())
}

fn user_version(conn: &Connection) -> Result<i64> {
    Ok(conn.query_row("PRAGMA user_version", [], |row| row.get(0))?)
}

fn check_schema_version(path: &Path, version: i64) -> Result<()> {
    if version > SCHEMA_VERSION {
        bail!(
            "{} uses schema version {version}, but this build understands only {SCHEMA_VERSION}",
            path.display()
        );
    }
    Ok(())
}

fn incidents_table(conn: &Connection) -> Result<IncidentsTable> {
    let object_type: Option<String> = conn
        .query_row(
            "SELECT type FROM sqlite_master WHERE name = 'incidents' COLLATE NOCASE",
            [],
            |row| row.get(0),
        )
        .optional()?;

    match object_type.as_deref() {
        None => Ok(IncidentsTable::Missing),
        Some("table") => {
            if columns_match(conn, "incidents", &V1_COLUMNS)? {
                Ok(IncidentsTable::V1)
            } else {
                Ok(IncidentsTable::WrongShape)
            }
        }
        Some(other) => bail!("the database has a {other} named incidents, not a table"),
    }
}

fn pending_table(conn: &Connection) -> Result<PendingTable> {
    let object_type: Option<String> = conn
        .query_row(
            "SELECT type FROM sqlite_master WHERE name = 'pending_incidents' COLLATE NOCASE",
            [],
            |row| row.get(0),
        )
        .optional()?;

    match object_type.as_deref() {
        None => Ok(PendingTable::Missing),
        Some("table") => {
            if columns_match(conn, "pending_incidents", &PENDING_COLUMNS)?
                && has_unique_key(conn, "pending_incidents", &["at_unix", "card_id", "kind"])?
            {
                Ok(PendingTable::V2)
            } else {
                Ok(PendingTable::WrongShape)
            }
        }
        Some(other) => bail!("the database has a {other} named pending_incidents, not a table"),
    }
}

fn off_episode_table(conn: &Connection) -> Result<OffEpisodeTable> {
    let object_type: Option<String> = conn
        .query_row(
            "SELECT type FROM sqlite_master WHERE name = 'off_episodes' COLLATE NOCASE",
            [],
            |row| row.get(0),
        )
        .optional()?;

    match object_type.as_deref() {
        None => Ok(OffEpisodeTable::Missing),
        Some("table") => {
            let unique = has_unique_key(conn, "off_episodes", &["card_id"])?;
            if unique && columns_match(conn, "off_episodes", &OFF_EPISODE_V4_COLUMNS)? {
                Ok(OffEpisodeTable::V4)
            } else if unique && columns_match(conn, "off_episodes", &OFF_EPISODE_COLUMNS)? {
                Ok(OffEpisodeTable::V3)
            } else {
                Ok(OffEpisodeTable::WrongShape)
            }
        }
        Some(other) => bail!("the database has a {other} named off_episodes, not a table"),
    }
}

fn off_level_table(conn: &Connection) -> Result<OffLevelTable> {
    let object_type: Option<String> = conn
        .query_row(
            "SELECT type FROM sqlite_master WHERE name = 'off_episode_levels' COLLATE NOCASE",
            [],
            |row| row.get(0),
        )
        .optional()?;

    match object_type.as_deref() {
        None => Ok(OffLevelTable::Missing),
        Some("table") => {
            if columns_match(conn, "off_episode_levels", &OFF_LEVEL_COLUMNS)?
                && has_unique_key(conn, "off_episode_levels", &["card_id"])?
            {
                Ok(OffLevelTable::V4)
            } else {
                Ok(OffLevelTable::WrongShape)
            }
        }
        Some(other) => bail!("the database has a {other} named off_episode_levels, not a table"),
    }
}

/// `save_pending` and the off episode upsert use a unique conflict target.
/// SQLite accepts that target only through a non-partial unique index over
/// exactly those columns; it does not care about their order. `table` is one
/// of the constants above, never user input.
fn has_unique_key(conn: &Connection, table: &str, expected: &[&str]) -> Result<bool> {
    let mut statement = conn.prepare(&format!(
        "SELECT name FROM pragma_index_list('{table}')
         WHERE \"unique\" = 1 AND partial = 0"
    ))?;
    let indexes = statement
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;

    let mut expected: Vec<String> = expected
        .iter()
        .map(|name| name.to_ascii_lowercase())
        .collect();
    expected.sort();

    for index in indexes {
        let mut statement =
            conn.prepare("SELECT name FROM pragma_index_info(?1) ORDER BY seqno")?;
        let names = statement
            .query_map([&index], |row| row.get::<_, Option<String>>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        if names.iter().any(Option::is_none) {
            continue;
        }
        let mut names: Vec<String> = names
            .into_iter()
            .flatten()
            .map(|name| name.to_ascii_lowercase())
            .collect();
        names.sort();
        if names == expected {
            return Ok(true);
        }
    }
    Ok(false)
}

fn columns_match(
    conn: &Connection,
    table: &str,
    expected: &[(&str, Affinity, bool)],
) -> Result<bool> {
    // `table` is one of the constants above; PRAGMA takes no parameters here.
    let mut statement = conn.prepare(&format!("PRAGMA table_info({table})"))?;
    let columns = statement
        .query_map([], |row| {
            Ok(Column {
                name: row.get(1)?,
                declared_type: row.get(2)?,
                not_null: row.get::<_, i64>(3)? != 0,
                has_default: row.get::<_, Option<String>>(4)?.is_some(),
                pk: row.get(5)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;

    let mut seen = vec![false; expected.len()];
    for column in &columns {
        let Some(index) = expected
            .iter()
            .position(|(name, _, _)| column.name.eq_ignore_ascii_case(name))
        else {
            // An extra column is harmless only when this store can omit it.
            if column.not_null && !column.has_default {
                return Ok(false);
            }
            continue;
        };
        if seen[index] {
            return Ok(false);
        }
        seen[index] = true;

        let (name, expected_affinity, not_null) = expected[index];
        if name == "id" {
            // `id` must stay the exact `INTEGER PRIMARY KEY` rowid alias:
            // `insert` reads `last_insert_rowid`, and both tables address
            // their rows by this id.
            if column.pk != 1 || !column.declared_type.trim().eq_ignore_ascii_case("INTEGER") {
                return Ok(false);
            }
        } else if column.pk != 0
            || column.not_null != not_null
            || affinity(&column.declared_type) != expected_affinity
        {
            return Ok(false);
        }
    }

    Ok(seen.iter().all(|matched| *matched))
}

/// Move the wrong-shape `incidents` table to a free `incidents_legacy*` name.
fn quarantine_incidents(conn: &Connection) -> Result<String> {
    // A renamed table keeps its index names. Free the name that the new table
    // needs. An index holds no incident rows, so dropping it loses no data.
    let legacy_index: bool = conn.query_row(
        "SELECT EXISTS(
             SELECT 1 FROM sqlite_master
             WHERE type = 'index'
               AND name = 'incidents_at_unix'
               AND tbl_name = 'incidents' COLLATE NOCASE
         )",
        [],
        |row| row.get(0),
    )?;
    if legacy_index {
        conn.execute_batch("DROP INDEX incidents_at_unix")
            .context("drop the index of the old incidents table")?;
    }

    rename_table(conn, "incidents")
}

/// Move the wrong-shape `pending_incidents` table to a free
/// `pending_incidents_legacy*` name.
fn quarantine_pending(conn: &Connection) -> Result<String> {
    rename_table(conn, "pending_incidents")
}

/// Move the wrong-shape `off_episodes` table to a free `off_episodes_legacy*`
/// name. Its unique index is an autoindex, and SQLite renames it with the
/// table, so the new table gets a free name of its own.
fn quarantine_off_episodes(conn: &Connection) -> Result<String> {
    rename_table(conn, "off_episodes")
}

/// Move the wrong-shape `off_episode_levels` table to a free
/// `off_episode_levels_legacy*` name.
fn quarantine_off_levels(conn: &Connection) -> Result<String> {
    rename_table(conn, "off_episode_levels")
}

fn rename_table(conn: &Connection, table: &str) -> Result<String> {
    let legacy = next_legacy_name(conn, table)?;
    conn.execute_batch(&format!("ALTER TABLE \"{table}\" RENAME TO \"{legacy}\""))
        .with_context(|| format!("move the old {table} table aside"))?;
    Ok(legacy)
}

fn next_legacy_name(conn: &Connection, table: &str) -> Result<String> {
    for suffix in 1..=1000 {
        let name = if suffix == 1 {
            format!("{table}_legacy")
        } else {
            format!("{table}_legacy_{suffix}")
        };
        let taken: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name = ?1 COLLATE NOCASE)",
            params![name],
            |row| row.get(0),
        )?;
        if !taken {
            return Ok(name);
        }
    }
    bail!("no free name for the old {table} table")
}

/// Insert one incident row on any connection or transaction.
fn insert_incident(conn: &Connection, incident: &Incident) -> Result<i64> {
    conn.execute(
        "INSERT INTO incidents
             (at_unix, kind, device, profile_before, profile_after, codec, detail, journal)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        params![
            incident.at_unix,
            incident.kind,
            incident.device,
            incident.profile_before,
            incident.profile_after,
            incident.codec,
            incident.detail,
            incident.journal,
        ],
    )?;
    Ok(conn.last_insert_rowid())
}

/// Open or replace the marker for a card's off episode.
fn upsert_off_episode(conn: &Connection, card_id: u64, row_id: i64, start_unix: i64) -> Result<()> {
    conn.execute(
        "INSERT INTO off_episodes (card_id, row_id, start_unix)
         VALUES (?1, ?2, ?3)
         ON CONFLICT(card_id) DO UPDATE SET
             row_id = excluded.row_id,
             start_unix = excluded.start_unix",
        params![card_id as i64, row_id, start_unix],
    )?;
    Ok(())
}

/// Store the pre-off levels with the marker, or clear a stale value when the
/// episode has none.
fn upsert_off_levels(conn: &Connection, card_id: u64, levels: Option<&str>) -> Result<()> {
    match levels {
        Some(levels) => {
            conn.execute(
                "INSERT INTO off_episode_levels (card_id, levels)
                 VALUES (?1, ?2)
                 ON CONFLICT(card_id) DO UPDATE SET levels = excluded.levels",
                params![card_id as i64, levels],
            )?;
        }
        None => {
            conn.execute(
                "DELETE FROM off_episode_levels WHERE card_id = ?1",
                params![card_id as i64],
            )?;
        }
    }
    Ok(())
}

impl Store {
    pub fn open_default() -> Result<Self> {
        Self::open(&paths::db_path()?)
    }

    pub fn open(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("create {}", parent.display()))?;
        }

        let mut conn =
            Connection::open(path).with_context(|| format!("open {}", path.display()))?;
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        enable_wal(&conn)?;
        prepare_schema(&mut conn, path)?;

        Ok(Self { conn })
    }

    /// Record one incident. The watcher is the only producer.
    pub fn insert(&self, incident: &Incident) -> Result<i64> {
        insert_incident(&self.conn, incident)
    }

    /// Persist a pending episode before its source line advances the journal
    /// cursor. The unique key makes a replayed line update the same row.
    pub fn save_pending(
        &self,
        card_id: u64,
        deadline: i64,
        from_journal: bool,
        incident: &Incident,
    ) -> Result<i64> {
        self.conn.execute(
            "INSERT INTO pending_incidents
                 (card_id, at_unix, kind, device, profile_before, profile_after,
                  codec, detail, journal, deadline, from_journal)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
             ON CONFLICT(card_id, at_unix, kind) DO UPDATE SET
                 device = excluded.device,
                 profile_before = excluded.profile_before,
                 profile_after = excluded.profile_after,
                 codec = excluded.codec,
                 detail = excluded.detail,
                 journal = excluded.journal,
                 deadline = excluded.deadline,
                 from_journal = excluded.from_journal",
            params![
                card_id as i64,
                incident.at_unix,
                incident.kind,
                incident.device,
                incident.profile_before,
                incident.profile_after,
                incident.codec,
                incident.detail,
                incident.journal,
                deadline,
                from_journal,
            ],
        )?;
        let id = self.conn.query_row(
            "SELECT id FROM pending_incidents
             WHERE card_id = ?1 AND at_unix = ?2 AND kind = ?3",
            params![card_id as i64, incident.at_unix, incident.kind],
            |row| row.get(0),
        )?;
        Ok(id)
    }

    /// Drop a pending episode that a normal teardown canceled.
    pub fn drop_pending(&self, id: i64) -> Result<()> {
        self.conn
            .execute("DELETE FROM pending_incidents WHERE id = ?1", [id])?;
        Ok(())
    }

    /// Move a pending episode into the incident log in one transaction, so a
    /// crash leaves either the pending row or the incident row, never both and
    /// never neither.
    pub fn promote_pending(&self, id: i64, incident: &Incident) -> Result<i64> {
        let transaction = self.conn.unchecked_transaction()?;
        let incident_id = insert_incident(&transaction, incident)?;
        transaction.execute("DELETE FROM pending_incidents WHERE id = ?1", [id])?;
        transaction.commit()?;
        Ok(incident_id)
    }

    /// Move an off episode into the incident log, open its marker, and save
    /// the pre-off levels in one transaction. The marker keeps the off
    /// transition, not the folded transport time. A crash then leaves either
    /// a pending row, or an incident row with a marker and its levels, never
    /// an off row that the next watcher cannot judge.
    pub fn promote_off_pending(
        &self,
        id: i64,
        card_id: u64,
        start_unix: i64,
        incident: &Incident,
        levels: Option<&str>,
    ) -> Result<i64> {
        let transaction = self.conn.unchecked_transaction()?;
        let incident_id = insert_incident(&transaction, incident)?;
        transaction.execute("DELETE FROM pending_incidents WHERE id = ?1", [id])?;
        upsert_off_episode(&transaction, card_id, incident_id, start_unix)?;
        upsert_off_levels(&transaction, card_id, levels)?;
        transaction.commit()?;
        Ok(incident_id)
    }

    /// Save the pre-off levels as soon as an off episode starts. The row and
    /// marker come later; a restart inside the pending window still needs
    /// these levels.
    pub fn save_off_levels(&self, card_id: u64, levels: Option<&str>) -> Result<()> {
        upsert_off_levels(&self.conn, card_id, levels)
    }

    /// Drop levels that no pending episode or marker needs.
    pub fn drop_off_levels(&self, card_id: u64) -> Result<()> {
        self.conn.execute(
            "DELETE FROM off_episode_levels WHERE card_id = ?1",
            params![card_id as i64],
        )?;
        Ok(())
    }

    /// The levels saved for a card, including a pending off that has no marker.
    pub fn load_off_levels(&self, card_id: u64) -> Result<Option<String>> {
        Ok(self
            .conn
            .query_row(
                "SELECT levels FROM off_episode_levels WHERE card_id = ?1",
                params![card_id as i64],
                |row| row.get(0),
            )
            .optional()?)
    }

    /// A return or a disconnect ends the card's off episode, and its saved
    /// levels are no longer a target.
    pub fn drop_off_episode(&self, card_id: u64) -> Result<()> {
        let transaction = self.conn.unchecked_transaction()?;
        transaction.execute(
            "DELETE FROM off_episodes WHERE card_id = ?1",
            params![card_id as i64],
        )?;
        transaction.execute(
            "DELETE FROM off_episode_levels WHERE card_id = ?1",
            params![card_id as i64],
        )?;
        transaction.commit()?;
        Ok(())
    }

    /// The off episodes whose card has not returned, with their pre-off
    /// levels. A version 3 marker has no off transition, so its row time is
    /// the fallback.
    pub fn load_off_episodes(&self) -> Result<Vec<OffEpisodeRow>> {
        let mut statement = self.conn.prepare(
            "SELECT o.card_id, o.row_id, COALESCE(o.start_unix, i.at_unix), l.levels
             FROM off_episodes o
             JOIN incidents i ON i.id = o.row_id
             LEFT JOIN off_episode_levels l ON l.card_id = o.card_id
             ORDER BY o.card_id",
        )?;
        let rows = statement.query_map([], |row| {
            Ok(OffEpisodeRow {
                card_id: row.get::<_, i64>(0)? as u64,
                row_id: row.get(1)?,
                start_unix: row.get(2)?,
                levels: row.get(3)?,
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    /// Pending episodes left by a previous watcher.
    pub fn load_pending(&self) -> Result<Vec<PendingRow>> {
        let mut statement = self.conn.prepare(
            "SELECT id, card_id, deadline, from_journal,
                    at_unix, kind, device, profile_before, profile_after,
                    codec, detail, journal
             FROM pending_incidents
             ORDER BY at_unix, id",
        )?;
        let rows = statement.query_map([], |row| {
            Ok(PendingRow {
                id: row.get(0)?,
                card_id: row.get::<_, i64>(1)? as u64,
                deadline: row.get(2)?,
                from_journal: row.get(3)?,
                incident: Incident {
                    at_unix: row.get(4)?,
                    kind: row.get(5)?,
                    device: row.get(6)?,
                    profile_before: row.get(7)?,
                    profile_after: row.get(8)?,
                    codec: row.get(9)?,
                    detail: row.get(10)?,
                    journal: row.get(11)?,
                },
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    /// Add one journal line to an incident that is already recorded. The
    /// watcher uses this to attach lines that arrive after the event.
    pub fn append_journal(&self, id: i64, line: &str) -> Result<()> {
        self.conn.execute(
            "UPDATE incidents
             SET journal = CASE
                 WHEN journal IS NULL OR journal = '' THEN ?2
                 ELSE journal || char(10) || ?2
             END
             WHERE id = ?1",
            params![id, line],
        )?;
        Ok(())
    }

    /// Replace the codec of a row when the codec update arrives after the
    /// profile change.
    pub fn update_codec(&self, id: i64, codec: &str) -> Result<()> {
        self.conn.execute(
            "UPDATE incidents SET codec = ?2 WHERE id = ?1",
            params![id, codec],
        )?;
        Ok(())
    }

    /// Turn a codec row into the profile row for the same episode.
    pub fn promote_to_profile_change(
        &self,
        id: i64,
        profile_before: Option<&str>,
        profile_after: Option<&str>,
        codec: Option<&str>,
        journal: Option<&str>,
    ) -> Result<()> {
        self.conn.execute(
            "UPDATE incidents
             SET kind = ?2,
                 profile_before = ?3,
                 profile_after = ?4,
                 codec = ?5,
                 detail = NULL,
                 journal = COALESCE(?6, journal)
             WHERE id = ?1",
            params![
                id,
                kind::PROFILE_CHANGE,
                profile_before,
                profile_after,
                codec,
                journal
            ],
        )?;
        Ok(())
    }

    pub fn summary(&self) -> Result<Summary> {
        let (total, last_at) =
            self.conn
                .query_row("SELECT COUNT(*), MAX(at_unix) FROM incidents", [], |row| {
                    Ok((row.get::<_, i64>(0)?, row.get::<_, Option<i64>>(1)?))
                })?;
        Ok(Summary { total, last_at })
    }

    /// Incidents at or after `cutoff`, newest first.
    pub fn since(&self, cutoff: i64, limit: usize) -> Result<Vec<Incident>> {
        let mut statement = self.conn.prepare(
            "SELECT at_unix, kind, device, profile_before, profile_after, codec, detail, journal
             FROM incidents
             WHERE at_unix >= ?1
             ORDER BY at_unix DESC, id DESC
             LIMIT ?2",
        )?;

        let rows = statement.query_map(params![cutoff, limit as i64], |row| {
            Ok(Incident {
                at_unix: row.get(0)?,
                kind: row.get(1)?,
                device: row.get(2)?,
                profile_before: row.get(3)?,
                profile_after: row.get(4)?,
                codec: row.get(5)?,
                detail: row.get(6)?,
                journal: row.get(7)?,
            })
        })?;

        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(at_unix: i64, kind: &str) -> Incident {
        Incident {
            at_unix,
            kind: kind.to_owned(),
            device: Some("bluez_card.1C_0A_E0_A3_E2_D0".to_owned()),
            profile_before: Some("a2dp-sink-sbc".to_owned()),
            profile_after: Some("headset-head-unit".to_owned()),
            codec: Some("sbc".to_owned()),
            detail: None,
            journal: Some(
                "spa.bluez5: Failure in Bluetooth audio transport /org/bluez/hci0/dev_1C_0A_E0_A3_E2_D0/sep1/fd0"
                    .to_owned(),
            ),
        }
    }

    fn store() -> (tempfile::TempDir, Store) {
        let dir = tempfile::tempdir().expect("temp dir");
        let store = Store::open(&dir.path().join("incidents.db")).expect("open the store");
        (dir, store)
    }

    /// The version 2 pending columns, without a unique key.
    const PENDING_TABLE_COLUMNS: &str = "
        id             INTEGER PRIMARY KEY,
        card_id        INTEGER NOT NULL,
        at_unix        INTEGER NOT NULL,
        kind           TEXT    NOT NULL,
        device         TEXT,
        profile_before TEXT,
        profile_after  TEXT,
        codec          TEXT,
        detail         TEXT,
        journal        TEXT,
        deadline       INTEGER NOT NULL,
        from_journal   INTEGER NOT NULL";

    #[test]
    fn a_new_store_is_empty() {
        let (_dir, store) = store();
        assert_eq!(
            store.summary().unwrap(),
            Summary {
                total: 0,
                last_at: None
            }
        );
        assert!(store.since(0, 10).unwrap().is_empty());
    }

    #[test]
    fn inserts_survive_a_reopen() {
        let (dir, store) = store();
        let id = store
            .insert(&sample(1_700_000_000, kind::TRANSPORT_FAILURE))
            .unwrap();
        assert!(id > 0);
        drop(store);

        let reopened = Store::open(&dir.path().join("incidents.db")).unwrap();
        assert_eq!(
            reopened.summary().unwrap(),
            Summary {
                total: 1,
                last_at: Some(1_700_000_000)
            }
        );
        let rows = reopened.since(0, 10).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0], sample(1_700_000_000, kind::TRANSPORT_FAILURE));
    }

    #[test]
    fn since_filters_and_returns_newest_first() {
        let (_dir, store) = store();
        store
            .insert(&sample(1_700_000_000, kind::TRANSPORT_FAILURE))
            .unwrap();
        store
            .insert(&sample(1_700_000_100, kind::SCO_ORPHAN))
            .unwrap();
        store
            .insert(&sample(1_700_000_200, kind::PROFILE_CHANGE))
            .unwrap();

        let rows = store.since(1_700_000_050, 10).unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].kind, kind::PROFILE_CHANGE);
        assert_eq!(rows[1].kind, kind::SCO_ORPHAN);

        let limited = store.since(1_700_000_050, 1).unwrap();
        assert_eq!(limited.len(), 1);
        assert_eq!(limited[0].kind, kind::PROFILE_CHANGE);
    }

    #[test]
    fn a_cutoff_includes_the_boundary() {
        let (_dir, store) = store();
        store
            .insert(&sample(1_700_000_000, kind::BALANCE_DRIFT))
            .unwrap();
        assert_eq!(store.since(1_700_000_000, 10).unwrap().len(), 1);
        assert!(store.since(1_700_000_001, 10).unwrap().is_empty());
    }

    #[test]
    fn a_codec_update_replaces_only_the_codec() {
        let (_dir, store) = store();
        let mut incident = sample(1_700_000_000, kind::CODEC_CHANGE);
        incident.codec = Some("sbc".to_owned());
        incident.detail = Some("codec sbc -> aac".to_owned());
        let id = store.insert(&incident).unwrap();

        store.update_codec(id, "aac").unwrap();

        let rows = store.since(0, 10).unwrap();
        assert_eq!(rows[0].codec.as_deref(), Some("aac"));
        assert_eq!(rows[0].kind, kind::CODEC_CHANGE);
        assert_eq!(rows[0].detail.as_deref(), Some("codec sbc -> aac"));
    }

    #[test]
    fn a_codec_row_becomes_a_profile_row() {
        let (_dir, store) = store();
        let id = store
            .insert(&sample(1_700_000_000, kind::CODEC_CHANGE))
            .unwrap();

        store
            .promote_to_profile_change(
                id,
                Some("a2dp-sink-sbc"),
                Some("a2dp-sink-aac"),
                Some("aac"),
                Some("context"),
            )
            .unwrap();

        let rows = store.since(0, 10).unwrap();
        assert_eq!(rows[0].kind, kind::PROFILE_CHANGE);
        assert_eq!(rows[0].profile_before.as_deref(), Some("a2dp-sink-sbc"));
        assert_eq!(rows[0].profile_after.as_deref(), Some("a2dp-sink-aac"));
        assert_eq!(rows[0].codec.as_deref(), Some("aac"));
        assert_eq!(rows[0].journal.as_deref(), Some("context"));
    }

    #[test]
    fn a_partial_schema_is_repaired() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("incidents.db");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(SCHEMA_V1).unwrap();
        conn.execute(
            "INSERT INTO incidents (at_unix, kind) VALUES (?1, ?2)",
            params![1_700_000_000, kind::TRANSPORT_FAILURE],
        )
        .unwrap();
        drop(conn);

        let store = Store::open(&path).expect("repair the partial schema");
        assert_eq!(store.summary().unwrap().total, 1);

        let conn = Connection::open(&path).unwrap();
        let version: i64 = conn
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .unwrap();
        assert_eq!(version, SCHEMA_VERSION);
    }

    #[test]
    fn a_v1_store_upgrades_and_keeps_its_rows() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("incidents.db");
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(SCHEMA_V1).unwrap();
            conn.pragma_update(None, "user_version", 1).unwrap();
            // The live database has 16 rows. Keep the same count here, so the
            // migration is tested at the size it will meet.
            for at in 1..=16 {
                conn.execute(
                    "INSERT INTO incidents (at_unix, kind) VALUES (?1, 'transport-failure')",
                    params![at],
                )
                .unwrap();
            }
        }

        let store = Store::open(&path).expect("upgrade the store");
        assert_eq!(store.summary().unwrap().total, 16);
        assert!(store.load_pending().unwrap().is_empty());
        assert!(store.load_off_episodes().unwrap().is_empty());

        let conn = Connection::open(&path).unwrap();
        let version: i64 = conn
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .unwrap();
        assert_eq!(version, SCHEMA_VERSION);
    }

    #[test]
    fn an_open_off_episode_survives_a_reopen_with_its_levels() {
        let (dir, store) = store();
        let mut incident = sample(1_700_000_000, kind::PROFILE_CHANGE);
        incident.profile_after = Some("off".to_owned());
        let pending_id = store
            .save_pending(98, 1_700_000_002, false, &incident)
            .unwrap();
        let levels = r#"[{"node":74,"volumes":[0.19952,1.0],"map":["FL","FR"]}]"#;

        // The row keeps the transport time; the marker keeps the transition.
        let row_id = store
            .promote_off_pending(pending_id, 98, 1_700_000_002, &incident, Some(levels))
            .unwrap();
        assert!(store.load_pending().unwrap().is_empty());
        assert_eq!(
            store.load_off_episodes().unwrap(),
            vec![OffEpisodeRow {
                card_id: 98,
                row_id,
                start_unix: 1_700_000_002,
                levels: Some(levels.to_owned()),
            }]
        );
        drop(store);

        let reopened = Store::open(&dir.path().join("incidents.db")).unwrap();
        assert_eq!(
            reopened.load_off_episodes().unwrap(),
            vec![OffEpisodeRow {
                card_id: 98,
                row_id,
                start_unix: 1_700_000_002,
                levels: Some(levels.to_owned()),
            }]
        );

        reopened.drop_off_episode(98).unwrap();
        assert!(reopened.load_off_episodes().unwrap().is_empty());
        assert_eq!(reopened.load_off_levels(98).unwrap(), None);
    }

    #[test]
    fn off_levels_can_be_saved_before_the_marker() {
        let (_dir, store) = store();
        let levels = r#"[{"node":74,"volumes":[1.0,1.0],"map":["FL","FR"]}]"#;

        assert_eq!(store.load_off_levels(98).unwrap(), None);
        store.save_off_levels(98, Some(levels)).unwrap();
        assert_eq!(store.load_off_levels(98).unwrap().as_deref(), Some(levels));

        store.drop_off_levels(98).unwrap();
        assert_eq!(store.load_off_levels(98).unwrap(), None);
    }

    #[test]
    fn a_v3_open_off_episode_upgrades_with_the_row_time() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("incidents.db");
        let row_id = {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(SCHEMA_V1).unwrap();
            conn.execute_batch(SCHEMA_V2).unwrap();
            conn.execute_batch(SCHEMA_V3).unwrap();
            conn.pragma_update(None, "user_version", 3).unwrap();
            conn.execute(
                "INSERT INTO incidents (at_unix, kind, profile_after)
                 VALUES (?1, ?2, 'off')",
                params![1_700_000_005, kind::PROFILE_CHANGE],
            )
            .unwrap();
            let row_id = conn.last_insert_rowid();
            conn.execute(
                "INSERT INTO off_episodes (card_id, row_id) VALUES (98, ?1)",
                [row_id],
            )
            .unwrap();
            row_id
        };

        let store = Store::open(&path).expect("upgrade the v3 store");
        assert_eq!(
            store.load_off_episodes().unwrap(),
            vec![OffEpisodeRow {
                card_id: 98,
                row_id,
                start_unix: 1_700_000_005,
                levels: None,
            }],
            "a v3 marker has no off transition, so its row time is the fallback"
        );
        assert_eq!(store.since(0, 10).unwrap().len(), 1);
        drop(store);

        let conn = Connection::open(&path).unwrap();
        assert_eq!(user_version(&conn).unwrap(), SCHEMA_VERSION);
        let start: Option<i64> = conn
            .query_row("SELECT start_unix FROM off_episodes", [], |row| row.get(0))
            .unwrap();
        assert_eq!(start, None, "the old marker has no off transition");
        let levels_table: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master
                 WHERE type = 'table' AND name = 'off_episode_levels'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(levels_table, 1, "the v4 levels table must exist");
    }

    #[test]
    fn a_v3_store_gains_the_off_level_table_and_keeps_its_episode() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("incidents.db");
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(SCHEMA_V1).unwrap();
            conn.execute_batch(SCHEMA_V2).unwrap();
            conn.execute_batch(SCHEMA_V3).unwrap();
            conn.execute(
                "INSERT INTO incidents (at_unix, kind, profile_after)
                 VALUES (?1, 'profile-change', 'off')",
                params![1_700_000_000],
            )
            .unwrap();
            let row_id = conn.last_insert_rowid();
            conn.execute(
                "INSERT INTO off_episodes (card_id, row_id) VALUES (98, ?1)",
                params![row_id],
            )
            .unwrap();
            conn.pragma_update(None, "user_version", 3).unwrap();
        }

        let store = Store::open(&path).expect("upgrade the store");
        assert_eq!(
            store.load_off_episodes().unwrap(),
            vec![OffEpisodeRow {
                card_id: 98,
                row_id: 1,
                start_unix: 1_700_000_000,
                levels: None,
            }]
        );
        drop(store);

        let conn = Connection::open(&path).unwrap();
        let version: i64 = conn
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .unwrap();
        assert_eq!(version, SCHEMA_VERSION);
    }

    #[test]
    fn a_wrong_shape_off_episode_table_is_moved_aside() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("incidents.db");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(
            "CREATE TABLE off_episodes (id INTEGER PRIMARY KEY);
             INSERT INTO off_episodes (id) VALUES (7);
             PRAGMA user_version = 2;",
        )
        .unwrap();
        drop(conn);

        let store = Store::open(&path).expect("repair the off episode table");
        assert!(store.load_off_episodes().unwrap().is_empty());
        let id = store
            .insert(&sample(1_700_000_000, kind::TRANSPORT_FAILURE))
            .unwrap();
        assert!(id > 0);
        drop(store);

        let conn = Connection::open(&path).unwrap();
        let version: i64 = conn
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .unwrap();
        assert_eq!(version, SCHEMA_VERSION);
        let legacy: i64 = conn
            .query_row("SELECT id FROM off_episodes_legacy", [], |row| row.get(0))
            .expect("the old rows are still there");
        assert_eq!(legacy, 7);
    }

    #[test]
    fn a_wrong_shape_table_is_moved_aside() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("incidents.db");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(
            "CREATE TABLE incidents (id INTEGER PRIMARY KEY);
             INSERT INTO incidents (id) VALUES (7);
             PRAGMA user_version = 0;",
        )
        .unwrap();
        drop(conn);

        let store = Store::open(&path).expect("repair the wrong shape");
        assert_eq!(store.summary().unwrap().total, 0);
        let id = store
            .insert(&sample(1_700_000_000, kind::TRANSPORT_FAILURE))
            .unwrap();
        assert!(id > 0);
        assert_eq!(store.since(0, 10).unwrap().len(), 1);
        drop(store);

        let conn = Connection::open(&path).unwrap();
        let version: i64 = conn
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .unwrap();
        assert_eq!(version, SCHEMA_VERSION);
        let legacy: i64 = conn
            .query_row("SELECT id FROM incidents_legacy", [], |row| row.get(0))
            .expect("the old rows are still there");
        assert_eq!(legacy, 7);
    }

    #[test]
    fn a_wrong_shape_table_at_version_one_is_moved_aside() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("incidents.db");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(
            "CREATE TABLE incidents (id INTEGER PRIMARY KEY);
             PRAGMA user_version = 1;",
        )
        .unwrap();
        drop(conn);

        let store = Store::open(&path).expect("repair the wrong shape");
        assert_eq!(store.summary().unwrap().total, 0);
        store
            .insert(&sample(1_700_000_000, kind::TRANSPORT_FAILURE))
            .unwrap();
        drop(store);

        let conn = Connection::open(&path).unwrap();
        let legacy: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE name = 'incidents_legacy'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(legacy, 1);
    }

    #[test]
    fn an_old_index_does_not_block_the_repair() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("incidents.db");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(
            "CREATE TABLE incidents (id INTEGER PRIMARY KEY, at_unix INTEGER NOT NULL);
             CREATE INDEX incidents_at_unix ON incidents(at_unix);
             INSERT INTO incidents (at_unix) VALUES (1700000000);",
        )
        .unwrap();
        drop(conn);

        let store = Store::open(&path).expect("repair a table with an old index");
        assert_eq!(store.summary().unwrap().total, 0);
        store
            .insert(&sample(1_700_000_000, kind::TRANSPORT_FAILURE))
            .unwrap();
        drop(store);

        let conn = Connection::open(&path).unwrap();
        let index_on_new_table: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master
                 WHERE type = 'index' AND name = 'incidents_at_unix' AND tbl_name = 'incidents'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(index_on_new_table, 1);
        let legacy: i64 = conn
            .query_row("SELECT at_unix FROM incidents_legacy", [], |row| row.get(0))
            .unwrap();
        assert_eq!(legacy, 1_700_000_000);
    }

    #[test]
    fn an_existing_legacy_table_is_not_overwritten() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("incidents.db");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(
            "CREATE TABLE incidents (id INTEGER PRIMARY KEY);
             INSERT INTO incidents (id) VALUES (7);
             CREATE TABLE incidents_legacy (id INTEGER PRIMARY KEY);
             INSERT INTO incidents_legacy (id) VALUES (99);",
        )
        .unwrap();
        drop(conn);

        let store = Store::open(&path).expect("repair beside an existing legacy table");
        assert_eq!(store.summary().unwrap().total, 0);
        drop(store);

        let conn = Connection::open(&path).unwrap();
        let kept: i64 = conn
            .query_row("SELECT id FROM incidents_legacy", [], |row| row.get(0))
            .unwrap();
        assert_eq!(kept, 99);
        let moved: i64 = conn
            .query_row("SELECT id FROM incidents_legacy_2", [], |row| row.get(0))
            .expect("the wrong-shape rows moved to the next free name");
        assert_eq!(moved, 7);
    }

    #[test]
    fn a_wrong_shape_pending_table_is_moved_aside() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("incidents.db");
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(SCHEMA_V1).unwrap();
            conn.pragma_update(None, "user_version", SCHEMA_VERSION)
                .unwrap();
            conn.execute_batch(
                "INSERT INTO incidents (at_unix, kind) VALUES (5, 'balance-drift');
                 CREATE TABLE pending_incidents (id INTEGER PRIMARY KEY);
                 INSERT INTO pending_incidents (id) VALUES (7);",
            )
            .unwrap();
        }

        // The version 2 early return accepted this table, so the first pending
        // write failed on the missing `card_id` column.
        let store = Store::open(&path).expect("recover the wrong pending shape");
        assert_eq!(store.summary().unwrap().total, 1);

        let pending = sample(1_700_000_000, kind::TRANSPORT_FAILURE);
        let id = store
            .save_pending(98, 1_700_000_002, true, &pending)
            .expect("save a pending row into the repaired table");
        assert_eq!(
            store.load_pending().unwrap(),
            vec![PendingRow {
                id,
                card_id: 98,
                deadline: 1_700_000_002,
                from_journal: true,
                incident: pending.clone(),
            }]
        );
        store.promote_pending(id, &pending).unwrap();
        assert_eq!(store.since(0, 10).unwrap().len(), 2);
        drop(store);

        let conn = Connection::open(&path).unwrap();
        let kept: i64 = conn
            .query_row("SELECT id FROM pending_incidents_legacy", [], |row| {
                row.get(0)
            })
            .expect("the old pending rows are kept");
        assert_eq!(kept, 7);
        let version: i64 = conn
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .unwrap();
        assert_eq!(version, SCHEMA_VERSION);
    }

    #[test]
    fn a_pending_table_without_its_unique_key_is_moved_aside() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("incidents.db");
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(SCHEMA_V1).unwrap();
            conn.pragma_update(None, "user_version", SCHEMA_VERSION)
                .unwrap();
            conn.execute_batch(&format!(
                "CREATE TABLE pending_incidents ({PENDING_TABLE_COLUMNS});
                 INSERT INTO pending_incidents
                     (card_id, at_unix, kind, deadline, from_journal)
                 VALUES (7, 1700000000, 'transport-failure', 1700000002, 1);"
            ))
            .unwrap();
        }

        // Every column is right, but `save_pending` needs the unique key as its
        // `ON CONFLICT` target, and this table has no unique index.
        let store = Store::open(&path).expect("recover a pending table without its unique key");
        let pending = sample(1_700_000_000, kind::TRANSPORT_FAILURE);
        let first = store
            .save_pending(98, 1_700_000_002, true, &pending)
            .expect("save into the repaired table");
        let second = store
            .save_pending(98, 1_700_000_002, true, &pending)
            .expect("upsert in the repaired table");
        assert_eq!(first, second);
        assert_eq!(store.load_pending().unwrap().len(), 1);
        drop(store);

        let conn = Connection::open(&path).unwrap();
        let kept: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM pending_incidents_legacy WHERE card_id = 7",
                [],
                |row| row.get(0),
            )
            .expect("the old pending rows are kept");
        assert_eq!(kept, 1);
    }

    #[test]
    fn a_compatible_pending_table_is_not_moved_aside() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("incidents.db");
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(SCHEMA_V1).unwrap();
            conn.pragma_update(None, "user_version", SCHEMA_VERSION)
                .unwrap();
            conn.execute_batch(&format!(
                "CREATE TABLE pending_incidents ({PENDING_TABLE_COLUMNS});
                 CREATE UNIQUE INDEX pending_episode
                     ON pending_incidents(kind, at_unix, card_id);
                 INSERT INTO pending_incidents
                     (card_id, at_unix, kind, deadline, from_journal)
                 VALUES (7, 1700000000, 'transport-failure', 1700000002, 1);"
            ))
            .unwrap();
        }

        // A separate unique index in another column order still serves the
        // `ON CONFLICT(card_id, at_unix, kind)` target, so its rows stay live.
        let store = Store::open(&path).expect("accept a compatible pending table");
        let rows = store.load_pending().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].card_id, 7);

        let pending = sample(1_700_000_000, kind::TRANSPORT_FAILURE);
        let id = store
            .save_pending(7, 1_700_000_002, true, &pending)
            .expect("upsert into the compatible table");
        assert_eq!(id, rows[0].id);
        let rows = store.load_pending().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].deadline, 1_700_000_002);
        drop(store);

        let conn = Connection::open(&path).unwrap();
        let legacy: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master
                 WHERE name = 'pending_incidents_legacy'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(legacy, 0);
    }

    #[test]
    fn a_pending_row_survives_a_reopen_and_promotes() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("incidents.db");
        let pending = sample(1_700_000_000, kind::TRANSPORT_FAILURE);
        {
            let store = Store::open(&path).unwrap();
            let id = store
                .save_pending(98, 1_700_000_002, true, &pending)
                .unwrap();
            assert!(id > 0);
        }

        let store = Store::open(&path).unwrap();
        let rows = store.load_pending().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].card_id, 98);
        assert!(rows[0].from_journal);
        assert_eq!(rows[0].incident, pending);

        let id = store
            .promote_pending(rows[0].id, &rows[0].incident)
            .unwrap();
        assert!(id > 0);
        assert!(store.load_pending().unwrap().is_empty());
        assert_eq!(store.since(0, 10).unwrap(), vec![pending]);
    }

    #[test]
    fn saving_the_same_pending_line_twice_updates_one_row() {
        let (_dir, store) = store();
        let pending = sample(1_700_000_000, kind::TRANSPORT_FAILURE);

        let first = store
            .save_pending(98, 1_700_000_002, true, &pending)
            .unwrap();
        let second = store
            .save_pending(98, 1_700_000_002, true, &pending)
            .unwrap();

        assert_eq!(first, second);
        assert_eq!(store.load_pending().unwrap().len(), 1);
    }

    #[test]
    fn two_first_opens_succeed() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = std::sync::Arc::new(dir.path().join("incidents.db"));
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));

        let handles: Vec<_> = (0..2)
            .map(|_| {
                let path = path.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    Store::open(&path).map(|_| ())
                })
            })
            .collect();

        for handle in handles {
            handle.join().expect("join").expect("open the store");
        }
    }

    #[test]
    fn journal_lines_append_to_an_existing_row() {
        let (_dir, store) = store();
        let mut incident = sample(1_700_000_000, kind::PROFILE_CHANGE);
        incident.journal = None;
        let id = store.insert(&incident).unwrap();

        store.append_journal(id, "first line").unwrap();
        store.append_journal(id, "second line").unwrap();

        let rows = store.since(0, 10).unwrap();
        assert_eq!(rows[0].journal.as_deref(), Some("first line\nsecond line"));
    }
}
