use std::collections::HashMap;

use rusqlite::{params, Connection, OptionalExtension};

// Persistence is opt-in via --sql=<file>; nothing in here runs otherwise.
//
// Idempotency comes from normalising around Slack's own identifiers rather than
// from any bookkeeping of our own: a message is uniquely (channel_id, ts), a
// thread is uniquely (channel_id, thread_ts), and users and channels are keyed
// by their Slack id. Every write is an upsert on one of those keys, so running
// overlapping backfills — or restarting the live stream — rewrites the same
// rows instead of appending duplicates.
pub struct Store {
    conn: Connection,
}

// One channel as we want it recorded. DMs get a row here too, with kind 'dm',
// so a message can always reference exactly one channel and queries don't need
// a separate special case for direct messages.
pub struct ChannelRow {
    pub id: String,
    pub name: String,
    pub kind: &'static str,
    // The other end of a DM, as Slack names it in conversations.list.
    pub user_id: Option<String>,
}

// A message about to be written. `text` is stored exactly as Slack sent it —
// <@U123> references, :emoji: shortcodes and HTML entities all intact. Rendering
// is a lossy view of that: resolving references discards where they were, so a
// resolved column could not reproduce the terminal output, while the raw one
// can. Resolved names remain available by joining users through mentions.
pub struct StoredMessage<'a> {
    pub channel_id: &'a str,
    pub ts: &'a str,
    pub user_id: Option<&'a str>,
    pub text: &'a str,
    // A short label for what the message is — an upload, a call, a link — for
    // the cases where Slack leaves `text` empty and puts the substance
    // elsewhere. Stored because it is derived from fields the database doesn't
    // keep (`files`, `room`, `attachments`), so a replay could not rebuild it.
    pub note: Option<&'a str>,
    pub thread_ts: Option<&'a str>,
    pub thread_tag: Option<&'a str>,
    pub mentions: Vec<String>,
}

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS users (
    id   TEXT PRIMARY KEY,
    name TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS channels (
    id      TEXT PRIMARY KEY,
    name    TEXT NOT NULL,
    kind    TEXT NOT NULL,      -- 'channel' | 'dm' | 'group' | 'unknown'
    -- The person on the other end of a DM, where it is known. Slack renames a
    -- deleted account to deactivateduser121366 in both users.name and the
    -- channel name, and once that has happened the real name is gone from the
    -- API for good. Working it out from the messages is possible; having to
    -- write it down twice, and watching the next sync undo it, is not. So the
    -- name is corrected once in users.name, and a channel points at the user
    -- rather than repeating the name.
    user_id TEXT REFERENCES users(id)
);

CREATE TABLE IF NOT EXISTS threads (
    id         INTEGER PRIMARY KEY,
    channel_id TEXT NOT NULL REFERENCES channels(id),
    thread_ts  TEXT NOT NULL,   -- Slack's own thread key: the parent's ts
    tag        TEXT NOT NULL,   -- the short id shown in the terminal
    UNIQUE (channel_id, thread_ts)
);

CREATE TABLE IF NOT EXISTS messages (
    id         INTEGER PRIMARY KEY,
    channel_id TEXT    NOT NULL REFERENCES channels(id),
    ts         TEXT    NOT NULL,
    ts_epoch   REAL    NOT NULL, -- ts as a number, for range queries
    user_id    TEXT             REFERENCES users(id),
    thread_id  INTEGER          REFERENCES threads(id),
    text       TEXT    NOT NULL, -- exactly as Slack sent it
    note       TEXT,               -- what the message is, when the text alone doesn't say
    UNIQUE (channel_id, ts)
);

-- Workspace-level facts needed to build links, fetched once per database:
-- the team id for slack:// deep links and the domain for web permalinks.
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS mentions (
    message_id INTEGER NOT NULL REFERENCES messages(id) ON DELETE CASCADE,
    user_id    TEXT    NOT NULL REFERENCES users(id),
    PRIMARY KEY (message_id, user_id)
);

CREATE INDEX IF NOT EXISTS idx_messages_ts     ON messages (ts_epoch);
CREATE INDEX IF NOT EXISTS idx_messages_thread ON messages (thread_id);
CREATE INDEX IF NOT EXISTS idx_messages_user   ON messages (user_id);
CREATE INDEX IF NOT EXISTS idx_mentions_user   ON mentions (user_id);
";

impl Store {
    pub fn open(path: &str) -> rusqlite::Result<Self> {
        let conn = Connection::open(path)?;
        // journal_mode is set explicitly rather than left alone: the mode is
        // stored in the database file, so a file previously opened in WAL would
        // otherwise stay WAL. DELETE keeps the database a single file, with no
        // -wal/-shm sidecars to copy around, and leaves synchronous at its
        // default FULL — in rollback-journal mode anything less risks a corrupt
        // file on power loss, unlike under WAL.
        conn.execute_batch("PRAGMA journal_mode = DELETE; PRAGMA foreign_keys = ON;")?;
        conn.execute_batch(SCHEMA)?;
        // CREATE TABLE IF NOT EXISTS leaves an existing table alone, so a
        // database written before `note` needs the column added rather than
        // rebuilt. Older rows keep NULL, which renders as it always did.
        let has_note = conn
            .prepare("SELECT 1 FROM pragma_table_info('messages') WHERE name = 'note'")?
            .exists([])?;
        if !has_note {
            conn.execute_batch("ALTER TABLE messages ADD COLUMN note TEXT")?;
        }

        let has_user_id = conn
            .prepare("SELECT 1 FROM pragma_table_info('channels') WHERE name = 'user_id'")?
            .exists([])?;
        if !has_user_id {
            conn.execute_batch("ALTER TABLE channels ADD COLUMN user_id TEXT REFERENCES users(id)")?;
            // The DMs already recorded, linked by name, once, here: a DM's name
            // is "DM: " plus the user's name *at the time Slack was asked*, so
            // the two only correspond until someone corrects a name by hand.
            // Linking at this moment captures the correspondence while it
            // still holds. From then on sync_channels links by the id Slack
            // gives, which also covers a database created with the column.
            //
            // Only where exactly one user matches. Names repeat — this
            // workspace has two "BCRT Daily" and two "Dipto Bormon" — and
            // attributing a DM to the wrong person is worse than leaving it
            // unlinked.
            conn.execute_batch(
                "UPDATE channels SET user_id = (
                     SELECT u.id FROM users u WHERE 'DM: ' || u.name = channels.name
                 )
                 WHERE user_id IS NULL
                   AND (SELECT COUNT(*) FROM users u WHERE 'DM: ' || u.name = channels.name) = 1",
            )?;
        }
        Ok(Self { conn })
    }

    // Called once at startup with everything conversations.list/users.list
    // resolved, so later messages can reference real names instead of ids.
    pub fn sync_users(&self, users: &HashMap<String, String>) -> rusqlite::Result<()> {
        let tx = self.conn.unchecked_transaction()?;
        {
            // DO NOTHING, not DO UPDATE: a name already written down stays.
            // That is what makes a hand-corrected name survive the next sync —
            // and it is the whole point, because for a deleted account Slack
            // has nothing better to offer than "deactivateduser121366".
            //
            // The cost is that a genuine rename in Slack no longer reaches an
            // existing row. For an archive of who said what, an old name is a
            // smaller problem than a correction that keeps being undone.
            let mut stmt = tx.prepare(
                "INSERT INTO users (id, name) VALUES (?1, ?2)
                 ON CONFLICT(id) DO NOTHING",
            )?;
            for (id, name) in users {
                stmt.execute(params![id, name])?;
            }
        }
        tx.commit()
    }

    pub fn sync_channels(&self, rows: &[ChannelRow]) -> rusqlite::Result<()> {
        let tx = self.conn.unchecked_transaction()?;
        {
            // name and kind still follow Slack. user_id is only filled in
            // where it is missing, so a link set earlier or by hand is never
            // undone; a linked channel is shown by its user's name anyway,
            // which makes whatever Slack calls it moot. The id Slack gives is
            // exact, unlike a match by name, but only a user with a name can
            // be linked: a bot's DM partner may have no row, and ensure_user
            // leaves a placeholder named by its id, which would otherwise
            // replace the name Slack gives the DM.
            let mut stmt = tx.prepare(
                "INSERT INTO channels (id, name, kind, user_id)
                 VALUES (?1, ?2, ?3, (SELECT id FROM users WHERE id = ?4 AND name <> id))
                 ON CONFLICT(id) DO UPDATE SET name = excluded.name, kind = excluded.kind,
                     user_id = COALESCE(channels.user_id, excluded.user_id)",
            )?;
            for r in rows {
                stmt.execute(params![r.id, r.name, r.kind, r.user_id])?;
            }
        }
        tx.commit()
    }

    // Consumes the store so it can't be used afterwards. rusqlite hands the
    // connection back on failure; only the error is of interest here.
    pub fn close(self) -> rusqlite::Result<()> {
        self.conn.close().map_err(|(_, e)| e)
    }

    pub fn get_meta(&self, key: &str) -> rusqlite::Result<Option<String>> {
        self.conn
            .query_row("SELECT value FROM meta WHERE key = ?1", params![key], |r| r.get(0))
            .optional()
    }

    pub fn set_meta(&self, key: &str, value: &str) -> rusqlite::Result<()> {
        self.conn.execute(
            "INSERT INTO meta (key, value) VALUES (?1, ?2)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![key, value],
        )?;
        Ok(())
    }

    // Returns the row id, which the caller prints as the first column so a
    // selected line can be turned back into a link.
    pub fn save_message(&self, m: &StoredMessage) -> rusqlite::Result<i64> {
        let tx = self.conn.unchecked_transaction()?;
        let id = insert_message(&tx, m)?;
        tx.commit()?;
        Ok(id)
    }

    // Backfill inserts the whole window at once; a single commit for the batch
    // rather than one per message is the difference between seconds and minutes.
    // Ids come back in the same order as `msgs`.
    pub fn save_batch(&self, msgs: &[StoredMessage]) -> rusqlite::Result<Vec<i64>> {
        let tx = self.conn.unchecked_transaction()?;
        let mut ids = Vec::with_capacity(msgs.len());
        for m in msgs {
            ids.push(insert_message(&tx, m)?);
        }
        tx.commit()?;
        Ok(ids)
    }

    // The three loaders below feed the offline mode, which renders straight from
    // the database and never talks to Slack. They deliberately return the same
    // shapes the live path builds from the API — id-to-name maps and raw text —
    // so the renderer can be driven identically from either source.
    pub fn load_users(&self) -> rusqlite::Result<HashMap<String, String>> {
        let mut stmt = self.conn.prepare("SELECT id, name FROM users")?;
        let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
        rows.collect()
    }

    // The name to show for each channel. A channel linked to a user is named
    // after that user, so correcting users.name fixes the DM listing too — one
    // edit, both places.
    pub fn load_channels(&self) -> rusqlite::Result<HashMap<String, String>> {
        let mut stmt = self.conn.prepare(
            "SELECT c.id, CASE WHEN u.id IS NULL THEN c.name ELSE 'DM: ' || u.name END
               FROM channels c LEFT JOIN users u ON u.id = c.user_id",
        )?;
        let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
        rows.collect()
    }

    pub fn load_messages(&self) -> rusqlite::Result<Vec<LocalMessage>> {
        let mut stmt = self.conn.prepare(&format!("{MESSAGE_SELECT} {CHRONOLOGICAL}"))?;
        let rows = stmt.query_map([], local_message)?;
        rows.collect()
    }

    // The far end of what's recorded — how far back the archive reaches, which
    // is what tells you where the next --before window should start.
    pub fn oldest_message(&self) -> rusqlite::Result<Option<LocalMessage>> {
        self.conn
            .query_row(&format!("{MESSAGE_SELECT} {CHRONOLOGICAL} LIMIT 1"), [], local_message)
            .optional()
    }

    // A reaction isn't a message and has no row of its own, so its line borrows
    // the id of the message it was left on: selecting it then leads to that
    // message. None when the target isn't in the database.
    pub fn message_id_by_ts(&self, channel_id: &str, ts: &str) -> rusqlite::Result<Option<i64>> {
        self.conn
            .query_row(
                "SELECT id FROM messages WHERE channel_id = ?1 AND ts = ?2",
                params![channel_id, ts],
                |r| r.get(0),
            )
            .optional()
    }

    // Looks up the one message a link is being built for. Returns None when the
    // id doesn't exist, which the caller reports rather than treating as empty.
    pub fn message_by_id(&self, id: i64) -> rusqlite::Result<Option<MessageRef>> {
        self.conn
            .query_row(
                "SELECT m.channel_id, m.ts, t.thread_ts
                 FROM messages m
                 LEFT JOIN threads t ON t.id = m.thread_id
                 WHERE m.id = ?1",
                params![id],
                |r| {
                    Ok(MessageRef {
                        channel_id: r.get(0)?,
                        ts: r.get(1)?,
                        thread_ts: r.get(2)?,
                    })
                },
            )
            .optional()
    }
}

// Shared by every read of the message table, so the two callers can't drift
// apart on which columns they expect.
const MESSAGE_SELECT: &str = "SELECT m.id, m.ts, m.channel_id, m.user_id, m.text, m.note, t.thread_ts
     FROM messages m
     LEFT JOIN threads t ON t.id = m.thread_id";

// ts_epoch is chronological across every channel — the order the messages
// happened in, not the order they were written. A backfill inserts an older
// window after newer live messages already exist, so insertion order would be
// wrong. ts breaks ties so the output is stable between runs.
const CHRONOLOGICAL: &str = "ORDER BY m.ts_epoch, m.ts";

fn local_message(r: &rusqlite::Row) -> rusqlite::Result<LocalMessage> {
    Ok(LocalMessage {
        id: r.get(0)?,
        ts: r.get(1)?,
        channel_id: r.get(2)?,
        user_id: r.get(3)?,
        text: r.get(4)?,
        note: r.get(5)?,
        thread_ts: r.get(6)?,
    })
}

// Just enough of a message to address it: which conversation, which timestamp,
// and the thread it belongs to if any.
pub struct MessageRef {
    pub channel_id: String,
    pub ts: String,
    pub thread_ts: Option<String>,
}

// One stored message, read back for rendering.
pub struct LocalMessage {
    pub id: i64,
    pub ts: String,
    pub channel_id: String,
    pub user_id: Option<String>,
    pub text: String,
    pub note: Option<String>,
    pub thread_ts: Option<String>,
}

fn insert_message(conn: &Connection, m: &StoredMessage) -> rusqlite::Result<i64> {
    // A message can name a channel or user that wasn't in the startup listing —
    // a channel created since, or an id we couldn't resolve. A placeholder row
    // keeps the foreign keys satisfied instead of dropping the message.
    conn.execute(
        "INSERT INTO channels (id, name, kind) VALUES (?1, ?1, 'unknown') ON CONFLICT(id) DO NOTHING",
        params![m.channel_id],
    )?;
    if let Some(u) = m.user_id {
        ensure_user(conn, u)?;
    }

    let thread_id: Option<i64> = match (m.thread_ts, m.thread_tag) {
        (Some(ts), Some(tag)) => Some(conn.query_row(
            "INSERT INTO threads (channel_id, thread_ts, tag) VALUES (?1, ?2, ?3)
             ON CONFLICT(channel_id, thread_ts) DO UPDATE SET tag = excluded.tag
             RETURNING id",
            params![m.channel_id, ts, tag],
            |row| row.get(0),
        )?),
        _ => None,
    };

    // Slack messages can be edited, and a backfill can re-see a message it
    // already stored, so conflicts update the mutable columns rather than being
    // ignored — and RETURNING hands back the row id either way.
    let message_id: i64 = conn.query_row(
        "INSERT INTO messages (channel_id, ts, ts_epoch, user_id, thread_id, text, note)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
         ON CONFLICT(channel_id, ts) DO UPDATE SET
             ts_epoch  = excluded.ts_epoch,
             user_id   = excluded.user_id,
             thread_id = excluded.thread_id,
             text      = excluded.text,
             note      = excluded.note
         RETURNING id",
        params![
            m.channel_id,
            m.ts,
            m.ts.parse::<f64>().unwrap_or(0.0),
            m.user_id,
            thread_id,
            m.text,
            m.note
        ],
        |row| row.get(0),
    )?;

    // An edit can add or remove mentions, so the set is replaced wholesale
    // rather than accumulated.
    conn.execute("DELETE FROM mentions WHERE message_id = ?1", params![message_id])?;
    for user_id in &m.mentions {
        ensure_user(conn, user_id)?;
        conn.execute(
            "INSERT INTO mentions (message_id, user_id) VALUES (?1, ?2) ON CONFLICT DO NOTHING",
            params![message_id, user_id],
        )?;
    }
    Ok(message_id)
}

// Names come from sync_users; this only guarantees the row exists, so it must
// not clobber a real name with an id.
fn ensure_user(conn: &Connection, id: &str) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO users (id, name) VALUES (?1, ?1) ON CONFLICT(id) DO NOTHING",
        params![id],
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dm(id: &str, name: &str, user: Option<&str>) -> ChannelRow {
        ChannelRow { id: id.into(), name: name.into(), kind: "dm", user_id: user.map(str::to_string) }
    }

    fn user_id(store: &Store, channel: &str) -> Option<String> {
        store.conn.query_row("SELECT user_id FROM channels WHERE id = ?1", [channel], |r| r.get(0)).unwrap()
    }

    #[test]
    fn a_new_database_links_each_dm_so_a_corrected_name_reaches_it() {
        let store = Store::open(":memory:").unwrap();
        store.sync_users(&HashMap::from([("U1".to_string(), "deactivateduser1".to_string())])).unwrap();
        store.sync_channels(&[dm("D1", "DM: deactivateduser1", Some("U1"))]).unwrap();
        store.conn.execute("UPDATE users SET name = 'Erika Mustermann' WHERE id = 'U1'", []).unwrap();
        assert_eq!(store.load_channels().unwrap()["D1"], "DM: Erika Mustermann");
    }

    #[test]
    fn a_link_already_there_is_kept() {
        let store = Store::open(":memory:").unwrap();
        let users = HashMap::from([("U1".to_string(), "Ada".to_string()), ("U2".to_string(), "Grace".to_string())]);
        store.sync_users(&users).unwrap();
        store.sync_channels(&[dm("D1", "DM: Ada", None)]).unwrap();
        store.conn.execute("UPDATE channels SET user_id = 'U2' WHERE id = 'D1'", []).unwrap();
        store.sync_channels(&[dm("D1", "DM: Ada", Some("U1"))]).unwrap();
        assert_eq!(user_id(&store, "D1").as_deref(), Some("U2"));
    }

    #[test]
    fn a_dm_partner_without_a_user_row_stays_unlinked() {
        let store = Store::open(":memory:").unwrap();
        store.sync_channels(&[dm("D1", "DM: USLACKBOT", Some("USLACKBOT"))]).unwrap();
        assert_eq!(user_id(&store, "D1"), None);
        assert_eq!(store.load_channels().unwrap()["D1"], "DM: USLACKBOT");
        store.sync_users(&HashMap::from([("USLACKBOT".to_string(), "Slackbot".to_string())])).unwrap();
        store.sync_channels(&[dm("D1", "DM: Slackbot", Some("USLACKBOT"))]).unwrap();
        assert_eq!(user_id(&store, "D1").as_deref(), Some("USLACKBOT"));
    }

    #[test]
    fn a_placeholder_named_by_its_id_is_linked_only_once_it_has_a_name() {
        let store = Store::open(":memory:").unwrap();
        ensure_user(&store.conn, "U1").unwrap();
        store.sync_users(&HashMap::from([("U1".to_string(), "Ada".to_string())])).unwrap();
        store.sync_channels(&[dm("D1", "DM: Ada", Some("U1"))]).unwrap();
        assert_eq!(user_id(&store, "D1"), None);
        assert_eq!(store.load_channels().unwrap()["D1"], "DM: Ada");
        store.conn.execute("UPDATE users SET name = 'Ada Lovelace' WHERE id = 'U1'", []).unwrap();
        store.sync_channels(&[dm("D1", "DM: Ada", Some("U1"))]).unwrap();
        assert_eq!(store.load_channels().unwrap()["D1"], "DM: Ada Lovelace");
    }
}
