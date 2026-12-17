//! A tour of `dsql`: a notes table, written and read the way an
//! application would. Run: `cargo run -p dsql --example tour`.

use error::Wrap as _;
use std::{fmt, str::FromStr};

use decimal::Decimal;
use diesel::sql_types::{BigInt, Text};
use dsql::{Conn, Cursor, Json, Keyed, Page, Paged as _, begin, prelude::*, read};

#[allow(missing_docs, reason = "diesel's generated schema")]
mod schema {
    diesel::table! {
        note (id) {
            id -> Text,
            body -> Text,
            tags -> Text,
            at -> BigInt,
            price -> Nullable<dsql::sql_types::Amount>,
        }
    }
}
use schema::note;

/// An id stored as text on every backend: `Display` out, `FromStr` in.
#[derive(
    Clone, Debug, PartialEq, Eq, diesel::expression::AsExpression, diesel::deserialize::FromSqlRow,
)]
#[diesel(sql_type = Text)]
struct NoteId(String);
dsql::text!(NoteId);

impl fmt::Display for NoteId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// An id is a cursor as it is.
impl Cursor for NoteId {
    fn encode(&self) -> String {
        self.0.clone()
    }

    fn decode(text: &str) -> Option<Self> {
        Some(Self(text.to_owned()))
    }
}

impl FromStr for NoteId {
    type Err = std::convert::Infallible;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        Ok(Self(text.to_owned()))
    }
}

/// A row: its tags a JSON list, its price exact (`decimal::Decimal`, no
/// `String` in between).
#[derive(Debug, Queryable, Selectable, Insertable)]
#[diesel(table_name = note)]
struct Note {
    id: NoteId,
    body: String,
    tags: Json<Vec<String>>,
    at: i64,
    price: Option<Decimal>,
}

impl Note {
    fn new(id: &str, body: &str, tags: &[&str], at: i64) -> Self {
        Self {
            id: NoteId(id.into()),
            body: body.into(),
            tags: Json(tags.iter().map(|tag| (*tag).to_owned()).collect()),
            at,
            price: None,
        }
    }

    fn priced(mut self, price: &str) -> Self {
        self.price = Some(price.parse().expect("a decimal"));
        self
    }
}

/// Its place in the list: `(at, id)`.
impl Keyed for Note {
    type Key = (i64, NoteId);

    fn key(&self) -> Self::Key {
        (self.at, self.id.clone())
    }
}

/// Every price added exactly: `SUM_DECIMAL`, never SQL's float `SUM`.
async fn total_price(conn: &mut Conn) -> QueryResult<Decimal> {
    note::table
        .select(dsql::sum_decimal(note::price))
        .get_result(conn)
        .await
}

// --- The model: each function takes a connection, pooled or in a transaction.

/// Inserts `notes` in one transaction, or in the caller's: all rows in one
/// go (`insert_all`), never a loop of single inserts.
async fn insert(conn: &mut Conn, notes: Vec<Note>) -> error::Result<()> {
    begin(conn, async |tx| {
        note::table.insert_all(tx, notes).await?;
        Ok(())
    })
    .await
}

/// One note.
async fn find(conn: &mut Conn, id: &NoteId) -> QueryResult<Option<Note>> {
    note::table
        .find(id)
        .select(Note::as_select())
        .first(conn)
        .await
        .optional()
}

/// At most `page.limit` notes after `page.after`, by `(at, id)`.
async fn find_page(conn: &mut Conn, page: Page<(i64, NoteId)>) -> QueryResult<Vec<Note>> {
    let mut query = note::table
        .select(Note::as_select())
        .order((note::at, note::id))
        .limit(page.limit)
        .into_boxed();
    if let Some((at, id)) = page.after {
        query = query.filter(dsql::after((note::at, note::id), (at, id)));
    }
    query.load(conn).await
}

#[derive(QueryableByName)]
struct Count {
    #[diesel(sql_type = BigInt)]
    count: i64,
}

// Raw SQL differs per backend: the same function twice, one built.
dsql::sqlite! {
    /// Notes with `tag`, by SQLite's JSON functions.
    async fn count_tagged(conn: &mut Conn, tag: &str) -> QueryResult<i64> {
        let sql = "SELECT COUNT(*) AS count FROM note, json_each(note.tags) WHERE json_each.value = ?1";
        let found: Count = diesel::sql_query(sql).bind::<Text, _>(tag).get_result(conn).await?;
        Ok(found.count)
    }
}
dsql::pg! {
    /// Notes with `tag`, by Postgres' JSON operators.
    async fn count_tagged(conn: &mut Conn, tag: &str) -> QueryResult<i64> {
        let sql = "SELECT COUNT(*) AS count FROM note WHERE note.tags::jsonb ? $1";
        let found: Count = diesel::sql_query(sql).bind::<Text, _>(tag).get_result(conn).await?;
        Ok(found.count)
    }
}

#[tokio::main]
async fn main() -> error::Result<()> {
    let path = std::env::temp_dir().join(format!("dsql-tour-{}.db", std::process::id()));
    #[allow(unused_mut, reason = "set only on SQLite")]
    let mut config = dsql::Config::new(
        format!("sqlite://{}", path.display())
            .parse()
            .expect("a URL"),
    );
    dsql::sqlite! {
        // The application's own setup on each SQLite connection: a pragma
        // here; SQL functions written in Rust go the same way.
        config.on_connect = Some(std::sync::Arc::new(|raw| {
            diesel::connection::SimpleConnection::batch_execute(raw, "PRAGMA synchronous = FULL")
        }));
    }
    let pool = dsql::Pool::open(config)?;
    let mut conn = pool.conn().await?;

    // A schema per backend: amounts are TEXT on SQLite, NUMERIC on Postgres
    // (whose schema also runs `dsql::PG_SUM_DECIMAL`).
    dsql::batch(
        &mut conn,
        dsql::choose!(
            [sqlite] => "CREATE TABLE note (id TEXT PRIMARY KEY, body TEXT NOT NULL, tags TEXT NOT NULL, at BIGINT NOT NULL, price TEXT)",
            [pg] => "CREATE TABLE note (id TEXT PRIMARY KEY, body TEXT NOT NULL, tags TEXT NOT NULL, at BIGINT NOT NULL, price NUMERIC)",
        ),
    )
    .await?;

    // 1. Standalone: `insert` opens its own transaction.
    insert(
        &mut conn,
        vec![
            Note::new("a", "first", &["red"], 1).priced("0.1"),
            Note::new("b", "second", &["red", "blue"], 2).priced("0.2"),
        ],
    )
    .await?;

    // 2. Nested: `insert` inside `begin` joins it; one commit for both.
    begin(&mut conn, async |tx| {
        insert(tx, vec![Note::new("c", "third", &["blue"], 3)]).await?;
        insert(tx, vec![Note::new("d", "fourth", &[], 4)]).await?;
        Ok::<_, error::Error>(())
    })
    .await?;

    // 3. An error rolls everything back, the nested insert too.
    let failed: error::Result<()> = begin(&mut conn, async |tx| {
        insert(tx, vec![Note::new("z", "never kept", &[], 9)]).await?;
        Err(error::Error::aborted("changed my mind"))
    })
    .await;
    assert!(failed.is_err());
    assert!(
        find(&mut conn, &NoteId("z".into())).await?.is_none(),
        "rolled back"
    );

    // 4. One snapshot over several reads.
    let (a, c) = read(&mut conn, async |tx| {
        let a = find(tx, &NoteId("a".into())).await?;
        let c = find(tx, &NoteId("c".into())).await?;
        QueryResult::Ok((a, c))
    })
    .await?;
    println!(
        "read: {:?} and {:?}",
        a.map(|note| note.body),
        c.map(|note| note.tags.0)
    );

    // 5. Keyset pages of 2, as an API pages: a cursor out, the same key back.
    let mut cursor: Option<String> = None;
    loop {
        let page = Page::parse(cursor.as_deref(), Some(2))?;
        let notes = find_page(&mut conn, page).await?;
        println!(
            "page {cursor:?}: {:?}",
            notes.iter().map(|note| &note.id.0).collect::<Vec<_>>()
        );
        cursor = notes.cursor(2);
        if cursor.is_none() {
            break;
        }
    }

    // 6. The backend's own SQL, behind one name.
    println!("tagged blue: {}", count_tagged(&mut conn, "blue").await?);

    // 7. Exact amounts: 0.1 + 0.2 is 0.3, not 0.30000000000000004.
    // A connection borrowed for one call, a plain async fn passed as it is.
    let total = dsql::with_conn(&pool, total_price).await?;
    println!("total price: {total}");
    assert_eq!(total, "0.3".parse::<Decimal>()?);

    // 8. A transaction moves across tasks: the futures are `Send`.
    let pool2 = pool.clone();
    tokio::spawn(async move {
        let mut conn = pool2.conn().await?;
        insert(&mut conn, vec![Note::new("e", "from a task", &[], 5)]).await
    })
    .await
    .wrap(error::Kind::Internal)??;
    assert!(find(&mut conn, &NoteId("e".into())).await?.is_some());

    drop(conn);
    for file in [
        path.clone(),
        path.with_extension("db-wal"),
        path.with_extension("db-shm"),
    ] {
        let _ = std::fs::remove_file(file);
    }
    println!("done");
    Ok(())
}
