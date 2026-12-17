//! Temp databases: a migrated one alone ([`fresh`]) or with the scripted
//! network's rows ([`seeded`]). On SQLite a file in a temporary directory; on
//! Postgres a schema named after that directory, in the disposable database
//! `HASHINBOX_TEST_DATABASE_URL` names: its user may create schemas (they are
//! left behind), and it lends each running test a pool's connections (16
//! tests at once want `max_connections` above the default 100).

use dsql::prelude::SimpleAsyncConnection as _;

use crate::{db::Db, usecase::sdk::Stores};

dsql::sqlite! {
    /// A new directory, for a database's file.
    async fn directory() -> tempfile::TempDir {
        tempfile::tempdir().expect("a temporary directory")
    }

    /// The URL of `directory`'s database: its file.
    pub(crate) fn url(directory: &tempfile::TempDir) -> dsql::Url {
        let url = format!("sqlite://{}/test.db", directory.path().display());
        url.parse().expect("a URL")
    }
}

dsql::sqlite! {
    /// `sql` with its blob literals (`x'0a'`) as the backend writes them.
    pub(crate) fn blobs(sql: &str) -> String {
        sql.to_owned()
    }
}

dsql::pg! {
    /// `sql` with its blob literals (`x'0a'`) as the backend writes them:
    /// `'\x0a'`.
    pub(crate) fn blobs(sql: &str) -> String {
        let mut written = String::with_capacity(sql.len());
        let mut rest = sql;
        while let Some(at) = rest.find("x'") {
            let (before, literal) = rest.split_at(at);
            let hex = &literal[2..];
            let end = hex.find('\'').filter(|&end| {
                hex[..end].bytes().all(|digit| digit.is_ascii_hexdigit())
                    && !before.ends_with(|last: char| last.is_ascii_alphanumeric())
            });
            written.push_str(before);
            match end {
                Some(end) => {
                    written.push_str("'\\x");
                    written.push_str(&hex[..=end]);
                    rest = &hex[end + 1..];
                }
                None => {
                    written.push_str("x'");
                    rest = hex;
                }
            }
        }
        written + rest
    }

    /// The test database.
    fn database() -> dsql::Url {
        let url = std::env::var("HASHINBOX_TEST_DATABASE_URL")
            .expect("HASHINBOX_TEST_DATABASE_URL names a disposable Postgres database");
        url.parse().expect("a URL")
    }

    /// The schema of `directory`'s database: the directory's name.
    fn schema(directory: &tempfile::TempDir) -> &str {
        let name = directory.path().file_name().expect("a directory name");
        name.to_str().expect("an ASCII directory name")
    }

    /// A new directory, and the empty schema named after it.
    async fn directory() -> tempfile::TempDir {
        let directory = tempfile::Builder::new()
            .prefix("hashinbox_")
            .tempdir()
            .expect("a temporary directory");
        let pool = dsql::Pool::open(dsql::Config::new(database())).expect("the test database");
        let mut conn = pool.conn().await.expect("a connection");
        conn.batch_execute(&format!("CREATE SCHEMA \"{}\"", schema(&directory)))
            .await
            .expect("the schema is created");
        directory
    }

    /// The URL of `directory`'s database: the test database, through its
    /// schema.
    pub(crate) fn url(directory: &tempfile::TempDir) -> dsql::Url {
        let mut url = database();
        let options = format!("options=-c%20search_path%3D%22{}%22", schema(directory));
        let query = url.query().map(|query| format!("{query}&{options}"));
        url.set_query(Some(&query.unwrap_or(options)));
        url
    }
}

/// A new database with the schema applied, and its directory.
pub(crate) async fn fresh() -> (Db, tempfile::TempDir) {
    let directory = directory().await;
    let db = Db::open(url(&directory))
        .await
        .expect("the database is created");
    (db, directory)
}

/// [`fresh`], with the scripted network: its `network` and native
/// `network_asset` rows (no `network_index` row: no tip known yet); and
/// the stores on it.
pub(crate) async fn seeded() -> (Stores, Db, tempfile::TempDir) {
    let (db, directory) = fresh().await;
    let mut conn = db.conn().await.expect("a connection");
    dsql::begin(&mut conn, async |tx| {
        tx.batch_execute(
            "
            INSERT INTO network (chain, network, testnet, enabled, block_time_ms, confirmations)
            VALUES ('bitcoin', 'regtest', TRUE, TRUE, 600000, 0);
            INSERT INTO network_asset (chain, network, asset, kind, ticker, decimals)
            VALUES ('bitcoin', 'regtest', 'native', 'native', 'BTC', 8);",
        )
        .await
    })
    .await
    .expect("the scripted network is seeded");
    drop(conn);
    (Stores::new(db.clone(), Default::default()), db, directory)
}
