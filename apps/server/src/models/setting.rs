//! `setting`: the instance's settings, one row per key written; a key with
//! no row is its default. Every key is declared here, in code, by
//! `settings!`: its description, type, default, visibility (public,
//! private or secret), its check and how a written value is stored
//! (`store`, default as written). A row's `public` mirrors the
//! declaration on each write and is never taken from a request.

use std::collections::BTreeMap;

use crypto::{mnemonic::Mnemonic, password};
use diesel::prelude::*;
use dsql::Conn;
use error::{Context as _, Kind, ResultExt as _, Wrap as _};

use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;

use super::schema::setting;
use error::Error;

/// Declares the settings, each as
///
/// ```text
/// /// Its description (every doc line, joined).
/// name: Type = default, public | private | secret, valid = |value: &Type| -> bool,
///     store = |value: Type| -> error::Result<Type>, // optional
/// ```
///
/// and generates, from them:
/// - `name(conn)`: the key's typed value, its default when no row is
///   kept (the doc comment is the function's);
/// - [`writable`]: a key's JSON value parsed into its type, reading
///   nothing; an unknown key or a wrong type is
///   [`Error::invalid_argument`]; [`write`] keeps it;
/// - [`Setting::validate`]: its value checked by its key's `valid`, a
///   failed check [`Error::invalid_argument`];
/// - [`Setting::stored`]: its value as kept, through its key's `store`
///   (on a blocking thread: it may be slow, an argon2 hash), else as
///   written;
/// - [`list`]: every key, as a [`Listed`].
///
/// `Type` is (de)serialized by serde. `public` means its value may be sent
/// in any response, to anyone (`GET /v1/version`); `private`, only to a
/// caller holding `settings:read`; `secret`, never: written, then listed
/// only as set or not. A key's name must not be `write`, `writable`,
/// `list` or `public`, nor a statement's (`get`, `find_all`, `delete`,
/// `upsert`).
macro_rules! settings {
    (@visibility public) => { Visibility::Public };
    (@visibility private) => { Visibility::Private };
    (@visibility secret) => { Visibility::Secret };
    (@store) => { None };
    (@store $store:expr) => { Some($store) };
    (
        $(
            $(#[doc = $doc:literal])+
            $key:ident: $type:ty = $default:expr, $visibility:ident, valid = $valid:expr
            $(, store = $store:expr)?
        ),+ $(,)?
    ) => {
        $(
            $(#[doc = $doc])+
            ///
            /// Its default when no row is kept.
            ///
            /// # Errors
            ///
            /// The read, or a kept value that is not its type.
            #[allow(dead_code, reason = "a reader is there for each key, used or not")]
            pub(crate) async fn $key(conn: &mut Conn) -> error::Result<$type> {
                let kept = error::ResultExt::optional(db::get(conn, stringify!($key)).await)?;
                value_of(stringify!($key), kept.as_deref(), || $default)
            }
        )+

        /// The setting `value` makes `key`, once it parses as the key's
        /// type, unchecked ([`Setting::validate`]): what `PUT
        /// /v1/settings/{key}` and the bootstrap write ([`write`]). Reads
        /// nothing.
        ///
        /// # Errors
        ///
        /// [`Error::invalid_argument`] for an unknown key or a wrong type.
        pub(crate) fn writable(key: &str, value: Value) -> Result<Setting, Error> {
            $(
                if key == stringify!($key) {
                    let description = description(&[$($doc),+]);
                    let typed: $type = typed(key, stringify!($type), value)?;
                    let visibility = settings!(@visibility $visibility);
                    return Ok(Setting {
                        key: key.to_owned(),
                        value: serde_json::to_value(&typed).wrap(Kind::Internal)?,
                        default: serde_json::to_value::<$type>($default).wrap(Kind::Internal)?,
                        public: visibility == Visibility::Public,
                        secret: visibility == Visibility::Secret,
                        description,
                        type_name: stringify!($type).to_owned(),
                    });
                }
            )+
            Err(Error::invalid_argument(format!("no setting {key}")))
        }

        impl Setting {
            /// Checks its value by its key's check, reading nothing.
            ///
            /// # Errors
            ///
            /// [`Error::invalid_argument`] for an unknown key, a wrong type or
            /// a failed check.
            pub(crate) fn validate(&self) -> Result<(), Error> {
                let key = self.key.as_str();
                $(
                    if key == stringify!($key) {
                        let description = description(&[$($doc),+]);
                        let typed: $type = typed(key, stringify!($type), self.value.clone())?;
                        let valid: fn(&$type) -> bool = $valid;
                        error::ensure!(
                            valid(&typed),
                            Error::invalid_argument(format!(
                                "setting {key}: the value is refused. {description}"
                            ))
                            .field("value", "refused by the setting's check")
                        );
                        return Ok(());
                    }
                )+
                Err(Error::invalid_argument(format!("no setting {key}")))
            }

            /// It as kept: its value through its key's `store`, on a
            /// blocking thread (hold no connection meanwhile), else as
            /// written; `null` as written.
            ///
            /// # Errors
            ///
            /// [`Error::invalid_argument`] for an unknown key or a wrong
            /// type; the `store`'s.
            pub(crate) async fn stored(mut self) -> Result<Self, Error> {
                $(
                    if self.key == stringify!($key) {
                        let store: Option<fn($type) -> error::Result<$type>> =
                            settings!(@store $($store)?);
                        let Some(store) = store.filter(|_| !self.value.is_null()) else {
                            return Ok(self);
                        };
                        let typed: $type = typed(&self.key, stringify!($type), self.value)?;
                        let kept = tokio::task::spawn_blocking(move || store(typed))
                            .await
                            .wrap(Kind::Unavailable)
                            .context("the setting's store did not finish")??;
                        self.value = serde_json::to_value(&kept).wrap(Kind::Internal)?;
                        return Ok(self);
                    }
                )+
                Err(Error::invalid_argument(format!("no setting {}", self.key)))
            }
        }

        /// Every key, in declaration order: a public or private one with
        /// its value (its default when no row is kept), a secret one only
        /// as set or not; one read.
        ///
        /// # Errors
        ///
        /// The read, or a kept value that is not its key's type.
        pub(crate) async fn list(conn: &mut Conn) -> error::Result<Vec<Listed>> {
            let kept = db::find_all(conn).await?;
            Ok(vec![$({
                let (key, visibility) = (stringify!($key), settings!(@visibility $visibility));
                let description = description(&[$($doc),+]);
                let row = kept.get(key);
                if visibility == Visibility::Secret {
                    Listed::Secret(SecretSetting {
                        key: key.to_owned(),
                        set: row.is_some(),
                        updated_at: row.map(|(_, at)| *at),
                        description,
                    })
                } else {
                    Listed::Value(Setting {
                        key: key.to_owned(),
                        value: serde_json::to_value(value_of::<$type>(
                            key,
                            row.map(|(value, _)| value.as_str()),
                            || $default,
                        )?).wrap(error::Kind::Internal)?,
                        default: serde_json::to_value::<$type>($default).wrap(error::Kind::Internal)?,
                        public: visibility == Visibility::Public,
                        secret: false,
                        description,
                        type_name: stringify!($type).to_owned(),
                    })
                }
            },)+])
        }
    };
}

/// Keeps `setting` (from [`writable`], validated, [`Setting::stored`]) at
/// `now` (Unix ms); a `null` value drops its row: the key reads its
/// default again.
///
/// # Errors
///
/// The store.
pub(crate) async fn write(conn: &mut Conn, setting: &Setting, now: i64) -> Result<(), Error> {
    if setting.value.is_null() {
        db::delete(conn, &setting.key).await?;
        return Ok(());
    }
    let value = setting.value.to_string();
    db::upsert(conn, &setting.key, &value, setting.public, now).await?;
    Ok(())
}

/// The public settings' values, by key (the default when never written).
///
/// # Errors
///
/// The store.
pub(crate) async fn public(conn: &mut Conn) -> Result<BTreeMap<String, Value>, Error> {
    let settings = list(conn).await?.into_iter();
    let public = settings.filter_map(|listed| match listed {
        Listed::Value(setting) if setting.public => Some((setting.key, setting.value)),
        _ => None,
    });
    Ok(public.collect())
}

/// The recovery passphrase's key (design 096).
pub(crate) const RECOVERY_PASSPHRASE: &str = "recovery_passphrase";

settings! {
    /// The instance's name: shown in the top-left corner of the dashboard and its page title.
    instance: String = "hashinbox".to_owned(), public, valid = |name: &String| (1..=64).contains(&name.chars().count()),
    /// The recovery passphrase: written as its 12 BIP39 words, kept as their argon2id hash (never the words); it signs in as any user. Optional: `null` removes it. Written by a holder of `recovery` only.
    recovery_passphrase: Option<String> = None, secret,
        valid = |words: &Option<String>| words.as_deref().is_none_or(|words| Mnemonic::parse(words).is_ok()),
        store = |words: Option<String>| words.as_deref().map(hashed).transpose(),
}

/// The argon2id hash of `words`' normal form (what a login checks): what
/// `recovery_passphrase` keeps. Slow: run it on a blocking thread.
///
/// # Errors
///
/// [`Error::invalid_argument`] when they are not 12 BIP39 words; the hash.
fn hashed(words: &str) -> error::Result<String> {
    let words = Mnemonic::parse(words)
        .wrap(Kind::InvalidArgument)
        .field("value", "not 12 BIP39 words")?;
    password::hash(&words.to_string())
}

/// `value` as `key`'s type (named `type_name`).
///
/// # Errors
///
/// [`Error::invalid_argument`] on field `value` for a wrong type.
fn typed<T: DeserializeOwned>(key: &str, type_name: &str, value: Value) -> Result<T, Error> {
    serde_json::from_value(value)
        .wrap(Kind::InvalidArgument)
        .context(format_args!("setting {key} must be a {type_name}"))
        .field("value", format!("not a {type_name}"))
}

/// Who may see a setting's value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Visibility {
    /// Anyone, in any response (`GET /v1/version`).
    Public,
    /// A caller holding `settings:read`.
    #[allow(dead_code, reason = "no private setting is declared yet")]
    Private,
    /// No one: written, then listed only as set or not.
    Secret,
}

/// A setting as listed: its value, or for a secret one only whether it is
/// set.
#[derive(Clone, Debug, PartialEq, Serialize, utoipa::ToSchema)]
#[serde(untagged)]
pub(crate) enum Listed {
    /// A public or private setting, its value shown.
    Value(Setting),
    /// A secret setting: never its value.
    Secret(SecretSetting),
}

/// A secret setting as listed: never its value or default.
#[derive(Clone, Debug, PartialEq, Serialize, utoipa::ToSchema)]
pub(crate) struct SecretSetting {
    /// Its name: `recovery_passphrase`.
    pub(crate) key: String,
    /// Whether it has been set.
    pub(crate) set: bool,
    /// When it was last set (Unix ms); absent when not set.
    pub(crate) updated_at: Option<i64>,
    /// What it is for: its declaration's doc comment.
    pub(crate) description: String,
}

/// A setting as listed: its key, value, default and declaration.
#[derive(Clone, Debug, PartialEq, Serialize, utoipa::ToSchema)]
pub(crate) struct Setting {
    /// Its name: `instance`.
    pub(crate) key: String,
    /// Its value, JSON of its type; the default when never written.
    pub(crate) value: Value,
    /// Its default, JSON of its type.
    pub(crate) default: Value,
    /// Whether its value may be sent in any response, to anyone.
    pub(crate) public: bool,
    /// Whether it is secret: never shown ([`Setting::listed`]).
    #[serde(skip)]
    pub(crate) secret: bool,
    /// What it is for: its declaration's doc comment.
    pub(crate) description: String,
    /// Its Rust type, as declared: `String`.
    #[serde(rename = "type")]
    pub(crate) type_name: String,
}

impl Setting {
    /// It as listed once written at `at` (Unix ms): a secret one only as
    /// set or not.
    pub(crate) fn listed(self, at: i64) -> Listed {
        if !self.secret {
            return Listed::Value(self);
        }
        let set = !self.value.is_null();
        Listed::Secret(SecretSetting {
            key: self.key,
            set,
            updated_at: set.then_some(at),
            description: self.description,
        })
    }
}

/// A declaration's doc lines, joined by spaces.
fn description(lines: &[&str]) -> String {
    let lines = lines
        .iter()
        .map(|line| line.trim())
        .filter(|line| !line.is_empty());
    lines.collect::<Vec<_>>().join(" ")
}

/// `kept` (key `key`'s stored JSON) as its type; `default()` when `None`.
///
/// # Errors
///
/// When the kept JSON is not that type.
fn value_of<T: DeserializeOwned>(
    key: &str,
    kept: Option<&str>,
    default: impl FnOnce() -> T,
) -> error::Result<T> {
    use error::Context as _;
    kept.map_or_else(
        || Ok(default()),
        |kept| {
            serde_json::from_str(kept)
                .wrap(error::Kind::Internal)
                .with_context(|| format!("kept setting {key} is not its type"))
        },
    )
}

/// The `setting` table's statements.
pub(crate) mod db {
    #[allow(clippy::wildcard_imports, reason = "the model file's own items")]
    use super::*;
    use diesel::upsert::excluded;
    use dsql::{Conn, prelude::RunQueryDsl};

    /// Key `key`'s kept JSON; not found unless written.
    pub(crate) async fn get(conn: &mut Conn, key: &str) -> QueryResult<String> {
        setting::table
            .find(key)
            .select(setting::value)
            .first(conn)
            .await
    }

    /// Every kept JSON and when it was written (Unix ms), by key.
    pub(crate) async fn find_all(conn: &mut Conn) -> QueryResult<BTreeMap<String, (String, i64)>> {
        let rows = setting::table
            .select((setting::key, setting::value, setting::updated_at))
            .load::<(String, String, i64)>(conn)
            .await?;
        Ok(rows
            .into_iter()
            .map(|(key, value, at)| (key, (value, at)))
            .collect())
    }

    /// Drops key `key`'s row (its default again): whether one was kept.
    pub(crate) async fn delete(conn: &mut Conn, key: &str) -> QueryResult<bool> {
        diesel::delete(setting::table.find(key))
            .execute(conn)
            .await
            .map(|deleted| deleted == 1)
    }

    /// Keeps `value` (JSON) as key `key`'s at `now` (Unix ms), `public` as
    /// declared; replaces the row when there is one.
    pub(crate) async fn upsert(
        conn: &mut Conn,
        key: &str,
        value: &str,
        public: bool,
        now: i64,
    ) -> QueryResult<()> {
        diesel::insert_into(setting::table)
            .values((
                setting::key.eq(key),
                setting::value.eq(value),
                setting::public.eq(public),
                setting::updated_at.eq(now),
            ))
            .on_conflict(setting::key)
            .do_update()
            .set((
                setting::value.eq(excluded(setting::value)),
                setting::public.eq(excluded(setting::public)),
                setting::updated_at.eq(excluded(setting::updated_at)),
            ))
            .execute(conn)
            .await
            .map(drop)
    }
}
