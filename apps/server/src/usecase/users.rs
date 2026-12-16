//! Users (design 096), what `/v1/users`, `/v1/user` and the bootstrap
//! share: a user asked for, built (its password hashed) and kept (the root
//! only while no user exists), whether the root exists (cached once true),
//! and a two-factor code used.

use std::sync::atomic::{AtomicBool, Ordering};

use crypto::password;
use dsql::Conn;
use scope::Scopes;

use error::{Context as _, Error, Kind, ResultExt as _, Wrap as _, bail, ensure};

use super::{
    now,
    sessions::{Packed, reason},
};
use crate::{
    auth,
    models::{User, User2fa, user, user_2fa},
};

/// A user asked for: `POST /v1/users`.
pub(crate) struct NewUser {
    pub(crate) email: String,
    pub(crate) name: String,
    /// `None`: no dashboard login.
    pub(crate) password: Option<String>,
    /// Packed; none when `None` (the root: every scope).
    pub(crate) scopes: Option<Packed>,
}

impl NewUser {
    /// The user asked for, its email and name trimmed, unchecked
    /// ([`NewUser::validate`]).
    pub(crate) fn new(
        email: &str,
        name: &str,
        password: Option<String>,
        scopes: Option<Packed>,
    ) -> Self {
        Self {
            email: email.trim().to_owned(),
            name: name.trim().to_owned(),
            password,
            scopes,
        }
    }

    /// Checks it, reading nothing: an email with `@`, a name, a password
    /// of 8 characters at least, scopes this server knows.
    ///
    /// # Errors
    ///
    /// [`Error::invalid_argument`], naming the field.
    pub(crate) fn validate(&self) -> Result<(), Error> {
        ensure!(
            (3..=254).contains(&self.email.len()) && self.email.contains('@'),
            InvalidArgument,
            field = "email",
            "not an email"
        );
        user::check_name(&self.name)?;
        if let Some(password) = &self.password {
            user::check_password(password)?;
        }
        if let Some(scopes) = &self.scopes {
            auth::unpacked(scopes)?;
        }
        Ok(())
    }
}

/// `password`'s argon2id hash, on a blocking thread; the caller checks
/// it first ([`user::check_password`]).
pub(crate) async fn hashed(password: String) -> Result<String, Error> {
    let hashed = tokio::task::spawn_blocking(move || password::hash(&password)).await;
    hashed
        .wrap(Kind::Unavailable)
        .context("the password hash did not finish")?
}

/// The user `new` asks for, holding `scopes`, its password hashed.
///
/// # Errors
///
/// The hash.
pub(crate) async fn user_of(new: NewUser, scopes: Scopes) -> Result<User, Error> {
    let hash = match new.password {
        Some(password) => Some(hashed(password).await?),
        None => None,
    };
    User::new(new.email, new.name, hash, scopes, now())
}

/// Keeps `user` on `conn` (in the caller's write); already exists when it
/// is the `root` and a user exists first, or when the email is taken.
///
/// # Errors
///
/// The store.
pub(crate) async fn insert(
    conn: &mut Conn,
    user: &User,
    root: bool,
) -> error::Result<Result<(), Error>> {
    if root {
        // Of two at once, one is the root.
        dsql::lock(conn, "user", "root").await?;
        if user::db::any(conn).await? {
            return Ok(Err(Error::already_exists("the root user exists already")));
        }
    }
    match user::db::insert(conn, user).await {
        Err(diesel::result::Error::DatabaseError(
            diesel::result::DatabaseErrorKind::UniqueViolation,
            _,
        )) => return Ok(Err(Error::already_exists("the email is taken"))),
        kept => kept?,
    }
    Ok(Ok(()))
}

/// The root user `new` asks for: every scope, its password hashed; kept
/// by [`insert`].
///
/// # Errors
///
/// The hash; no randomness.
pub(crate) async fn root_of(new: NewUser) -> Result<User, Error> {
    user_of(new, auth::everything()).await
}

/// Whether a user exists: `root_exists` once true, else read (one
/// `EXISTS`) and kept in it when true.
///
/// # Errors
///
/// The store.
pub(crate) async fn root_exists(conn: &mut Conn, root_exists: &AtomicBool) -> Result<bool, Error> {
    if root_exists.load(Ordering::Relaxed) {
        return Ok(true);
    }
    let exists = user::db::any(conn).await?;
    if exists {
        root_exists.store(true, Ordering::Relaxed);
    }
    Ok(exists)
}

/// Uses `code` of `user`'s two-factor, turning it on if it was not.
///
/// # Errors
///
/// Unauthenticated, `wrong_credentials`, when the code is wrong or replayed; not found when no
/// two-factor was started; the store.
pub(crate) async fn use_code(conn: &mut Conn, user: &User, code: String) -> Result<User2fa, Error> {
    let (id, at) = (&user.id, now());
    dsql::begin(conn, async |tx| {
        // A code sent twice at once is used once.
        dsql::lock(tx, "user", id).await?;
        let Some(row) = user_2fa::db::get(tx, id).await.optional()? else {
            bail!(NotFound, "two-factor was not started");
        };
        let Some(step) = row.step_of(&code, at) else {
            bail!(
                Unauthenticated,
                reason = reason::WRONG_CREDENTIALS,
                "the code is wrong, or used already"
            );
        };
        user_2fa::db::use_step(tx, id, step, at).await?;
        Ok(row)
    })
    .await
}
