//! Sessions (design 096): a login with a password or the recovery
//! passphrase (with its two-factor code), and a session issued. Who a
//! bearer token says is calling is the auth middleware's
//! (`api::middleware::auth`).

use crypto::{mnemonic::Mnemonic, password};
use dsql::Conn;
use scope::Scopes;

use error::{Context as _, Error, Kind, ResultExt as _, Wrap as _, bail};

use super::now;
use crate::{
    auth,
    db::Db,
    events,
    models::{
        Client, User,
        session::{Amr, Claimed, SessionId},
        setting, user, user_2fa,
    },
};

/// The fixed reasons of the login and session errors: what a client acts on.
pub(crate) mod reason {
    /// A login's email, password or two-factor code is wrong, or the
    /// current password or the code of a two-factor change (401).
    pub(crate) const WRONG_CREDENTIALS: &str = "wrong_credentials";
    /// The password was right and the user's two-factor code is needed:
    /// ask it, post again (401).
    pub(crate) const TOTP_REQUIRED: &str = "totp_required";
    /// A genuine session (or key) no longer accepted: expired, or
    /// invalidated since it was issued (401). Log in again.
    pub(crate) const SESSION_EXPIRED: &str = "session_expired";
}

/// A session's length when none is asked: 12 hours, seconds.
pub(crate) const DEFAULT_TTL: i64 = 12 * 60 * 60;

/// Scopes as [`Scopes::pack`] writes them: what a request body carries.
pub(crate) use scope::Packed;

/// The message of a missing, malformed or forged bearer token's 401 (no
/// reason).
pub(crate) const BEARER_REQUIRED: &str = "a valid bearer token is required";

/// The message of a two-factor code needed and not sent (`X-Totp`): 401,
/// `totp_required`.
pub(crate) const TOTP_REQUIRED: &str = "a two-factor code is required";

/// What a login proves who it is with.
pub(crate) enum Credential {
    /// The user's password.
    Password(String),
    /// The instance's recovery passphrase: 12 BIP39 words, for any user.
    Passphrase(String),
}

impl Credential {
    /// Its `amr` method, as logged.
    fn amr(&self) -> Amr {
        match self {
            Self::Password(_) => Amr::Pwd,
            Self::Passphrase(_) => Amr::Passphrase,
        }
    }
}

/// A login asked for: `POST /v1/session` with a password or the recovery
/// passphrase.
pub(crate) struct Login {
    pub(crate) email: String,
    pub(crate) credential: Credential,
    /// The two-factor code (`X-Totp`), when the user has it on.
    pub(crate) totp: Option<String>,
    /// Fewer scopes than the user's.
    pub(crate) scopes: Option<Packed>,
    /// Seconds, 1 or more.
    pub(crate) ttl: Option<i64>,
}

/// Session `id` of `user` (its `sub` the user), of `scopes`, issued at
/// `issued_at` (Unix seconds) for `ttl` seconds, its login's methods
/// `amr`: its JWT, signed with the user's session secret, and it.
pub(crate) fn issue(
    user: &User,
    id: SessionId,
    scopes: Scopes,
    ttl: i64,
    amr: Vec<Amr>,
    issued_at: i64,
) -> (String, Claimed) {
    let client = Client::User(user.id.clone());
    let sub = Some(user.id.clone());
    let mut session = Claimed::new(client, id, sub, scopes, issued_at, ttl);
    session.amr = amr;
    (session.to_jwt(&user.session_secret), session)
}

/// A login: the session it asks for (its JWT and it) and its user. A
/// wrong email, password, passphrase or code answers the same, after the
/// same hash check: an unknown email's password is checked against a
/// decoy hash, and the passphrase against the recovery hash (the decoy
/// when none is set) whatever the email. The hash check, slow, holds no
/// connection; the two-factor code is used in one write.
///
/// It is issued as of the read that found the hash it was checked against:
/// a password replaced since ends it (`invalidated_at`), however long the
/// check took.
///
/// # Errors
///
/// Unauthenticated, `wrong_credentials`, for a wrong email, password,
/// passphrase or code, or a disabled user; `totp_required` when the rest is
/// right and no code was sent; denied scopes; the store.
pub(crate) async fn login(db: &Db, login: Login) -> Result<(String, Claimed, User), Error> {
    let Login {
        email,
        credential,
        totp,
        scopes,
        ttl,
    } = login;
    let (email, method) = (email.trim(), credential.amr());
    let asked_at = now().div_euclid(1000);
    let read = async |tx: &mut Conn| {
        let user = user::db::get_by_email(tx, email).await.optional()?;
        let recovery = if method == Amr::Passphrase {
            setting::recovery_passphrase(tx).await?
        } else {
            None
        };
        Ok::<_, Error>((user, recovery))
    };
    let (user, recovery) = dsql::with_conn(db, async |c| dsql::read(c, read).await).await?;
    let (typed, hash) = match credential {
        Credential::Password(typed) => {
            let hash = user.as_ref().and_then(|user| user.password_hash.clone());
            (typed, hash)
        }
        Credential::Passphrase(typed) => {
            let words = Mnemonic::parse(&typed).map(|words| words.to_string());
            (words.unwrap_or(typed), recovery)
        }
    };
    let hash = hash.unwrap_or_else(|| password::DECOY.clone());
    let right = tokio::task::spawn_blocking(move || password::verify(&typed, &hash))
        .await
        .wrap(Kind::Unavailable)
        .context("the password check did not finish")?;
    let Some(user) = user.filter(|user| right && user.disabled_at.is_none()) else {
        tracing::info!(target: events::AUTH_LOGIN_FAILED, email, method = method.name());
        bail!(
            Unauthenticated,
            reason = reason::WRONG_CREDENTIALS,
            "email, password, passphrase or code is wrong"
        );
    };
    let scopes = match &scopes {
        Some(packed) => auth::narrowed(packed, &user.scopes)?,
        None => user.scopes.clone(),
    };
    let (id, at) = (&user.id, now());
    let second = async |tx: &mut Conn| {
        // A code sent twice at once is used once.
        dsql::lock(tx, "user", id).await?;
        let row = user_2fa::db::get(tx, id).await.optional()?;
        let Some(row) = row.filter(|row| row.confirmed_at.is_some()) else {
            return Ok::<_, Error>(false);
        };
        let Some(code) = totp else {
            bail!(
                Unauthenticated,
                reason = reason::TOTP_REQUIRED,
                "{TOTP_REQUIRED}"
            );
        };
        let Some(step) = row.step_of(&code, at) else {
            tracing::info!(target: events::AUTH_LOGIN_FAILED, email, method = method.name());
            bail!(
                Unauthenticated,
                reason = reason::WRONG_CREDENTIALS,
                "email, password, passphrase or code is wrong"
            );
        };
        user_2fa::db::use_step(tx, id, step, at).await?;
        Ok(true)
    };
    let coded = dsql::with_conn(db, async |c| dsql::begin(c, second).await).await?;
    tracing::info!(target: events::AUTH_LOGIN_OK, email, user = user.id, method = method.name());
    let amr = [Some(method), coded.then_some(Amr::Otp)]
        .into_iter()
        .flatten();
    let ttl = ttl.unwrap_or(DEFAULT_TTL);
    let (token, session) = issue(
        &user,
        SessionId::new()?,
        scopes,
        ttl,
        amr.collect(),
        asked_at,
    );
    Ok((token, session, user))
}
