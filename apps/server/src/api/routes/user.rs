//! `/v1/user`: the logged-in user (always the caller, like `/v1/session`),
//! its password (`PUT`) and its two-factor (TOTP). Any session reads it;
//! only the user's own sessions change it, never a key.

use std::sync::Arc;

use axum::{
    Json,
    extract::{State, rejection::JsonRejection},
    http::{HeaderMap, StatusCode},
};
use serde::{Deserialize, Serialize};
use utoipa_axum::{router::OpenApiRouter, routes};

use crypto::{random, totp};
use error::{Error, ResultExt as _, bail, ensure};

use super::session::{CreateResponse as IssuedSession, totp_of};
use crate::{
    api::AppState,
    events,
    models::{Session, User, User2fa, UserKey, user, user_2fa},
    usecase::{
        now,
        sessions::{self, TOTP_REQUIRED, reason},
        users,
    },
};

/// The issuer an authenticator app shows for a user's two-factor.
const TOTP_ISSUER: &str = "hashinbox";

pub(super) fn routes() -> OpenApiRouter<Arc<AppState>> {
    OpenApiRouter::new()
        .routes(routes!(read, update))
        .routes(routes!(start_two_factor, stop_two_factor))
        .routes(routes!(confirm_two_factor))
}

/// The caller's own user, or 403 for a key: a password or a two-factor is
/// the user's alone.
fn own_user(session: &Session) -> Result<&User, Error> {
    ensure!(
        session.key.is_none(),
        PermissionDenied,
        "a key may not change its user"
    );
    Ok(&session.user)
}

/// A user's two-factor.
#[derive(Serialize, utoipa::ToSchema)]
struct TwoFactor {
    /// Unix ms it was started.
    created_at: i64,
    /// Unix ms its first code was entered; always present, null: pending,
    /// not on yet.
    #[schema(required)]
    confirmed_at: Option<i64>,
}

/// `GET /v1/user`.
#[derive(Serialize, utoipa::ToSchema)]
#[schema(as = UserRead)]
struct ReadResponse {
    /// The caller's user.
    user: User,
    /// The calling key, when a key calls.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    key: Option<UserKey>,
    /// Its two-factor; always present, null: off.
    #[schema(required)]
    two_factor: Option<TwoFactor>,
}

#[utoipa::path(
    get,
    path = "/v1/user",
    operation_id = "own_user_get",
    summary = "Read the logged-in user",
    description = "The caller's user, its scopes and its two-factor; the calling key too, \
        when a key calls.",
    security(("bearer" = [])),
    responses(
        (status = 200, description = "The user", body = ReadResponse),
        (status = 401, description = "Missing or invalid bearer token", body = Error),
        (status = 503, description = "The store is unavailable", body = Error)
    ),
    tag = "auth"
)]
async fn read(
    session: Session,
    State(state): State<Arc<AppState>>,
) -> Result<Json<ReadResponse>, Error> {
    let two_factor = dsql::with_conn(&state.db, async |c| {
        user_2fa::db::get(c, &session.user.id).await.optional()
    })
    .await?;
    Ok(Json(ReadResponse {
        user: session.user,
        key: session.key,
        two_factor: two_factor.map(|row| TwoFactor {
            created_at: row.created_at,
            confirmed_at: row.confirmed_at,
        }),
    }))
}

/// `PUT /v1/user` body: what changes.
#[derive(Deserialize, utoipa::ToSchema)]
#[schema(as = UpdateOwnUserRequest)]
#[serde(deny_unknown_fields)]
struct UpdateRequest {
    /// The new password, 8 characters at least; the current one is not
    /// asked.
    #[schema(min_length = 8)]
    password: String,
}

impl UpdateRequest {
    /// Checks the password as at signup ([`user::check_password`]).
    pub(crate) fn validate(&self) -> Result<(), Error> {
        user::check_password(&self.password)
    }
}

#[utoipa::path(
    put,
    path = "/v1/user",
    operation_id = "own_user_update",
    summary = "Change the logged-in user's password",
    description = "Sets a new password, checked as at signup; the current one is not asked, so \
        any session of the user (a passphrase login too) may. Every other session it and its \
        keys issued ends (401); the answer is a fresh session, the caller's scopes and `amr`.",
    request_body = UpdateRequest,
    security(("bearer" = [])),
    responses(
        (status = 200, description = "Changed: a fresh session", body = IssuedSession),
        (status = 400, description = "Malformed body, or a password too short", body = Error),
        (status = 401, description = "Missing or invalid bearer token", body = Error),
        (status = 403, description = "A key calls", body = Error),
        (status = 503, description = "The store is unavailable", body = Error)
    ),
    tag = "auth"
)]
async fn update(
    session: Session,
    State(state): State<Arc<AppState>>,
    request: Result<Json<UpdateRequest>, JsonRejection>,
) -> Result<Json<IssuedSession>, Error> {
    let user = own_user(&session)?;
    let Json(request) = request?;
    request.validate()?;
    let hash = users::hashed(request.password).await?;
    // Every other session ends: `invalidated_at` is now. The fresh session
    // is issued the next second, so the invalidation (second precision)
    // spares it alone.
    let at = now();
    dsql::with_conn(&state.db, async |c| {
        dsql::begin(c, async |tx| {
            user::db::update_password_hash(tx, &user.id, &hash, at).await
        })
        .await
    })
    .await?;
    let (scopes, amr) = (session.claims.scopes.clone(), session.claims.amr.clone());
    let next_second = at.div_euclid(1000) + 1;
    let ttl = sessions::DEFAULT_TTL;
    let id = session.claims.id.clone();
    let (token, issued) = sessions::issue(user, id, scopes, ttl, amr, next_second);
    Ok(Json(IssuedSession::new(
        token,
        issued,
        Some(session.user.clone()),
    )))
}

/// `POST /v1/user/2fa`.
#[derive(Serialize, utoipa::ToSchema)]
#[schema(as = TwoFactorStarted)]
struct StartResponse {
    /// The `otpauth://` URI for an authenticator app (its QR code).
    uri: String,
}

#[utoipa::path(
    post,
    path = "/v1/user/2fa",
    operation_id = "two_factor_start",
    summary = "Start two-factor",
    description = "A new TOTP secret, pending until its first code is confirmed \
        (`POST /v1/user/2fa/confirm`); starting again replaces a pending one.",
    security(("bearer" = [])),
    responses(
        (status = 201, description = "Started", body = StartResponse),
        (status = 401, description = "Missing or invalid bearer token", body = Error),
        (status = 403, description = "A key calls", body = Error),
        (status = 422, description = "Two-factor is on already", body = Error),
        (status = 503, description = "The store is unavailable", body = Error)
    ),
    tag = "auth"
)]
async fn start_two_factor(
    session: Session,
    State(state): State<Arc<AppState>>,
) -> Result<(StatusCode, Json<StartResponse>), Error> {
    let user = own_user(&session)?;
    // A new secret, not on until its first code is confirmed.
    let row = User2fa {
        user_id: user.id.clone(),
        secret: random::<20>()?.to_vec(),
        confirmed_at: None,
        last_step: None,
        created_at: now(),
    };
    let uri = totp::uri(&row.secret, TOTP_ISSUER, &user.email);
    dsql::with_conn(&state.db, async |c| {
        dsql::begin(c, async |tx| {
            dsql::lock(tx, "user", &row.user_id).await?;
            let kept = user_2fa::db::get(tx, &row.user_id).await.optional()?;
            ensure!(
                kept.is_none_or(|kept| kept.confirmed_at.is_none()),
                FailedPrecondition,
                "two-factor is on: turn it off first"
            );
            user_2fa::db::upsert(tx, &row).await?;
            Ok::<_, Error>(())
        })
        .await
    })
    .await?;
    Ok((StatusCode::CREATED, Json(StartResponse { uri })))
}

#[utoipa::path(
    post,
    path = "/v1/user/2fa/confirm",
    operation_id = "two_factor_confirm",
    summary = "Confirm two-factor",
    description = "Its first valid code, the 6 digits the authenticator app shows as header \
        `X-Totp`, turns two-factor on: a login needs a code from now. No `X-Totp` answers 401 \
        `totp_required`; a wrong code, or one used already, 401 `wrong_credentials`.",
    security(("bearer" = [])),
    responses(
        (status = 204, description = "On"),
        (status = 401, description = "Missing or invalid bearer token; no code \
            (`totp_required`); a wrong code (`wrong_credentials`)", body = Error),
        (status = 403, description = "A key calls", body = Error),
        (status = 404, description = "Two-factor was not started", body = Error),
        (status = 503, description = "The store is unavailable", body = Error)
    ),
    tag = "auth"
)]
async fn confirm_two_factor(
    session: Session,
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Result<StatusCode, Error> {
    let user = own_user(&session)?;
    let Some(code) = totp_of(&headers) else {
        bail!(
            Unauthenticated,
            reason = reason::TOTP_REQUIRED,
            "{TOTP_REQUIRED}"
        );
    };
    let row = dsql::with_conn(&state.db, async |c| users::use_code(c, user, code).await).await?;
    if row.confirmed_at.is_none() {
        tracing::info!(target: events::AUTH_2FA_ON, user = user.id);
    }
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    delete,
    path = "/v1/user/2fa",
    operation_id = "two_factor_stop",
    summary = "Turn two-factor off",
    description = "Needs a valid code as header `X-Totp`; logs the user out everywhere. No \
        `X-Totp` answers 401 `totp_required`; a wrong code, or one used already, 401 \
        `wrong_credentials`.",
    security(("bearer" = [])),
    responses(
        (status = 204, description = "Off"),
        (status = 401, description = "Missing or invalid bearer token; no code \
            (`totp_required`); a wrong code (`wrong_credentials`)", body = Error),
        (status = 403, description = "A key calls", body = Error),
        (status = 404, description = "Two-factor was not started", body = Error),
        (status = 503, description = "The store is unavailable", body = Error)
    ),
    tag = "auth"
)]
async fn stop_two_factor(
    session: Session,
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Result<StatusCode, Error> {
    let user = own_user(&session)?;
    let Some(code) = totp_of(&headers) else {
        bail!(
            Unauthenticated,
            reason = reason::TOTP_REQUIRED,
            "{TOTP_REQUIRED}"
        );
    };
    // Logs the user out everywhere; the code used and two-factor off in
    // one transaction.
    let (id, at) = (&user.id, now());
    dsql::with_conn(&state.db, async |c| {
        dsql::begin(c, async |tx| {
            users::use_code(tx, user, code).await?;
            user_2fa::db::delete(tx, id).await?;
            user::db::invalidate(tx, id, at).await?;
            Ok::<_, Error>(())
        })
        .await
    })
    .await?;
    tracing::info!(target: events::AUTH_2FA_OFF, user = user.id);
    Ok(StatusCode::NO_CONTENT)
}
