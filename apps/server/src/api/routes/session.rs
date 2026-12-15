//! `/v1/session`: the session is the JWT (design 096). A login with a
//! password or the recovery passphrase (with its two-factor code) issues
//! one (a key signs its own); the caller's is read back decoded; logging out everywhere refuses every
//! session its issuer issued until now.

use std::sync::Arc;

use axum::{
    Json,
    extract::{
        Query, State,
        rejection::{JsonRejection, QueryRejection},
    },
    http::{HeaderMap, StatusCode},
};
use serde::{Deserialize, Serialize};
use utoipa::IntoParams;
use utoipa_axum::{router::OpenApiRouter, routes};

use error::{Error, bail, ensure};

use crate::{
    api::AppState,
    auth,
    models::{
        Client, Session, User, UserKey,
        session::{Amr, Claimed},
        user, user_key,
    },
    usecase::{
        now,
        sessions::{self, Credential, Login, Packed},
    },
};

pub(super) fn routes() -> OpenApiRouter<Arc<AppState>> {
    OpenApiRouter::new().routes(routes!(create, read, delete))
}

/// `POST /v1/session` body: `email` and `password` or `passphrase` (and
/// the `X-Totp` header) log in.
#[derive(Deserialize, utoipa::ToSchema)]
#[schema(as = CreateSessionRequest)]
#[serde(deny_unknown_fields)]
struct CreateRequest {
    /// A login: the user's email.
    #[serde(default)]
    #[schema(nullable = false)]
    email: Option<String>,
    /// A login: the user's password; or `passphrase`, not both.
    #[serde(default)]
    #[schema(nullable = false)]
    password: Option<String>,
    /// A login: the recovery passphrase (12 words, any spacing or case),
    /// for any user; or `password`, not both.
    #[serde(default)]
    #[schema(nullable = false)]
    passphrase: Option<String>,
    /// Fewer scopes than the user's, packed
    /// (`{"com.hashinbox": ["wallets[x]:read"]}`); the user's when
    /// absent.
    #[serde(default)]
    #[schema(nullable = false, value_type = Option<std::collections::BTreeMap<String, scope::Group>>)]
    scopes: Option<Packed>,
    /// Seconds it lasts, 1 or more; 43200 when absent.

    #[serde(default)]
    #[schema(nullable = false, minimum = 1)]
    ttl: Option<i64>,
}

impl CreateRequest {
    /// Checks a `ttl` of 1 second or more, `scopes` this server knows.
    pub(crate) fn validate(&self) -> Result<(), Error> {
        ensure!(
            self.ttl.is_none_or(|ttl| ttl >= 1),
            InvalidArgument,
            field = "ttl",
            "must be 1 second or more"
        );
        if let Some(scopes) = &self.scopes {
            auth::unpacked(scopes)?;
        }
        Ok(())
    }

    /// The login it asks for: an email, and a password or a passphrase,
    /// exactly one; `totp` the two-factor code sent.
    fn login(self, totp: Option<String>) -> Result<Login, Error> {
        let credential = match (self.password, self.passphrase) {
            (Some(password), None) => Credential::Password(password),
            (None, Some(passphrase)) => Credential::Passphrase(passphrase),
            _ => bail!(
                InvalidArgument,
                "a login needs a password or a passphrase, exactly one"
            ),
        };
        let Some(email) = self.email else {
            bail!(InvalidArgument, field = "email", "a login needs an email");
        };
        Ok(Login {
            email,
            credential,
            totp,
            scopes: self.scopes,
            ttl: self.ttl,
        })
    }
}

/// A session issued.
#[derive(Serialize, utoipa::ToSchema)]
#[schema(as = IssuedSession)]
pub(super) struct CreateResponse {
    /// The JWT: send it as `Authorization: Bearer …`.
    token: String,
    /// Unix seconds it expires.
    expires_at: i64,
    /// What it may do, packed.
    #[schema(value_type = std::collections::BTreeMap<String, scope::Group>)]
    scopes: Packed,
    /// The logged-in user (a login only).
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    user: Option<User>,
}

impl CreateResponse {
    /// The answer for `session` issued as `token`, logged in as `user`.
    pub(super) fn new(token: String, session: Claimed, user: Option<User>) -> Self {
        Self {
            token,
            expires_at: session.expires_at,
            scopes: session.scopes.pack(),
            user,
        }
    }
}

/// The request header carrying a two-factor code.
const X_TOTP: &str = "x-totp";

/// The two-factor code `headers` send (`X-Totp`), if they do.
pub(super) fn totp_of(headers: &HeaderMap) -> Option<String> {
    let code = headers.get(X_TOTP)?.to_str().ok()?.trim();
    (!code.is_empty()).then(|| code.to_owned())
}

#[utoipa::path(
    post,
    path = "/v1/session",
    operation_id = "session_create",
    summary = "Log in",
    description = "With `email` and `password` or `passphrase` (the recovery passphrase, any \
        user's email; and the 6-digit code as header `X-Totp` once two-factor is on) and no \
        `Authorization`: a session of the user, its scopes or fewer, its `amr` `pwd` or \
        `passphrase` (and `otp`). A wrong email, password, passphrase or code (or a code used \
        already) answers the same 401 `wrong_credentials`; the rest right without `X-Totp` \
        answers 401 `totp_required`. Never a key's session: a key signs its own.",
    request_body = CreateRequest,
    responses(
        (status = 201, description = "Issued", body = CreateResponse),
        (status = 400, description = "Malformed body, scopes or ttl; neither or both of \
            password and passphrase", body = Error),
        (status = 401, description = "Wrong email, password, passphrase or code \
            (`wrong_credentials`), or `totp_required`", body = Error),
        (status = 403, description = "Scopes wider than the user's", body = Error),
        (status = 503, description = "The store is unavailable", body = Error)
    ),
    tag = "auth"
)]
async fn create(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    request: Result<Json<CreateRequest>, JsonRejection>,
) -> Result<(StatusCode, Json<CreateResponse>), Error> {
    let Json(request) = request?;
    request.validate()?;
    let login = request.login(totp_of(&headers))?;
    let (token, session, user) = sessions::login(&state.db, login).await?;
    Ok((
        StatusCode::CREATED,
        Json(CreateResponse::new(token, session, Some(user))),
    ))
}

// Named apart from the error `Kind`: two schemas of one name collapse into one in the
// OpenAPI document.
/// Who issued a session.
#[derive(Serialize, utoipa::ToSchema)]
#[serde(rename_all = "snake_case")]
enum Issuer {
    /// The user, at login.
    User,
    /// A key: a session it signed.
    Key,
}

/// The caller's session, decoded and checked.
#[derive(Serialize, utoipa::ToSchema)]
#[schema(as = SessionRead)]
struct ReadResponse {
    /// Who issued it.
    kind: Issuer,
    /// Its user.
    user: User,
    /// Its key, when a key issued it.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    key: Option<UserKey>,
    /// Who it is for; always present, null: not said.
    #[schema(required)]
    sub: Option<String>,
    /// What it may do, packed.
    #[schema(value_type = std::collections::BTreeMap<String, scope::Group>)]
    scopes: Packed,
    /// Unix seconds.
    issued_at: i64,
    /// Unix seconds.
    expires_at: i64,
    /// How its login proved who it is (`pwd` or `passphrase`, then `otp`);
    /// empty for a key's.
    amr: Vec<Amr>,
}

#[utoipa::path(
    get,
    path = "/v1/session",
    operation_id = "session_get",
    summary = "Read the caller's session",
    description = "The session the bearer token is, decoded and checked: its issuer, user, \
        key, scopes (expanded with `x-hashinbox-depends`: what it may do), times and `amr`.",
    security(("bearer" = [])),
    responses(
        (status = 200, description = "The session", body = ReadResponse),
        (status = 401, description = "Missing or invalid bearer token", body = Error)
    ),
    tag = "auth"
)]
async fn read(session: Session) -> Json<ReadResponse> {
    let kind = match session.claims.client {
        Client::User(_) => Issuer::User,
        Client::Key(_) => Issuer::Key,
    };
    Json(ReadResponse {
        kind,
        user: session.user,
        key: session.key,
        sub: session.claims.sub,
        scopes: session.claims.scopes.pack(),
        issued_at: session.claims.issued_at,
        expires_at: session.claims.expires_at,
        amr: session.claims.amr,
    })
}

/// `DELETE /v1/session` query.
#[derive(Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
struct DeleteQuery {
    /// Every session the issuer (the user, or the key) issued until now:
    /// refused.
    #[serde(default)]
    all: bool,
}

#[utoipa::path(
    delete,
    path = "/v1/session",
    operation_id = "session_delete",
    summary = "Log out",
    description = "Alone, nothing: the client forgets its token. With `all=true`, every \
        session the caller's issuer (its user, or its key) issued until now answers 401, \
        this one too.",
    params(DeleteQuery),
    security(("bearer" = [])),
    responses(
        (status = 204, description = "Logged out"),
        (status = 400, description = "Malformed query", body = Error),
        (status = 401, description = "Missing or invalid bearer token", body = Error),
        (status = 503, description = "The store is unavailable", body = Error)
    ),
    tag = "auth"
)]
async fn delete(
    session: Session,
    State(state): State<Arc<AppState>>,
    query: Result<Query<DeleteQuery>, QueryRejection>,
) -> Result<StatusCode, Error> {
    let Query(query) = query?;
    if query.all {
        // Every session the caller's issuer (its user, or its key) issued
        // until now refused.
        let (user, at) = (&session.user.id, now());
        dsql::with_conn(&state.db, async |c| {
            dsql::begin(c, async |tx| match &session.claims.client {
                Client::User(_) => user::db::invalidate(tx, user, at).await,
                Client::Key(id) => user_key::db::invalidate(tx, user, id, at).await,
            })
            .await
        })
        .await?;
    }
    Ok(StatusCode::NO_CONTENT)
}
