//! `/v1/settings`: the instance's settings, each declared in code
//! (`models::setting`). List them (a secret one only as set or not), write
//! one (checked and stored by its declaration; a secret one never shown).

use std::sync::Arc;

use axum::{
    Json,
    extract::{Path, State, rejection::JsonRejection},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use utoipa::IntoParams;
use utoipa_axum::{router::OpenApiRouter, routes};

use error::Error;

use crate::{
    api::AppState,
    events,
    models::{
        Session,
        setting::{self, Listed},
    },
    usecase::now,
};

pub(super) fn routes() -> OpenApiRouter<Arc<AppState>> {
    OpenApiRouter::new()
        .routes(routes!(list))
        .routes(routes!(write))
}

/// `GET /v1/settings`.
#[derive(Serialize, utoipa::ToSchema)]
#[schema(as = SettingList)]
struct ListResponse {
    /// Every setting, in declaration order: a secret one as `{key, set,
    /// description}` only.
    settings: Vec<Listed>,
}

#[scope::utoipa(
    get,
    path = "/v1/settings",
    operation_id = "settings_list",
    summary = "List the settings",
    description = "Every setting the server declares: its key, value (its default when never \
        written), default, whether it is public, description and type. A secret setting \
        (`recovery_passphrase`) shows only its key, whether it is set, when it was last set \
        and its description.",
    responses(
        (status = 200, description = "Every setting", body = ListResponse),
        (status = 401, description = "Missing or invalid bearer token", body = Error),
        (status = 403, description = "Missing scope", body = Error),
        (status = 503, description = "The store is unavailable", body = Error)
    ),
    tag = "settings"
)]
async fn list(
    session: Session,
    State(state): State<Arc<AppState>>,
) -> Result<Json<ListResponse>, Error> {
    scope::require!(session, "com.hashinbox.settings:read");
    Ok(Json(ListResponse {
        settings: dsql::with_conn(&state.db, setting::list).await?,
    }))
}

/// The setting a route acts on.
#[derive(Clone, Debug, Deserialize, IntoParams)]
#[into_params(parameter_in = Path)]
struct SettingPath {
    /// Its key, as `GET /v1/settings` lists it.
    key: String,
}

/// `PUT /v1/settings/{key}` body.
#[derive(Deserialize, utoipa::ToSchema)]
#[schema(as = WriteSettingRequest)]
#[serde(deny_unknown_fields)]
struct WriteRequest {
    /// Its new value: JSON of the setting's type; `null`, where the type
    /// takes it, back to its default.
    value: Value,
}

#[scope::utoipa(
    put,
    path = "/v1/settings/{key}",
    operation_id = "setting_update",
    summary = "Write a setting",
    description = "Stores the setting's value once it parses as the setting's type and passes \
        its check, as its declaration keeps it (`recovery_passphrase`: 12 BIP39 words, kept as \
        their argon2id hash). `null`, where the type takes it, drops it back to its default. \
        Whether it is public is the declaration's, never the request's. A secret setting is \
        answered as listed: never its value. `recovery_passphrase` also needs `recovery`.",
    params(SettingPath),
    request_body = WriteRequest,
    responses(
        (status = 200, description = "Stored, as listed", body = Listed),
        (status = 400, description = "Malformed body, unknown key, wrong type or refused value",
            body = Error),
        (status = 401, description = "Missing or invalid bearer token", body = Error),
        (status = 403, description = "Missing scope", body = Error),
        (status = 503, description = "The store is unavailable", body = Error)
    ),
    tag = "settings"
)]
async fn write(
    session: Session,
    State(state): State<Arc<AppState>>,
    Path(path): Path<SettingPath>,
    request: Result<Json<WriteRequest>, JsonRejection>,
) -> Result<Json<Listed>, Error> {
    scope::require!(session, "com.hashinbox.settings");
    if path.key == setting::RECOVERY_PASSPHRASE {
        // Its words sign in as any user: the root's alone.
        scope::require!(session, "com.hashinbox.recovery");
    }
    let Json(request) = request?;
    let written = setting::writable(&path.key, request.value)?;
    written.validate()?;
    // Stored (a slow hash, maybe) before the connection is taken.
    let written = written.stored().await?;
    let at = now();
    dsql::with_conn(&state.db, async |c| {
        dsql::begin(c, async |tx| setting::write(tx, &written, at).await).await
    })
    .await?;
    // Logged with the value only when the setting is public.
    if written.public {
        tracing::info!(target: events::SETTING_CHANGED, key = written.key, value = %written.value);
    } else {
        tracing::info!(target: events::SETTING_CHANGED, key = written.key);
    }
    Ok(Json(written.listed(at)))
}
