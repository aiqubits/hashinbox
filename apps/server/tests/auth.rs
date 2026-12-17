//! Users, keys, sessions and scopes (design 096) through the router: the
//! root bootstrap, a login with two-factor, a key and the sessions it
//! signs (its raw secret never a credential), the pay form's token reading one wallet,
//! revocation and invalidation; every non-public route's guard (401 with
//! no credential, 403 to a session with no scopes); a bad token refused on
//! a public route too; every OpenAPI scope
//! known to `HASHINBOX`; the settings written, checked and public in
//! `/v1/version`, the secret one never; the recovery passphrase written as
//! words through `/v1/settings` (kept hashed), replaced and removed,
//! signing in as any user (two-factor still asked); a new password ending
//! every other session.

use std::sync::Arc;

use axum::{
    Router,
    body::Body,
    http::{HeaderMap, Method, Request, StatusCode, header::AUTHORIZATION},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use crypto::{mnemonic::Mnemonic, totp};
use http_body_util::BodyExt as _;
use jsonwebtoken::{Algorithm, EncodingKey, Header};
use serde_json::{Value, json};
use tower::ServiceExt as _;

use super::support::{
    ROOT_EMAIL, ROOT_PASSWORD,
    db::seeded,
    scripted::{Script, container},
};
use crate::{
    api::{self, AppState},
    auth::HASHINBOX,
    models::user_key::KeySecret,
    models::{
        Client,
        session::{Amr, Claimed, SessionId},
        setting, user_2fa,
    },
    usecase::sessions,
};

/// The routes over the scripted network on a fresh file, no user yet; the
/// file and its directory.
async fn app() -> (Router, crate::db::Db, tempfile::TempDir) {
    let (_, db, directory) = seeded().await;
    let state = Arc::new(AppState {
        container: container(&db, Arc::new(Script::default())),
        db: db.clone(),
        queue: crate::usecase::tasks::queue(db.clone()),
        actions: Arc::new(crate::usecase::workers::trigger::actions::registry()),
        logs: crate::usecase::logs::feed(),
        candles: Default::default(),
        chains: Default::default(),
        root_exists: Default::default(),
        stream: Default::default(),
    });
    (api::router(state), db, directory)
}

/// `method uri` with `token` as the bearer and `body`: its status and JSON
/// body.
async fn call(
    router: &Router,
    method: Method,
    uri: &str,
    token: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let (status, _, body) = call_totp(router, (method, uri), token, None, body).await;
    (status, body)
}

/// `method uri` as [`call`], and `totp` as `X-Totp`: its status, headers
/// and JSON body.
async fn call_totp(
    router: &Router,
    (method, uri): (Method, &str),
    token: Option<&str>,
    totp: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, HeaderMap, Value) {
    let mut request = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json");
    if let Some(token) = token {
        request = request.header(AUTHORIZATION, format!("Bearer {token}"));
    }
    if let Some(totp) = totp {
        request = request.header("x-totp", totp);
    }
    let body = body.map_or_else(Body::empty, |body| Body::from(body.to_string()));
    let response = router
        .clone()
        .oneshot(request.body(body).expect("a request"))
        .await
        .expect("a response");
    let (status, headers) = (response.status(), response.headers().clone());
    let bytes = response.into_body().collect().await.expect("a body");
    let body = serde_json::from_slice(&bytes.to_bytes()).unwrap_or(Value::Null);
    (status, headers, body)
}

/// The root user created on `router` (no user yet): its session.
async fn root(router: &Router) -> String {
    let body = json!({"email": ROOT_EMAIL, "name": "root", "password": ROOT_PASSWORD});
    let (status, created) = call(router, Method::POST, "/v1/users", None, Some(body)).await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    created["token"].as_str().expect("a token").to_owned()
}

/// A login's body, with `extra` fields.
fn login(extra: Value) -> Value {
    let mut body = json!({"email": ROOT_EMAIL, "password": ROOT_PASSWORD});
    if let (Some(body), Value::Object(extra)) = (body.as_object_mut(), extra) {
        body.extend(extra);
    }
    body
}

/// `scopes` (space-separated) as a request carries them: packed.
fn packed(scopes: &str) -> Value {
    let scopes: scope::Scopes = scopes.parse().expect("scopes");
    json!(scopes.pack())
}

/// A new session id.
fn session_id() -> SessionId {
    SessionId::new().expect("an id")
}

/// The claims of JWT `token`, unchecked.
fn claims(token: &str) -> Value {
    let payload = token.split('.').nth(1).expect("a payload");
    let bytes = URL_SAFE_NO_PAD.decode(payload).expect("base64url");
    serde_json::from_slice(&bytes).expect("JSON")
}

/// Now, Unix seconds.
fn now() -> i64 {
    crate::usecase::now().div_euclid(1000)
}

#[tokio::test(flavor = "multi_thread")]
async fn root_login_keys_pay_form_revocation_and_two_factor() {
    let (router, db, _directory) = app().await;

    // A fresh install: the root user, created with no credential.
    let (_, version) = call(&router, Method::GET, "/v1/version", None, None).await;
    assert_eq!(version["missing_root"], true);
    let root_session = root(&router).await;
    let (_, version) = call(&router, Method::GET, "/v1/version", None, None).await;
    assert!(version.get("missing_root").is_none(), "{version}");
    let again = json!({"email": "b@example.com", "name": "b", "password": "password b"});
    let (status, _) = call(&router, Method::POST, "/v1/users", None, Some(again)).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "a user exists");

    // A login: a wrong password and an unknown email answer the same.
    let wrong = login(json!({"password": "not it"}));
    let (status, wrong) = call(&router, Method::POST, "/v1/session", None, Some(wrong)).await;
    assert_eq!(
        (status, &wrong["reason"]),
        (StatusCode::UNAUTHORIZED, &json!("wrong_credentials"))
    );
    let unknown = login(json!({"email": "nobody@example.com"}));
    let (status, unknown) = call(&router, Method::POST, "/v1/session", None, Some(unknown)).await;
    assert_eq!((status, &unknown), (StatusCode::UNAUTHORIZED, &wrong));
    let (status, session) = call(
        &router,
        Method::POST,
        "/v1/session",
        None,
        Some(login(json!({}))),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{session}");
    let user_session = session["token"].as_str().expect("a token").to_owned();
    let (status, user) = call(&router, Method::GET, "/v1/user", Some(&user_session), None).await;
    assert_eq!(
        (status, &user["user"]["email"]),
        (StatusCode::OK, &json!(ROOT_EMAIL))
    );
    assert!(user["user"].get("session_secret").is_none() && user["user"]["login"] == true);

    // Two wallets, and a key over every wallet.
    let mut wallets = Vec::new();
    for address in ["alice", "bob"] {
        let body = json!({"chain": "bitcoin", "network": "regtest", "address": address});
        let root = Some(root_session.as_str());
        let (status, created) = call(&router, Method::POST, "/v1/wallets", root, Some(body)).await;
        assert_eq!(status, StatusCode::CREATED, "{created}");
        wallets.push(created["id"].as_str().expect("an id").to_owned());
    }
    let (one, other) = (&wallets[0], &wallets[1]);
    let new_key = json!({"name": "shop", "scopes": packed("com.hashinbox.wallets")});
    let (status, created) = call(
        &router,
        Method::POST,
        "/v1/user/keys",
        Some(&root_session),
        Some(new_key),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    let secret_text = created["secret"].as_str().expect("a secret").to_owned();
    let key_id = created["key"]["id"].as_str().expect("an id").to_owned();
    assert!(secret_text.starts_with("his/") && key_id.starts_with("hip/"));
    let (_, listed) = call(
        &router,
        Method::GET,
        "/v1/user/keys",
        Some(&root_session),
        None,
    )
    .await;
    assert!(
        !listed.to_string().contains(&secret_text),
        "never the secret: {listed}"
    );

    // The key's raw secret is no credential: only a JWT is.
    let (status, error) = call(
        &router,
        Method::GET,
        "/v1/wallets",
        Some(&secret_text),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{error}");

    // A session the key signs with its scopes: they hold.
    let secret = secret_text.as_bytes();
    let client = Client::Key(key_id.clone());
    let all = "com.hashinbox.wallets".parse().unwrap();
    let full = Claimed::new(client.clone(), session_id(), None, all, now(), 600).to_jwt(secret);
    let (status, page) = call(&router, Method::GET, "/v1/wallets", Some(&full), None).await;
    assert_eq!(
        (status, page["wallets"].as_array().map(Vec::len)),
        (StatusCode::OK, Some(2))
    );
    let (status, denied) = call(&router, Method::GET, "/v1/networks", Some(&full), None).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(denied["kind"], "permission_denied");
    assert_eq!(denied["reason"], "missing_scope");
    assert_eq!(
        denied["details"]["metadata"]["scope"],
        "com.hashinbox.networks:read"
    );

    // The pay form's token, signed offline by the key's secret (HS256, the
    // `his/…` text as the key): one wallet, read.
    let read_one = format!("com.hashinbox.wallets[{one}]:read");
    let session = Claimed::new(
        client.clone(),
        session_id(),
        Some("customer-1".into()),
        read_one.parse().unwrap(),
        now(),
        600,
    );
    let pay_form = session.to_jwt(secret);
    let read = |id: &str| format!("/v1/wallets/{id}");
    let (status, _) = call(&router, Method::GET, &read(one), Some(&pay_form), None).await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = call(
        &router,
        Method::GET,
        &format!("{}?token={pay_form}", read(one)),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "`?token=` on a GET");
    let (status, _) = call(&router, Method::GET, &read(other), Some(&pay_form), None).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = call(&router, Method::GET, "/v1/wallets", Some(&pay_form), None).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "a list needs every wallet");
    let index = json!({"asset": "native"});
    let uri = format!("{}/indexes", read(one));
    let (status, _) = call(&router, Method::POST, &uri, Some(&pay_form), Some(index)).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "read only");

    // A third party's token, signed as the Node.js example does:
    // `jwt.sign({ sub, scopes }, "his/…", { algorithm: "HS256", keyid:
    // "hip/…", issuer: "hip/…", expiresIn: "15m", jwtid })`.
    let header = Header {
        kid: Some(key_id.clone()),
        ..Header::new(Algorithm::HS256)
    };
    let claims = json!({
        "sub": "customer-3",
        "scopes": packed(&read_one),
        "iat": now(),
        "exp": now() + 900,
        "iss": key_id,
        "jti": "3rdPartyJwt9Abcd",
    });
    let third_party =
        jsonwebtoken::encode(&header, &claims, &EncodingKey::from_secret(secret)).unwrap();
    let (status, _) = call(&router, Method::GET, &read(one), Some(&third_party), None).await;
    assert_eq!(status, StatusCode::OK, "a third party's HS256");

    // Refused: `alg: none`, an `EdDSA` header, another key's secret, no
    // `jti` or a malformed one.
    let part = |value: Value| URL_SAFE_NO_PAD.encode(value.to_string());
    let claims_part = part(claims.clone());
    let none = part(json!({"alg": "none", "typ": "JWT", "kid": key_id}));
    let eddsa = part(json!({"alg": "EdDSA", "typ": "JWT", "kid": key_id}));
    let signature = third_party.rsplit_once('.').expect("a signature").1;
    let other_secret = KeySecret::generate().unwrap();
    let other_key = EncodingKey::from_secret(other_secret.reveal().as_bytes());
    let with_jti = |jti: Option<&str>| {
        let mut claims = claims.clone();
        let fields = claims.as_object_mut().expect("an object");
        fields.remove("jti");
        if let Some(jti) = jti {
            fields.insert("jti".to_owned(), json!(jti));
        }
        jsonwebtoken::encode(&header, &claims, &EncodingKey::from_secret(secret)).unwrap()
    };
    for (refused, what) in [
        (format!("{none}.{claims_part}."), "alg: none"),
        (format!("{eddsa}.{claims_part}.{signature}"), "EdDSA"),
        (
            jsonwebtoken::encode(&header, &claims, &other_key).unwrap(),
            "another key's secret",
        ),
        (with_jti(None), "no jti"),
        (with_jti(Some("3rdPartyJwt9Abc")), "a 15-character jti"),
        (with_jti(Some("3rdPartyJwt0Abcd")), "a jti not base 58"),
    ] {
        let (status, error) = call(&router, Method::GET, &read(one), Some(&refused), None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{what}");
        assert!(
            error.get("reason").is_none(),
            "{what}: not genuine, {error}"
        );
    }

    // `POST /v1/session` signs no key's session: a key bearer is refused.
    let body = json!({"sub": "customer-2", "scopes": packed(&read_one), "ttl": 600});
    let (status, refused) = call(
        &router,
        Method::POST,
        "/v1/session",
        Some(&secret_text),
        Some(body),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{refused}");
    assert!(refused.get("token").is_none(), "{refused}");
    let (status, decoded) = call(&router, Method::GET, "/v1/session", Some(&pay_form), None).await;
    assert_eq!(
        (status, &decoded["kind"], &decoded["sub"]),
        (StatusCode::OK, &json!("key"), &json!("customer-1"))
    );

    // Narrowing only: wider than the key is refused.
    let forged = Claimed::new(
        client.clone(),
        session_id(),
        None,
        "com.hashinbox".parse().unwrap(),
        now(),
        600,
    );
    let forged = forged.to_jwt(secret);
    let (status, _) = call(&router, Method::GET, "/v1/networks", Some(&forged), None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "wider than its key");
    let unsigned = session.to_jwt(other_secret.reveal().as_bytes());
    let (status, _) = call(&router, Method::GET, &read(one), Some(&unsigned), None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "not its key's signature");
    let expired = Claimed::new(
        client.clone(),
        session_id(),
        None,
        read_one.parse().unwrap(),
        now() - 120,
        60,
    );
    let expired = expired.to_jwt(secret);
    let (status, error) = call(&router, Method::GET, &read(one), Some(&expired), None).await;
    assert_eq!(
        (status, &error["reason"]),
        (StatusCode::UNAUTHORIZED, &json!("session_expired")),
        "expired"
    );

    // Rotating the key refuses what it signed; the key keeps working.
    let rotate = format!("/v1/user/keys/{}/rotate", key_id.trim_start_matches("hip/"));
    let (status, _) = call(&router, Method::POST, &rotate, Some(&root_session), None).await;
    assert_eq!(status, StatusCode::OK);
    let (status, error) = call(&router, Method::GET, &read(one), Some(&pay_form), None).await;
    assert_eq!(
        (status, &error["reason"]),
        (StatusCode::UNAUTHORIZED, &json!("session_expired")),
        "invalidated"
    );
    let after = Claimed::new(
        client.clone(),
        session_id(),
        None,
        read_one.parse().unwrap(),
        now() + 1,
        600,
    );
    let after = after.to_jwt(secret);
    let (status, _) = call(&router, Method::GET, &read(one), Some(&after), None).await;
    assert_eq!(status, StatusCode::OK, "signed after the rotation");

    // Revoking it refuses the key itself.
    let revoke = format!("/v1/user/keys/{}", key_id.trim_start_matches("hip/"));
    let (status, _) = call(&router, Method::DELETE, &revoke, Some(&root_session), None).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, _) = call(&router, Method::GET, &read(one), Some(&after), None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "revoked");

    // Logging out everywhere refuses every session the user issued.
    let (status, _) = call(
        &router,
        Method::DELETE,
        "/v1/session?all=true",
        Some(&user_session),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, error) = call(&router, Method::GET, "/v1/user", Some(&user_session), None).await;
    assert_eq!(
        (status, &error["reason"]),
        (StatusCode::UNAUTHORIZED, &json!("session_expired")),
        "logged out everywhere"
    );
    let (status, _) = call(&router, Method::GET, "/v1/user", Some(&root_session), None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "the root session too");

    // Two-factor: on once confirmed; then a login needs a fresh code.
    // The sessions above are refused until the next second.
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    let (_, session) = call(
        &router,
        Method::POST,
        "/v1/session",
        None,
        Some(login(json!({}))),
    )
    .await;
    let session = session["token"].as_str().expect("a token").to_owned();
    let (status, started) = call(&router, Method::POST, "/v1/user/2fa", Some(&session), None).await;
    assert_eq!(status, StatusCode::CREATED, "{started}");
    assert!(
        started["uri"]
            .as_str()
            .is_some_and(|uri| uri.starts_with("otpauth://totp/"))
    );
    let id = user["user"]["id"].as_str().expect("an id").to_owned();
    let row = user_2fa::db::get(&mut db.conn().await.unwrap(), &id)
        .await
        .expect("a two-factor row");
    let step = now() / totp::STEP;
    let confirm = totp::code(&row.secret, step);
    let confirmed = (Method::POST, "/v1/user/2fa/confirm");
    let (status, _, _) = call_totp(&router, confirmed, Some(&session), Some(&confirm), None).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, required) = call(
        &router,
        Method::POST,
        "/v1/session",
        None,
        Some(login(json!({}))),
    )
    .await;
    assert_eq!(
        (status, &required["kind"], &required["reason"]),
        (
            StatusCode::UNAUTHORIZED,
            &json!("unauthenticated"),
            &json!("totp_required")
        )
    );
    let at = (Method::POST, "/v1/session");
    let replayed = Some(login(json!({})));
    let (status, _, replayed) =
        call_totp(&router, at.clone(), None, Some(&confirm), replayed).await;
    assert_eq!(
        (status, &replayed),
        (StatusCode::UNAUTHORIZED, &wrong),
        "a code once"
    );
    let fresh = totp::code(&row.secret, step + 1);
    let body = Some(login(json!({})));
    let (status, _, _) = call_totp(&router, at, None, Some(&fresh), body).await;
    assert_eq!(status, StatusCode::CREATED);
}

/// `method uri` as `token`'s, expecting `status`: the body.
async fn expect(
    router: &Router,
    (method, uri): (Method, &str),
    token: Option<&str>,
    body: Option<Value>,
    status: StatusCode,
) -> Value {
    let (got, body) = call(router, method.clone(), uri, token, body).await;
    assert_eq!(got, status, "{method} {uri}: {body}");
    body
}

/// The session `body` logs in with (expecting 201): its token and its
/// `amr`, as `GET /v1/session` reads it back.
async fn session_of(router: &Router, body: Value) -> (String, Value) {
    let created = expect(
        router,
        (Method::POST, "/v1/session"),
        None,
        Some(body),
        StatusCode::CREATED,
    );
    let token = created.await["token"].as_str().expect("a token").to_owned();
    let read = expect(
        router,
        (Method::GET, "/v1/session"),
        Some(&token),
        None,
        StatusCode::OK,
    );
    let amr = read.await["amr"].clone();
    (token, amr)
}

#[tokio::test(flavor = "multi_thread")]
async fn the_recovery_passphrase_its_logins_and_a_new_password() {
    let (router, db, _directory) = app().await;
    let root_session = root(&router).await;
    let root = Some(root_session.as_str());
    let version = (Method::GET, "/v1/version");
    let setup = expect(&router, version, None, None, StatusCode::OK).await;
    assert!(setup.get("missing_recovery").is_none(), "{setup}");

    // The secret setting: listed as set or not, never its value.
    let settings = (Method::GET, "/v1/settings");
    let secret_of = |listed: &Value| listed["settings"][1].clone();
    let listed = expect(&router, settings.clone(), root, None, StatusCode::OK).await;
    let secret = secret_of(&listed);
    assert_eq!(
        (&secret["key"], &secret["set"], &secret["updated_at"]),
        (&json!("recovery_passphrase"), &json!(false), &json!(null))
    );
    assert!(
        secret.get("value").is_none() && secret.get("default").is_none(),
        "{secret}"
    );

    // Written as 12 BIP39 words: anything else refused on `value`.
    let put = (Method::PUT, "/v1/settings/recovery_passphrase");
    let abandon = ["abandon"; 12].join(" ");
    for value in [
        json!("$argon2id$v=19$forged"),
        json!(abandon),
        json!("not twelve words"),
        json!(5),
    ] {
        let body = Some(json!({"value": value}));
        let bad = StatusCode::BAD_REQUEST;
        let refused = expect(&router, put.clone(), root, body, bad).await;
        let field = &refused["details"]["fields"][0]["field"];
        assert_eq!(field, &json!("value"), "{value}: {refused}");
    }

    // Created, then replaced: the old words end (their sessions do not).
    let words_of = |at: &Value| json!({"value": at});
    let old = Mnemonic::generate().expect("words").to_string();
    let ok = StatusCode::OK;
    let written = expect(&router, put.clone(), root, Some(words_of(&json!(old))), ok).await;
    assert_eq!(written["set"], json!(true), "{written}");
    assert!(
        written.get("value").is_none() && !written.to_string().contains(&old),
        "never the words: {written}"
    );
    let by_old = json!({"email": ROOT_EMAIL, "passphrase": old});
    let words = Mnemonic::generate().expect("words").to_string();
    expect(
        &router,
        put.clone(),
        root,
        Some(words_of(&json!(words))),
        ok,
    )
    .await;
    let kept = setting::recovery_passphrase(&mut db.conn().await.unwrap())
        .await
        .expect("a read")
        .expect("kept");
    assert!(
        kept.starts_with("$argon2id$") && !kept.contains(&words),
        "hashed"
    );
    let read = (Method::GET, "/v1/user");
    let unauthorized = StatusCode::UNAUTHORIZED;
    let login_at = (Method::POST, "/v1/session");
    let refused = expect(&router, login_at.clone(), None, Some(by_old), unauthorized).await;
    assert_eq!(refused["reason"], json!("wrong_credentials"));
    expect(&router, read, root, None, StatusCode::OK).await;
    let listed = expect(&router, settings.clone(), root, None, StatusCode::OK).await;
    let shown = secret_of(&listed);
    assert_eq!(shown["set"], json!(true));
    assert!(
        shown["updated_at"].as_i64().is_some_and(|at| at > 0),
        "{shown}"
    );

    // Removed by `null`: passphrase logins refused like wrong words; then
    // written again.
    let by_new = json!({"email": ROOT_EMAIL, "passphrase": words});
    let removed = expect(&router, put.clone(), root, Some(words_of(&json!(null))), ok).await;
    assert_eq!(removed["set"], json!(false), "{removed}");
    let off = expect(&router, login_at, None, Some(by_new), unauthorized).await;
    assert_eq!(off["reason"], json!("wrong_credentials"));
    let listed = expect(&router, settings.clone(), root, None, StatusCode::OK).await;
    assert_eq!(
        (
            &secret_of(&listed)["set"],
            &secret_of(&listed)["updated_at"]
        ),
        (&json!(false), &json!(null))
    );
    let words = Mnemonic::generate().expect("words").to_string();
    expect(
        &router,
        put.clone(),
        root,
        Some(words_of(&json!(words))),
        ok,
    )
    .await;
    let listed = expect(&router, settings, root, None, StatusCode::OK).await;
    assert_eq!(secret_of(&listed)["set"], json!(true));
    assert!(
        !listed.to_string().contains("$argon2id$") && !listed.to_string().contains(&words),
        "never the hash or the words: {listed}"
    );

    // It signs in as any user, typed any case and spacing.
    let other = json!({"email": "b@example.com", "name": "b", "password": "password b"});
    expect(
        &router,
        (Method::POST, "/v1/users"),
        root,
        Some(other),
        StatusCode::CREATED,
    )
    .await;
    let b = json!({"email": "b@example.com", "password": "password b"});
    let (b_session, _) = session_of(&router, b).await;
    let body = Some(words_of(&json!(null)));
    let denied = expect(&router, put, Some(&b_session), body, StatusCode::FORBIDDEN).await;
    assert_eq!(denied["reason"], json!("missing_scope"), "not the root");
    let typed = format!(
        "  {}  ",
        words.to_uppercase().replace(
            ' ', "
 "
        )
    );
    let by_words = json!({"email": "b@example.com", "passphrase": typed});
    let (_, amr) = session_of(&router, by_words).await;
    assert_eq!(amr, json!(["passphrase"]));
    let (_, amr) = session_of(&router, login(json!({}))).await;
    assert_eq!(amr, json!(["pwd"]));

    // Wrong words, unknown email, both credentials: refused alike.
    let wrong = login(json!({"password": "not it"}));
    let session = (Method::POST, "/v1/session");
    let wrong = expect(&router, session.clone(), None, Some(wrong), unauthorized).await;
    assert_eq!(wrong["reason"], json!("wrong_credentials"));
    let valid_other = "legal winner thank year wave sausage worth useful legal winner thank yellow";
    for (email, passphrase) in [
        (ROOT_EMAIL, valid_other),
        (ROOT_EMAIL, "not twelve words"),
        ("nobody@example.com", words.as_str()),
    ] {
        let body = json!({"email": email, "passphrase": passphrase});
        let refused = expect(&router, session.clone(), None, Some(body), unauthorized).await;
        assert_eq!(refused, wrong, "{email} {passphrase}");
    }
    let both = login(json!({"passphrase": words}));
    expect(
        &router,
        session.clone(),
        None,
        Some(both),
        StatusCode::BAD_REQUEST,
    )
    .await;

    // Two-factor still applies to it.
    let two_factor = (Method::POST, "/v1/user/2fa");
    expect(&router, two_factor, root, None, StatusCode::CREATED).await;
    let user = expect(
        &router,
        (Method::GET, "/v1/user"),
        root,
        None,
        StatusCode::OK,
    )
    .await;
    let id = user["user"]["id"].as_str().expect("an id").to_owned();
    let row = user_2fa::db::get(&mut db.conn().await.unwrap(), &id)
        .await
        .expect("a two-factor row");
    let step = now() / totp::STEP;
    let confirm = totp::code(&row.secret, step);
    let confirmed = (Method::POST, "/v1/user/2fa/confirm");
    let (status, _, _) = call_totp(&router, confirmed, root, Some(&confirm), None).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let by_words = json!({"email": ROOT_EMAIL, "passphrase": words});
    let required = expect(&router, session, None, Some(by_words.clone()), unauthorized).await;
    assert_eq!(required["reason"], json!("totp_required"));
    let code = totp::code(&row.secret, step + 1);
    let at = (Method::POST, "/v1/session");
    let (status, _, coded) = call_totp(&router, at, None, Some(&code), Some(by_words)).await;
    assert_eq!(status, StatusCode::CREATED, "{coded}");
    let recovered = coded["token"].as_str().expect("a token").to_owned();
    let read = (Method::GET, "/v1/session");
    let amr = expect(&router, read, Some(&recovered), None, StatusCode::OK).await;
    assert_eq!(amr["amr"], json!(["passphrase", "otp"]));

    // A new password, the current one not asked: every other session ends,
    // the answer is a fresh one.
    let update = (Method::PUT, "/v1/user");
    let short = Some(json!({"password": "short"}));
    let recovered = Some(recovered.as_str());
    expect(
        &router,
        update.clone(),
        recovered,
        short,
        StatusCode::BAD_REQUEST,
    )
    .await;
    let new = Some(json!({"password": "a new password"}));
    let changed = expect(&router, update, recovered, new, StatusCode::OK).await;
    let changed = changed["token"].as_str().expect("a token").to_owned();
    let read = (Method::GET, "/v1/user");
    for ended in [root, recovered] {
        let error = expect(&router, read.clone(), ended, None, unauthorized).await;
        assert_eq!(error["reason"], json!("session_expired"));
    }
    expect(&router, read, Some(&changed), None, StatusCode::OK).await;
    let session = (Method::POST, "/v1/session");
    let old = expect(
        &router,
        session.clone(),
        None,
        Some(login(json!({}))),
        unauthorized,
    )
    .await;
    assert_eq!(old["reason"], json!("wrong_credentials"));
    let new = login(json!({"password": "a new password"}));
    let right = expect(&router, session, None, Some(new), unauthorized).await;
    assert_eq!(
        right["reason"],
        json!("totp_required"),
        "the new password is right"
    );
}

/// The routes anyone may call.
const PUBLIC: [(&str, &str); 5] = [
    ("get", "/health"),
    ("get", "/openapi.json"),
    ("get", "/v1/version"),
    ("post", "/v1/session"),
    ("post", "/v1/users"),
];

/// Every operation of the OpenAPI document: its method, path and
/// security scopes (`None`: no `security`).
fn operations() -> Vec<(String, String, Option<Vec<String>>)> {
    let document = serde_json::to_value(api::openapi()).expect("the document");
    let paths = document["paths"].as_object().cloned().unwrap_or_default();
    let mut operations = Vec::new();
    for (path, item) in paths {
        for (method, operation) in item.as_object().cloned().unwrap_or_default() {
            let security = operation["security"].as_array().map(|security| {
                let scopes = security.iter().filter_map(|each| each["bearer"].as_array());
                let scopes = scopes.flatten().filter_map(Value::as_str);
                scopes.map(str::to_owned).collect()
            });
            operations.push((method, path.clone(), security));
        }
    }
    operations
}

#[tokio::test(flavor = "multi_thread")]
async fn every_route_but_the_public_ones_is_guarded() {
    let (router, _db, _directory) = app().await;
    root(&router).await;
    let body = login(json!({"scopes": {}}));
    let (status, none) = call(&router, Method::POST, "/v1/session", None, Some(body)).await;
    assert_eq!(status, StatusCode::CREATED, "{none}");
    let none = none["token"].as_str().expect("a token").to_owned();
    let mut guarded = 0;
    for (method, path, security) in operations() {
        // Every path parameter `1`, which each of them parses.
        let steps = path.split('/');
        let steps: Vec<&str> = steps
            .map(|step| if step.starts_with('{') { "1" } else { step })
            .collect();
        let uri = steps.join("/");
        let method_of = Method::from_bytes(method.to_uppercase().as_bytes()).expect("a method");
        let public = PUBLIC.contains(&(method.as_str(), path.as_str()));
        if public && path != "/v1/users" {
            continue;
        }
        let security = security.unwrap_or_else(|| panic!("{method} {path}: no security"));
        let (status, body) = call(&router, method_of.clone(), &uri, None, None).await;
        assert_eq!(
            status,
            StatusCode::UNAUTHORIZED,
            "{method} {path} unauthenticated: {body}"
        );
        let (status, body) = call(&router, method_of, &uri, Some(&none), None).await;
        if security.is_empty() {
            // A two-factor change without `X-Totp`: 401 `totp_required`.
            let coded = body["reason"] == json!("totp_required");
            assert!(
                coded || ![StatusCode::UNAUTHORIZED, StatusCode::FORBIDDEN].contains(&status),
                "{method} {path}: any session: {status} {body}"
            );
        } else {
            assert_eq!(
                status,
                StatusCode::FORBIDDEN,
                "{method} {path} without scopes: {body}"
            );
        }
        guarded += 1;
    }
    assert!(guarded > 40, "{guarded} guarded routes");
    let paths: Vec<(String, String)> = operations()
        .into_iter()
        .map(|(method, path, _)| (method, path))
        .collect();
    let new = ("put".to_owned(), "/v1/user".to_owned());
    assert!(paths.contains(&new), "{new:?} is guarded");
    for removed in ["/v1/user/password", "/v1/recovery"] {
        assert!(!paths.iter().any(|(_, path)| path == removed), "{removed}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_public_route_refuses_a_bad_token_and_answers_without_one() {
    let (router, _db, _directory) = app().await;
    let (status, body) = call(&router, Method::GET, "/v1/version", None, None).await;
    assert_eq!(status, StatusCode::OK, "no token: {body}");
    for (method, path) in PUBLIC {
        let method = Method::from_bytes(method.to_uppercase().as_bytes()).expect("a method");
        let (status, body) = call(&router, method, path, Some("not-a-token"), None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{path}: {body}");
    }
}

/// `template` (a `require!`'s) with each `{placeholder}` a sample id.
fn sample(template: &str) -> String {
    let mut filled = String::new();
    let mut rest = template;
    while let Some((head, tail)) = rest.split_once('{') {
        filled.push_str(head);
        rest = tail.split_once('}').map_or("", |(_, after)| after);
        filled.push_str("ethereum.mainnet.0xabc");
    }
    filled + rest
}

#[test]
fn every_openapi_scope_is_known() {
    for (method, path, security) in operations() {
        for scope in security.unwrap_or_default() {
            let concrete = sample(&scope);
            let parsed: scope::Scope = concrete
                .parse()
                .unwrap_or_else(|error| panic!("{scope}: {error}"));
            assert!(
                HASHINBOX.knows(&parsed),
                "{method} {path}: {scope} is not known"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_setting_round_trips_is_checked_and_shows_in_the_version() {
    let (router, _db, _directory) = app().await;
    let (status, version) = call(&router, Method::GET, "/v1/version", None, None).await;
    assert_eq!(status, StatusCode::OK, "{version}");
    assert_eq!(version["missing_root"], json!(true));
    assert_eq!(version["settings"], json!({"instance": "hashinbox"}));
    let token = root(&router).await;
    let token = Some(token.as_str());

    let (status, listed) = call(&router, Method::GET, "/v1/settings", token, None).await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    let instance = &listed["settings"][0];
    assert_eq!(instance["key"], json!("instance"));
    assert_eq!(instance["value"], json!("hashinbox"));
    assert_eq!(instance["default"], json!("hashinbox"));
    assert_eq!(instance["public"], json!(true));
    assert_eq!(instance["type"], json!("String"));
    assert!(
        instance["description"]
            .as_str()
            .is_some_and(|text| text.starts_with("The instance's name")),
        "{instance}"
    );

    let put = |value: Value| Some(json!({ "value": value }));
    let uri = "/v1/settings/instance";
    let (status, written) = call(&router, Method::PUT, uri, token, put(json!("acme"))).await;
    assert_eq!(status, StatusCode::OK, "{written}");
    assert_eq!(written["value"], json!("acme"));
    assert_eq!(written["default"], json!("hashinbox"));
    let (_, listed) = call(&router, Method::GET, "/v1/settings", token, None).await;
    assert_eq!(listed["settings"][0]["value"], json!("acme"));
    let (_, version) = call(&router, Method::GET, "/v1/version", None, None).await;
    assert_eq!(version["settings"], json!({"instance": "acme"}));
    assert_eq!(version.get("missing_root"), None, "{version}");

    for refused in [json!(""), json!("x".repeat(65)), json!(5)] {
        let (status, body) = call(&router, Method::PUT, uri, token, put(refused.clone())).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{refused}: {body}");
    }
    let unknown = "/v1/settings/nope";
    let (status, body) = call(&router, Method::PUT, unknown, token, put(json!("a"))).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(body.to_string().contains("no setting nope"), "{body}");
    let (_, listed) = call(&router, Method::GET, "/v1/settings", token, None).await;
    assert_eq!(
        listed["settings"][0]["value"],
        json!("acme"),
        "kept after refusals"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_network_is_created_with_the_full_networks_scope_only() {
    let (router, _db, _directory) = app().await;
    root(&router).await;
    let scoped = |scopes: &str| login(json!({ "scopes": packed(scopes) }));
    let body = scoped("com.hashinbox.networks:read com.hashinbox.networks.endpoints");
    let (status, read) = call(&router, Method::POST, "/v1/session", None, Some(body)).await;
    assert_eq!(status, StatusCode::CREATED, "{read}");
    let read = read["token"].as_str().expect("a token").to_owned();
    let new = json!({
        "chain": "bitcoin", "network": "regtest", "chain_id": null, "testnet": true,
        "block_time_ms": 600_000, "confirmations": 1,
        "native": {"ticker": "BTC", "decimals": 8},
    });
    let (status, body) = call(
        &router,
        Method::POST,
        "/v1/networks",
        Some(&read),
        Some(new),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(body["reason"], "missing_scope", "{body}");
    assert_eq!(
        body["details"]["metadata"]["scope"],
        "com.hashinbox.networks"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_session_holds_what_its_scopes_depend_on() {
    let (router, _db, _directory) = app().await;
    root(&router).await;
    let body = login(json!({ "scopes": packed("com.hashinbox.triggers:read") }));
    let (status, issued) = call(&router, Method::POST, "/v1/session", None, Some(body)).await;
    assert_eq!(status, StatusCode::CREATED, "{issued}");
    let token = issued["token"].as_str().expect("a token").to_owned();
    let (status, session) = call(&router, Method::GET, "/v1/session", Some(&token), None).await;
    assert_eq!(status, StatusCode::OK, "{session}");
    assert_eq!(
        session["scopes"],
        json!({"com.hashinbox": ["jobs:read", "triggers:read", "wallets:read"]})
    );
    let (status, _) = call(&router, Method::GET, "/v1/wallets", Some(&token), None).await;
    assert_eq!(status, StatusCode::OK, "triggers:read reads wallets");
    let new = json!({"chain": "bitcoin", "network": "regtest", "address": "alice"});
    let (status, body) = call(
        &router,
        Method::POST,
        "/v1/wallets",
        Some(&token),
        Some(new),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(
        body["details"]["metadata"]["scope"],
        "com.hashinbox.wallets"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_login_is_validated_before_its_user_is_read() {
    let (router, _db, _directory) = app().await;
    // No such user and a wrong password: read, it answers 401. An unknown
    // scope is refused first, by the request's `validate`.
    let body = json!({
        "email": "nobody@example.com",
        "password": "not it",
        "scopes": {"com.hashinbox": ["nothing:read"]},
    });
    let (status, refused) = call(&router, Method::POST, "/v1/session", None, Some(body)).await;
    assert_eq!(
        (status, &refused["details"]["fields"][0]["field"]),
        (StatusCode::BAD_REQUEST, &json!("scopes")),
        "{refused}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn two_factor_codes_travel_in_x_totp() {
    let (router, db, _directory) = app().await;
    let root_session = root(&router).await;
    let root = Some(root_session.as_str());
    expect(
        &router,
        (Method::POST, "/v1/user/2fa"),
        root,
        None,
        StatusCode::CREATED,
    )
    .await;
    let user = expect(
        &router,
        (Method::GET, "/v1/user"),
        root,
        None,
        StatusCode::OK,
    )
    .await;
    let id = user["user"]["id"].as_str().expect("an id").to_owned();
    let row = user_2fa::db::get(&mut db.conn().await.unwrap(), &id)
        .await
        .expect("a two-factor row");
    let step = now() / totp::STEP;
    let code = |step: i64| totp::code(&row.secret, step);
    let reason = |body: &Value| body["reason"].as_str().unwrap_or_default().to_owned();
    let unauthorized = StatusCode::UNAUTHORIZED;

    // Each route: no code, a wrong one, the right one.
    let confirm = (Method::POST, "/v1/user/2fa/confirm");
    let login_at = (Method::POST, "/v1/session");
    let stop = (Method::DELETE, "/v1/user/2fa");
    let cases = [
        (confirm, root, None, code(step - 1), StatusCode::NO_CONTENT),
        (
            login_at,
            None,
            Some(login(json!({}))),
            code(step),
            StatusCode::CREATED,
        ),
        (stop, root, None, code(step + 1), StatusCode::NO_CONTENT),
    ];
    for (at, token, body, right, status) in cases {
        let what = format!("{} {}", at.0, at.1);
        let (got, _, refused) = call_totp(&router, at.clone(), token, None, body.clone()).await;
        assert_eq!(
            (got, reason(&refused)),
            (unauthorized, "totp_required".into()),
            "{what}"
        );
        let wrong = Some("abcdef");
        let (got, _, refused) = call_totp(&router, at.clone(), token, wrong, body.clone()).await;
        let wrong_credentials = "wrong_credentials".into();
        assert_eq!(
            (got, reason(&refused)),
            (unauthorized, wrong_credentials),
            "{what}"
        );
        let (got, _, done) = call_totp(&router, at, token, Some(&right), body).await;
        assert_eq!(got, status, "{what}: {done}");
    }
}

/// As two servers on one Postgres may get them.
#[tokio::test(flavor = "multi_thread")]
async fn of_two_requests_at_once_one_makes_the_root_and_one_uses_the_code() {
    let (router, db, _directory) = app().await;
    let create = |email: &str| {
        let body = json!({"email": email, "name": "root", "password": ROOT_PASSWORD});
        call(&router, Method::POST, "/v1/users", None, Some(body))
    };
    let (one, other) = tokio::join!(create("a@example.com"), create("b@example.com"));
    let created = [&one, &other].map(|(status, _)| *status == StatusCode::CREATED);
    assert!(created[0] != created[1], "{one:?} {other:?}");
    let (_, root) = if created[0] { one } else { other };
    let (session, id) = (root["token"].as_str(), root["user"]["id"].as_str().unwrap());

    let (status, _) = call(&router, Method::POST, "/v1/user/2fa", session, None).await;
    assert_eq!(status, StatusCode::CREATED);
    let row = user_2fa::db::get(&mut db.conn().await.unwrap(), id).await;
    let code = totp::code(&row.unwrap().secret, now() / totp::STEP);
    let confirm = || {
        let at = (Method::POST, "/v1/user/2fa/confirm");
        call_totp(&router, at, session, Some(&code), None)
    };
    let (one, other) = tokio::join!(confirm(), confirm());
    let used = [&one, &other].map(|(status, ..)| *status == StatusCode::NO_CONTENT);
    assert!(used[0] != used[1], "{one:?} {other:?}");

    // A login's code still being used by another: waited for, then refused.
    let mut conn = db.conn().await.unwrap();
    let row = user_2fa::db::get(&mut conn, id).await.unwrap();
    let next = row.last_step.unwrap() + 1;
    let code = totp::code(&row.secret, next);
    let email = root["user"]["email"].clone();
    let late = dsql::begin(&mut conn, async |tx| {
        assert_eq!(user_2fa::db::use_step(tx, &row, next, 0).await?, 1);
        let router = router.clone();
        let late = tokio::spawn(async move {
            let body = json!({"email": email, "password": ROOT_PASSWORD});
            let at = (Method::POST, "/v1/session");
            call_totp(&router, at, None, Some(&code), Some(body)).await
        });
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        Ok::<_, diesel::result::Error>(late)
    });
    let (status, _, refused) = late.await.unwrap().await.unwrap();
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{refused}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_login_session_past_half_its_ttl_is_renewed_in_x_session() {
    let (router, db, _directory) = app().await;
    let root_session = root(&router).await;
    let user = expect(
        &router,
        (Method::GET, "/v1/user"),
        Some(&root_session),
        None,
        StatusCode::OK,
    )
    .await;
    let id = user["user"]["id"].as_str().expect("an id");
    let user = crate::models::user::db::get(&mut db.conn().await.unwrap(), id)
        .await
        .expect("the user");
    let issued = |age: i64, amr: Vec<Amr>| {
        let scopes = user.scopes.clone();
        sessions::issue(&user, session_id(), scopes, 100, amr, now() - age).0
    };
    let app = &router;
    let read = |token: String| async move {
        let at = (Method::GET, "/v1/session");
        call_totp(app, at, Some(&token), None, None).await
    };

    // Past half: renewed, same user, scopes and `amr`, the same length.
    let old = issued(60, vec![Amr::Pwd, Amr::Otp]);
    let (status, headers, before) = read(old.clone()).await;
    assert_eq!(status, StatusCode::OK, "{before}");
    let renewed = headers["x-session"].to_str().expect("text").to_owned();
    assert_eq!(claims(&renewed)["jti"], claims(&old)["jti"], "same id");
    let (status, headers, after) = read(renewed).await;
    assert_eq!(status, StatusCode::OK, "{after}");
    assert!(headers.get("x-session").is_none(), "fresh");
    for field in ["user", "scopes", "amr", "kind"] {
        assert_eq!(after[field], before[field], "{field}");
    }
    let (issued_at, expires_at) = (after["issued_at"].as_i64(), after["expires_at"].as_i64());
    assert!(issued_at.is_some_and(|at| at >= now() - 1), "{after}");
    assert_eq!(
        expires_at.zip(issued_at).map(|(exp, iat)| exp - iat),
        Some(100)
    );

    // Not before half, not on a 401.
    let (_, headers, _) = read(issued(40, vec![Amr::Pwd])).await;
    assert!(headers.get("x-session").is_none(), "before half");
    let confirm = (Method::POST, "/v1/user/2fa/confirm");
    let (status, headers, _) = call_totp(&router, confirm, Some(&old), None, None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert!(headers.get("x-session").is_none(), "a 401");

    // Never a key's session, however old.
    let new_key = json!({"name": "shop", "scopes": packed("com.hashinbox.wallets")});
    let at = (Method::POST, "/v1/user/keys");
    let created = expect(
        &router,
        at,
        Some(&root_session),
        Some(new_key),
        StatusCode::CREATED,
    );
    let created = created.await;
    let secret = created["secret"].as_str().expect("a secret");
    let key_id = created["key"]["id"].as_str().expect("an id");
    let scopes = "com.hashinbox.wallets".parse().unwrap();
    let key_session = Claimed::new(
        Client::Key(key_id.into()),
        session_id(),
        None,
        scopes,
        now() - 90,
        100,
    );
    let (status, headers, body) = read(key_session.to_jwt(secret.as_bytes())).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(headers.get("x-session").is_none(), "a key's");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sessions_log_rows_carry_its_id_user_method_and_path() {
    use tracing::instrument::WithSubscriber as _;

    let (router, db, _directory) = app().await;
    let token = root(&router).await;
    let put = Some(json!({"value": "acme"}));
    let uri = "/v1/settings/instance";
    let dispatch = super::routes::subscriber(&db, crate::usecase::logs::feed());
    let (status, written) = call(&router, Method::PUT, uri, Some(&token), put)
        .with_subscriber(dispatch)
        .await;
    assert_eq!(status, StatusCode::OK, "{written}");
    let at = "/v1/logs?target=setting.changed";
    let logs = super::support::until("the row stored", || async {
        let (_, listed) = call(&router, Method::GET, at, Some(&token), None).await;
        let logs = listed["logs"].as_array().cloned().unwrap_or_default();
        (!logs.is_empty()).then_some(logs).ok_or(listed.to_string())
    })
    .await;
    let (fields, session) = (&logs[0]["fields"], claims(&token));
    assert_eq!(fields["session"], session["jti"], "{fields}");
    assert_eq!(fields["user"], session["sub"], "{fields}");
    assert_eq!(fields["sub"], session["sub"], "{fields}");
    assert_eq!(fields["method"], "PUT", "{fields}");
    assert_eq!(fields["path"], "/v1/settings/{key}", "{fields}");
    assert_eq!(fields["key"], "instance", "the event's own field first");
}
