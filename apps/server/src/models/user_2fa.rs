//! `user_2fa`: a user's TOTP (RFC 6238, `crypto::totp`): on once its first
//! code is confirmed, each code used once (`last_step`).

use diesel::prelude::*;

use crypto::totp;

use super::schema::user_2fa;

/// One `user_2fa` row.
#[derive(Clone, Debug, Queryable, Selectable)]
#[diesel(table_name = user_2fa)]
pub(crate) struct User2fa {
    /// Its user.
    pub(crate) user_id: String,
    /// The TOTP secret, 20 bytes, kept plain.
    pub(crate) secret: Vec<u8>,
    /// Unix ms its first code was entered; `None`: not on yet.
    pub(crate) confirmed_at: Option<i64>,
    /// The step of the last code used.
    pub(crate) last_step: Option<i64>,
    /// Unix ms.
    pub(crate) created_at: i64,
}

impl User2fa {
    /// The step `code` is at `now` (Unix ms), not used before; `None`
    /// when it is wrong or replayed.
    pub(crate) fn step_of(&self, code: &str, now: i64) -> Option<i64> {
        totp::verify(&self.secret, code, now.div_euclid(1000), self.last_step)
    }
}

/// The `user_2fa` table's statements.
pub(crate) mod db {
    #[allow(clippy::wildcard_imports, reason = "the model file's own items")]
    use super::*;
    use diesel::upsert::excluded;
    use dsql::{Conn, prelude::RunQueryDsl};

    use crate::db::coalesce;

    /// User `user_id`'s TOTP; not found when none.
    pub(crate) async fn get(conn: &mut Conn, user_id: &str) -> QueryResult<User2fa> {
        user_2fa::table
            .find(user_id)
            .select(User2fa::as_select())
            .first(conn)
            .await
    }

    /// Keeps `row`, replacing its user's unconfirmed one; how many: 0 when
    /// a confirmed one is kept.
    pub(crate) async fn upsert(conn: &mut Conn, row: &User2fa) -> QueryResult<usize> {
        use diesel::query_dsl::methods::FilterDsl as _;

        diesel::insert_into(user_2fa::table)
            .values((
                user_2fa::user_id.eq(&row.user_id),
                user_2fa::secret.eq(&row.secret),
                user_2fa::confirmed_at.eq(row.confirmed_at),
                user_2fa::last_step.eq(row.last_step),
                user_2fa::created_at.eq(row.created_at),
            ))
            .on_conflict(user_2fa::user_id)
            .do_update()
            .set((
                user_2fa::secret.eq(excluded(user_2fa::secret)),
                user_2fa::confirmed_at.eq(excluded(user_2fa::confirmed_at)),
                user_2fa::last_step.eq(excluded(user_2fa::last_step)),
                user_2fa::created_at.eq(excluded(user_2fa::created_at)),
            ))
            .filter(user_2fa::confirmed_at.is_null())
            .execute(conn)
            .await
    }

    /// Records that `row`'s user used the code of `step`, confirming it at
    /// `at` (Unix ms) if not yet; how many: 0 when that step or a later one
    /// is used already, or the secret is another by now. One statement, so a
    /// code sent twice at once is used once.
    pub(crate) async fn use_step(
        conn: &mut Conn,
        row: &User2fa,
        step: i64,
        at: i64,
    ) -> QueryResult<usize> {
        diesel::update(user_2fa::table.find(&row.user_id))
            .filter(user_2fa::secret.eq(&row.secret))
            .filter(
                user_2fa::last_step
                    .is_null()
                    .or(user_2fa::last_step.lt(step)),
            )
            .set((
                user_2fa::last_step.eq(step),
                user_2fa::confirmed_at.eq(coalesce(user_2fa::confirmed_at, at).nullable()),
            ))
            .execute(conn)
            .await
    }

    /// Deletes user `user_id`'s TOTP; how many.
    pub(crate) async fn delete(conn: &mut Conn, user_id: &str) -> QueryResult<usize> {
        diesel::delete(user_2fa::table.find(user_id))
            .execute(conn)
            .await
    }
}
