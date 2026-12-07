//! [`Decimal`] as a diesel column type (feature `diesel`): canonical text on
//! SQLite (feature `sqlite`), which has no exact numeric type (its numeric
//! affinity rounds through a float); `NUMERIC` on Postgres (feature `pg`).
//!
//! SQL compares text as text: on SQLite, never `ORDER BY`, `<` or `SUM` such
//! a column in SQL. Compare in Rust; add with an exact aggregate.

use diesel::{
    deserialize::{self, FromSql},
    serialize::{self, Output, ToSql},
    sql_types::HasSqlType,
};

/// An exact amount column; its Rust value is [`crate::Decimal`]. Not
/// `Foldable`: diesel's `sum` would add through a float on SQLite.
#[derive(
    Clone, Copy, Debug, Default, diesel::sql_types::SqlType, diesel::query_builder::QueryId,
)]
pub struct Amount;

#[cfg(feature = "sqlite")]
mod sqlite {
    use diesel::sqlite::{Sqlite, SqliteType, SqliteValue};

    use super::{Amount, FromSql, HasSqlType, Output, ToSql, deserialize, serialize};

    impl HasSqlType<Amount> for Sqlite {
        fn metadata(_lookup: &mut ()) -> SqliteType {
            SqliteType::Text
        }
    }

    /// Its canonical text.
    impl ToSql<Amount, Sqlite> for crate::Decimal {
        fn to_sql<'b>(&'b self, out: &mut Output<'b, '_, Sqlite>) -> serialize::Result {
            out.set_value(self.to_string());
            Ok(serialize::IsNull::No)
        }
    }

    impl FromSql<Amount, Sqlite> for crate::Decimal {
        fn from_sql(value: SqliteValue<'_, '_, '_>) -> deserialize::Result<Self> {
            let text = <String as FromSql<diesel::sql_types::Text, Sqlite>>::from_sql(value)?;
            Ok(text.parse()?)
        }
    }
}

#[cfg(feature = "pg")]
mod pg {
    use diesel::{
        pg::{Pg, PgTypeMetadata, PgValue},
        sql_types::Numeric,
    };

    use super::{Amount, FromSql, HasSqlType, Output, ToSql, deserialize, serialize};

    impl HasSqlType<Amount> for Pg {
        fn metadata(lookup: &mut Self::MetadataLookup) -> PgTypeMetadata {
            <Self as HasSqlType<Numeric>>::metadata(lookup)
        }
    }

    impl ToSql<Amount, Pg> for crate::Decimal {
        fn to_sql<'b>(&'b self, out: &mut Output<'b, '_, Pg>) -> serialize::Result {
            <bigdecimal::BigDecimal as ToSql<Numeric, Pg>>::to_sql(&self.0, &mut out.reborrow())
        }
    }

    impl FromSql<Amount, Pg> for crate::Decimal {
        fn from_sql(value: PgValue<'_>) -> deserialize::Result<Self> {
            let numeric = <bigdecimal::BigDecimal as FromSql<Numeric, Pg>>::from_sql(value)?;
            Ok(numeric.to_plain_string().parse()?)
        }
    }
}
