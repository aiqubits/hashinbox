//! Diesel's view of `init.lite.sql` and `init.pg.sql`, written by hand to match
//! them; `Db::open` executes the build's on an empty database, nothing here
//! creates a table.

diesel::table! {
    block (id) {
        id -> Text,
        chain -> Text,
        network -> Text,
        position -> BigInt,
        height -> BigInt,
        hash -> Binary,
        parent -> Nullable<Text>,
        parent_position -> Nullable<BigInt>,
        parent_hash -> Nullable<Binary>,
        timestamp -> Nullable<BigInt>,
    }
}

diesel::table! {
    #[sql_name = "transaction"]
    transactions (id) {
        id -> Text,
        block -> Nullable<Text>,
        chain -> Text,
        network -> Text,
        txid -> Text,
        order -> Nullable<BigInt>,
        state -> Integer,
        reason -> Nullable<Text>,
        bytes -> Binary,
        broadcasted_at -> Nullable<BigInt>,
        position -> Nullable<BigInt>,
    }
}

diesel::table! {
    leg (id) {
        id -> Text,
        block -> Nullable<Text>,
        transaction -> Nullable<Text>,
        leg_index -> BigInt,
        kind -> Integer,
        address -> Text,
        asset -> Text,
        amount -> dsql::sql_types::Amount,
        coin_txid -> Nullable<Text>,
        coin_index -> Nullable<BigInt>,
        wallet_index_id -> Text,
        position -> Nullable<BigInt>,
        seq -> Nullable<BigInt>,
        total -> Nullable<dsql::sql_types::Amount>,
        total_received -> Nullable<dsql::sql_types::Amount>,
        total_sent -> Nullable<dsql::sql_types::Amount>,
        archived_at -> Nullable<BigInt>,
        amount_usd -> Nullable<dsql::sql_types::Amount>,
        total_received_usd -> Nullable<dsql::sql_types::Amount>,
        total_sent_usd -> Nullable<dsql::sql_types::Amount>,
    }
}

diesel::table! {
    wallet (id) {
        id -> Text,
        chain -> Text,
        network -> Text,
        address -> Text,
        curve -> Nullable<Text>,
        secret -> Nullable<Binary>,
        tags -> Text,
        external_id -> Nullable<Text>,
    }
}

diesel::table! {
    wallet_index (id) {
        id -> Text,
        wallet_id -> Text,
        asset -> Text,
        requested_from -> BigInt,
        birthday -> BigInt,
        indexed_at -> Nullable<BigInt>,
        state -> Integer,
        reason -> Nullable<Text>,
    }
}

diesel::table! {
    network (chain, name) {
        chain -> Text,
        #[sql_name = "network"]
        name -> Text,
        chain_id -> Nullable<Text>,
        testnet -> Bool,
        enabled -> Bool,
        block_time_ms -> BigInt,
        confirmations -> BigInt,
        max_depth -> Nullable<BigInt>,
        explorer_address -> Nullable<Text>,
        explorer_transaction -> Nullable<Text>,
        settings -> Text,
    }
}

diesel::table! {
    network_asset (chain, network, asset) {
        chain -> Text,
        network -> Text,
        asset -> Text,
        kind -> Text,
        contract -> Nullable<Text>,
        ticker -> Text,
        decimals -> BigInt,
        display_decimals -> Nullable<BigInt>,
    }
}

diesel::table! {
    network_finality (chain, network) {
        chain -> Text,
        network -> Text,
        position -> BigInt,
        hash -> Binary,
    }
}

diesel::table! {
    network_index (chain, network) {
        chain -> Text,
        network -> Text,
        tip -> BigInt,
        confirmed -> Nullable<BigInt>,
        indexed -> Nullable<BigInt>,
        checked_at -> Nullable<BigInt>,
        blocks -> BigInt,
        reorgs -> BigInt,
        failures -> BigInt,
    }
}

diesel::table! {
    /// Read-only view `transaction_with_legs`: a `transaction` row and its
    /// legs as a JSON array.
    transaction_with_legs (id) {
        id -> Text,
        block -> Nullable<Text>,
        chain -> Text,
        network -> Text,
        txid -> Text,
        order -> Nullable<BigInt>,
        state -> Integer,
        reason -> Nullable<Text>,
        bytes -> Binary,
        broadcasted_at -> Nullable<BigInt>,
        position -> Nullable<BigInt>,
        legs -> Text,
    }
}

diesel::table! {
    /// Read-only view `wallet_index_with_balance`: a `wallet_index` row with
    /// its wallet's chain, network, address and tags, progress and balances.
    wallet_index_with_balance (id) {
        id -> Text,
        wallet_id -> Text,
        asset -> Text,
        requested_from -> BigInt,
        birthday -> BigInt,
        indexed_at -> Nullable<BigInt>,
        state -> Integer,
        reason -> Nullable<Text>,
        chain -> Text,
        network -> Text,
        address -> Text,
        tags -> Text,
        keyed -> Bool,
        indexed_through -> Nullable<BigInt>,
        behind_tip -> Nullable<BigInt>,
        finality_at -> Nullable<BigInt>,
        balance_confirmed -> Nullable<dsql::sql_types::Amount>,
        balance_confirmed_received -> Nullable<dsql::sql_types::Amount>,
        balance_confirmed_sent -> Nullable<dsql::sql_types::Amount>,
        balance_confirmed_received_usd -> Nullable<dsql::sql_types::Amount>,
        balance_confirmed_sent_usd -> Nullable<dsql::sql_types::Amount>,
        balance_confirmed_spendable -> Nullable<dsql::sql_types::Amount>,
        balance_pending -> Nullable<dsql::sql_types::Amount>,
    }
}

diesel::table! {
    q (id) {
        id -> BigInt,
        topic -> Text,
        kind -> Text,
        status -> Integer,
        run_at -> BigInt,
        deadline -> Nullable<BigInt>,
        attempts -> Integer,
        reason -> Nullable<Text>,
        input -> Text,
        state -> Nullable<Text>,
        created_at -> BigInt,
        updated_at -> BigInt,
    }
}

diesel::table! {
    network_endpoint (id) {
        id -> BigInt,
        chain -> Text,
        network -> Text,
        url -> Text,
        position -> BigInt,
    }
}

diesel::table! {
    network_endpoint_stats (endpoint_id) {
        endpoint_id -> BigInt,
        calls -> BigInt,
        failed_calls -> BigInt,
        updated_at -> BigInt,
    }
}

diesel::table! {
    /// Read-only view `network_state`: a `network` row, and its assets,
    /// routes, index and nodes as JSON.
    network_state (chain, network) {
        chain -> Text,
        network -> Text,
        chain_id -> Nullable<Text>,
        testnet -> Bool,
        enabled -> Bool,
        block_time_ms -> BigInt,
        confirmations -> BigInt,
        max_depth -> Nullable<BigInt>,
        explorer_address -> Nullable<Text>,
        explorer_transaction -> Nullable<Text>,
        settings -> Text,
        assets -> Text,
        routes -> Text,
        index -> Nullable<Text>,
        endpoints -> Text,
    }
}

diesel::table! {
    network_endpoint_route (endpoint_id, method) {
        endpoint_id -> BigInt,
        method -> Text,
    }
}

diesel::table! {
    network_endpoint_failure (id) {
        id -> BigInt,
        endpoint_id -> BigInt,
        at -> BigInt,
        kind -> Text,
        message -> Text,
    }
}

diesel::table! {
    log (id) {
        id -> BigInt,
        at -> BigInt,
        level -> Text,
        target -> Text,
        message -> Nullable<Text>,
        fields -> Text,
        chain -> Nullable<Text>,
        network -> Nullable<Text>,
        job_id -> Nullable<BigInt>,
        wallet_id -> Nullable<Text>,
        transaction_id -> Nullable<Text>,
        trigger_id -> Nullable<Text>,
        market -> Nullable<Text>,
    }
}

diesel::table! {
    #[sql_name = "trigger"]
    triggers (id) {
        id -> Text,
        chain -> Text,
        network -> Text,
        group_id -> Text,
        selector -> Text,
        filter -> Nullable<Text>,
        check -> Text,
        action -> Text,
        enabled -> Bool,
        created_at -> BigInt,
        updated_at -> BigInt,
        last_run -> Nullable<Text>,
        last_round -> Nullable<Text>,
    }
}

diesel::table! {
    transaction_index (id) {
        id -> Text,
        chain -> Text,
        network -> Text,
        txid -> Text,
        broadcasted_at -> BigInt,
        expires_height -> Nullable<BigInt>,
        indexed_at -> Nullable<BigInt>,
        found_at -> Nullable<BigInt>,
        state -> Integer,
        reason -> Nullable<Text>,
    }
}

diesel::table! {
    trigger_run (id) {
        id -> Text,
        trigger -> Text,
        started_at -> BigInt,
        jobs -> Text,
        stats -> Text,
    }
}

diesel::table! {
    /// Read-only view `trigger_run_with_jobs`: each run with each send job it
    /// queued (`position` in the order queued), the job as it is now; NULL
    /// job parts when no longer kept, one row of NULLs for a run that queued
    /// none.
    trigger_run_with_jobs (run, position) {
        run -> Text,
        trigger -> Text,
        started_at -> BigInt,
        stats -> Text,
        position -> Nullable<BigInt>,
        job -> Nullable<BigInt>,
        status -> Nullable<Integer>,
        reason -> Nullable<Text>,
    }
}

diesel::table! {
    market (name) {
        name -> Text,
        feed -> Bool,
        updated_at -> BigInt,
    }
}

diesel::table! {
    market_candle_1h (market, asset, start) {
        market -> Text,
        asset -> Text,
        start -> BigInt,
        open -> dsql::sql_types::Amount,
        high -> dsql::sql_types::Amount,
        low -> dsql::sql_types::Amount,
        close -> dsql::sql_types::Amount,
        updated_at -> BigInt,
    }
}

diesel::table! {
    #[sql_name = "user"]
    users (id) {
        id -> Text,
        email -> Text,
        name -> Text,
        password_hash -> Nullable<Text>,
        scopes -> Text,
        session_secret -> Binary,
        created_at -> BigInt,
        invalidated_at -> Nullable<BigInt>,
        disabled_at -> Nullable<BigInt>,
    }
}

diesel::table! {
    user_key (id) {
        id -> Text,
        user_id -> Text,
        name -> Text,
        secret_hash -> Binary,
        secret -> Text,
        scopes -> Text,
        created_at -> BigInt,
        expires_at -> Nullable<BigInt>,
        invalidated_at -> Nullable<BigInt>,
        revoked_at -> Nullable<BigInt>,
        last_used_at -> Nullable<BigInt>,
    }
}

diesel::table! {
    user_2fa (user_id) {
        user_id -> Text,
        secret -> Binary,
        confirmed_at -> Nullable<BigInt>,
        last_step -> Nullable<BigInt>,
        created_at -> BigInt,
    }
}

diesel::table! {
    setting (key) {
        key -> Text,
        value -> Text,
        public -> Bool,
        updated_at -> BigInt,
    }
}

diesel::joinable!(transactions -> block (block));
diesel::joinable!(trigger_run -> triggers (trigger));
diesel::joinable!(leg -> transactions (transaction));
diesel::joinable!(leg -> block (block));
diesel::joinable!(wallet_index -> wallet (wallet_id));
diesel::joinable!(network_endpoint_route -> network_endpoint (endpoint_id));
diesel::joinable!(network_endpoint_failure -> network_endpoint (endpoint_id));
diesel::joinable!(user_key -> users (user_id));

diesel::allow_tables_to_appear_in_same_query!(
    block,
    transactions,
    transaction_index,
    network_finality,
    network_index,
    leg,
    wallet,
    wallet_index,
    triggers,
    trigger_run,
    network_endpoint,
    network_endpoint_route,
    network_endpoint_failure,
    network_endpoint_stats,
    log,
    market,
    market_candle_1h,
    q,
    wallet_index_with_balance,
    transaction_with_legs,
    trigger_run_with_jobs,
    user_key,
    users
);
