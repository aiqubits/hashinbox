//! A send's last write fails a few times in a row (a locked or full file)
//! once its block is final: the payment landed, so once the file takes
//! writes again the job ends succeeded, never failed.

use base::testing::{Caps, TestChain};

use super::{App, accepted, funded, settle, succeeded, until};

pub(super) const NEEDS: Caps = Caps::NONE;

pub(super) fn prepare<T: TestChain>(_chain: &T) {}

pub(super) async fn case<T: TestChain>(app: &App, chain: &T) {
    let wallet = funded(app, chain).await;
    let other = app.api.wallet(&chain.network()).await;
    let job = app
        .api
        .send(&wallet, "native", &other.address, "0.25")
        .await;
    accepted(app, &job).await;
    // The job's end deletes its transaction index: refused while planted.
    app.sql(dsql::choose!(
        [sqlite] => "CREATE TRIGGER refuse_end BEFORE DELETE ON transaction_index \
         BEGIN SELECT RAISE(ABORT, 'injected: disk full'); END;",
        [pg] => "CREATE FUNCTION refuse_end() RETURNS trigger LANGUAGE plpgsql \
         AS $$ BEGIN RAISE EXCEPTION 'injected: disk full'; END $$; \
         CREATE TRIGGER refuse_end BEFORE DELETE ON transaction_index FOR EACH ROW \
         EXECUTE FUNCTION refuse_end();",
    ))
    .await;
    settle(app, chain).await;
    until("the end's write to be refused", || async {
        let seen = app.api.job(&job).await;
        let refused = seen["reason"]
            .as_str()
            .is_some_and(|reason| reason.contains("injected"));
        if refused {
            return Ok(());
        }
        Err(seen.to_string())
    })
    .await;
    // A few more refusals in a row, as a busy file gives.
    tokio::time::sleep(std::time::Duration::from_secs(3)).await;
    app.sql(dsql::choose!(
        [sqlite] => "DROP TRIGGER refuse_end;",
        [pg] => "DROP TRIGGER refuse_end ON transaction_index;",
    ))
    .await;
    succeeded(app, &job).await;
}
