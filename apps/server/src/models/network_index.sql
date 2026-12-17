-- Rebuild only this table to remove NOT NULL. Keep the name used by
-- network_state and wallet_index_with_balance throughout the upgrade.
CREATE TEMP TABLE previous_network_index AS SELECT * FROM network_index;
DROP TABLE network_index;
CREATE TABLE network_index (
    chain      TEXT    NOT NULL,
    network    TEXT    NOT NULL,
    tip        INTEGER NOT NULL,
    confirmed  INTEGER,
    indexed    INTEGER,
    checked_at INTEGER,
    blocks     INTEGER NOT NULL DEFAULT 0,
    reorgs     INTEGER NOT NULL DEFAULT 0,
    failures   INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (chain, network),
    FOREIGN KEY (chain, network) REFERENCES network (chain, network)
);

INSERT INTO network_index (chain, network, tip, confirmed, indexed, checked_at, blocks, reorgs, failures)
SELECT chain, network, tip, confirmed, indexed, checked_at, blocks, reorgs, failures
FROM previous_network_index;
DROP TABLE previous_network_index;
