CREATE TABLE watched_wallets (
    wallet TEXT PRIMARY KEY,
    token_account TEXT UNIQUE NOT NULL,
    mint TEXT NOT NULL
);

CREATE TABLE transactions (
    signature TEXT PRIMARY KEY,
    slot BIGINT NOT NULL,
    fee BIGINT NOT NULL,
    success BOOLEAN NOT NULL
);

CREATE TABLE token_movements (
    signature TEXT REFERENCES transactions (signature),
    token_account TEXT NOT NULL,
    owner TEXT NOT NULL,
    mint TEXT NOT NULL,
    amount_change BIGINT NOT NULL,
    PRIMARY KEY (signature, token_account)
);
