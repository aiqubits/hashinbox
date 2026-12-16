<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/hashinbox-logo-dark.svg">
    <img src="docs/assets/hashinbox-logo-light.svg" alt="hashinbox" width="360">
  </picture>
</p>

<p align="center">
  <a href="https://github.com/hashinbox/hashinbox/actions/workflows/ci.yml"><img alt="ci" src="https://github.com/hashinbox/hashinbox/actions/workflows/ci.yml/badge.svg?branch=main"></a>
  <img alt="Rust 1.91+" src="https://img.shields.io/badge/rust-1.91%2B-000000?logo=rust">
  <img alt="Bitcoin" src="https://img.shields.io/badge/Bitcoin-000000?logo=bitcoin&amp;logoColor=white">
  <img alt="Ethereum" src="https://img.shields.io/badge/Ethereum-000000?logo=ethereum&amp;logoColor=white">
  <img alt="Solana" src="https://img.shields.io/badge/Solana-000000?logo=solana&amp;logoColor=white">
</p>

## What is it?

If you want to receive crypto, even from just a few customers, you need tools to manage your payment flows.

- You need to index wallets, track balances through blocks and understand the finality of transactions.
- You most likely want to give each customer a wallet and know how much they sent.
- Receiving USDT/USDC from customers means prefunding wallets with gas and sweeping them.
- You probably want to integrate it with your existing platform.
- What about sending funds? Tracking UTXOs, or guaranteeing that money doesn't get stuck, can be tricky.
- You most likely don't want to rent a server farm or run your own nodes.
- What about forwarding to cold storage? Nobody wants money sitting in hot wallets.
- Self-custodied, self-hosted, self-responsible.

hashinbox aims to solve all of these problems. We don't want third parties holding our funds.

<p align="center">
  <img src="docs/assets/screenshot.png" alt="hashinbox: a wallet's balances and its legs" width="900">
</p>

## Install

Needs Rust 1.91 or newer.

```bash
git clone git@github.com:hashinbox/hashinbox.git
cd hashinbox
cargo run --locked --release -p hashinbox -- serve --bind 127.0.0.1:3000
```

Open <http://127.0.0.1:3000/>. The first start creates `.data/hashinbox.db`, and the
dashboard asks for the first account.

To skip that step, preset the first account with `HASHINBOX_CONFIG`, as inline JSON or the path
of a JSON file:

```bash
HASHINBOX_CONFIG='{"root":{"email":"ops@shop.io","name":"Ops","password":"change-me"}}' \
  cargo run --locked --release -p hashinbox -- serve
```

## Docker

```bash
docker run -p 8080:8080 -v hashinbox:/data ghcr.io/hashinbox/hashinbox:latest
```

All data lives in the database `/data/hashinbox.db`, inside the volume `hashinbox`. Keep the
`-v hashinbox:/data`: without it, removing the container deletes the database, wallets and keys
included. Back up the volume, not the container.

That is `hashinbox-lite`, the SQLite build. The image also holds `hashinbox`, the Postgres build
(Postgres 16 or newer); all data then lives in that database:

```bash
docker run -p 8080:8080 --entrypoint hashinbox \
  -e HASHINBOX_DB=postgres://user:password@host/database \
  ghcr.io/hashinbox/hashinbox:latest serve --tls-terminated-upstream
```

## Options

Each flag of `serve` has an env fallback:

- `--db` (`HASHINBOX_DB`): the database's URL, default `sqlite://.data/hashinbox.db` (a file in the
  working directory's `.data`); image: `sqlite:///data/hashinbox.db` (three slashes: from the root).
  A Postgres build (`--no-default-features --features pg`) takes a `postgres://` URL; with
  `?sslmode=require` it connects only over TLS, the server's certificate checked against the
  system's roots. For a server whose certificate comes from a private CA (`UnknownIssuer`), set both
  `SSL_CERT_FILE=/path/to/ca.pem` and `SSL_CERT_DIR=/etc/ssl/certs`: the file alone replaces the
  system's roots, for node connections too.
- `--bind` (`HASHINBOX_BIND`): default `127.0.0.1:8080`; image: `0.0.0.0:8080`, port 8080.
- `--tls-terminated-upstream` (`HASHINBOX_TLS_TERMINATED_UPSTREAM`): allows a non-loopback bind;
  the image runs with it.
- `--config` (`HASHINBOX_CONFIG`): the first-account preset; `--log-level` (`HASHINBOX_LOG_LEVEL`).
- Image: volume `/data`, uid 10001; health check `GET /health`.

`hashinbox migration` creates the schema in an empty database and exits; `serve` does that first
too.

## Develop

```bash
cargo run -p hashinbox -- serve       # the API on 127.0.0.1:8080
cd apps/server/ui && npx vite         # the dashboard, proxying the API
```

Open <http://localhost:5173/>.


## Roadmap

- [x] Website 
- [ ] Builder proper documentation
- [ ] Decouple API from workers and allow multiple workers
- [ ] Introduce hashpay and payment forms 
- [ ] Build frameworks specific extensions (Shopify, WooCommernce, Next.js)
- [ ] Introduce postgres
- [ ] Introduce organizations
- [ ] Introduce high-performance node proxy
- [ ] Cloud version
- [ ] Introduce atomic swaps
- [ ] Onramp integrations
