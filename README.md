# nav-ledger

Personal portfolio NAV tracker.

- reads a target-weight snapshot feed
- mirrors weights through an Alpaca account (paper or live; API key prefix `AK` = live, `PK` = paper, override with `EXEC_BASE`)
- execution rule: first 10 minutes after a signal, buy at bid1 / sell at ask1 limit; after 10 minutes, market order (outside regular session: stay at bid1 / ask1 limit)
- pushes change notifications and a daily digest (09:00 Beijing time)

State is stored as `data/*.json.enc` (AES-256-GCM); the key lives only in CI secrets.
No credentials, endpoints or account ids are committed to this repository.
