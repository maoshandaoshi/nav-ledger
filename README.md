# nav-ledger

Personal portfolio NAV tracker.

- reads a target-weight snapshot feed
- mirrors weights through a broker API with a time-stepped order ladder (level-2 limit -> level-1 limit -> market)
- pushes change notifications and a daily digest

State is stored as `data/*.json.enc` (AES-256-GCM); the key lives only in CI secrets.
No credentials, endpoints or account ids are committed to this repository.
