# nav-ledger

Personal portfolio NAV tracker.

- reads a target-weight snapshot feed
- mirrors weights through a broker API with limit orders
- pushes change notifications and a daily digest

State is stored as `data/*.json.enc` (AES-256-GCM); the key lives only in CI secrets.
No credentials, endpoints or account ids are committed to this repository.
