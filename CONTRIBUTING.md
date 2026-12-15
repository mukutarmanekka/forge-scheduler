# Contributing

## Branching

- Keep `main` stable.
- Create one focused branch per change, such as `feat/job-submission` or `fix/lease-expiry`.
- Never commit or push directly to `main`.
- Open a pull request for every change and merge only after review and checks.

## Local checks

```powershell
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace
```

## Commit convention

Use descriptive, imperative messages with a conventional prefix, for example `feat(core): add job lifecycle model`.
