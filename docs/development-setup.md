# Development setup

## Prerequisites

- Git
- Rust stable with the `rustfmt` and `clippy` components
- On Windows using the MSVC Rust target: Visual Studio 2019 or later / Visual Studio Build Tools with the **Desktop development with C++** workload (MSVC linker and Windows SDK)
- Docker Desktop (needed for the PostgreSQL-backed milestones)

## Install Rust

Install rustup from the official Rust distribution, then install the stable toolchain:

```powershell
winget install --id Rustlang.Rustup --exact
rustup toolchain install stable --profile minimal --component rustfmt --component clippy
rustup default stable
```

Open a new terminal after installation so the Cargo bin directory is on PATH.

## Verify the toolchain

```powershell
rustc --version
cargo --version
rustfmt --version
cargo clippy --version
```

## Run checks

From the repository root:

```powershell
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace
```

If `link.exe` cannot be found, install the Visual C++ build tools workload and run the commands from a terminal that has the MSVC build environment configured.
