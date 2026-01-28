# GridForge

Distributed Resource Processing System (Controller-Agent-Client)

This workspace contains:
- `grid-proto` - proto definitions and generated code
- `grid-controller` - controller / scheduler
- `grid-node` - worker daemon
- `grid-cli` - CLI for users

Standards:
- Production-ready code style, explicit error handling (anyhow/thiserror)
- Tests for key components
- Pinned dependency versions in each crate

Run (Windows PowerShell):
- `./run.ps1 build` - builds all crates
- `./run.ps1 start-controller` - start controller on default port 50051
- `./run.ps1 start-node` - start a node and connect to controller