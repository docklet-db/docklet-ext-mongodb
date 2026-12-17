# docklet-ext-mongodb

Official pure-Go MongoDB driver for [Docklet](https://github.com/docklet-db/docklet-app), built on `go.mongodb.org/mongo-driver/v2` with zero CGO dependencies.

## Features

- **Pure Go (`CGO_ENABLED=0`)**: Single standalone executable across macOS (arm64/x64), Linux (x64/arm64), and Windows (x64/arm64).
- **Full Connectivity**: Standard `mongodb://`, Atlas `mongodb+srv://`, TLS 1.2+, SCRAM-SHA-256/SHA-1 (`authSource`), and `directConnection` support for SSH & Cloudflare Access TCP tunnels.
- **Document Browser & Console**: Structured `@FIND` / `@COUNT` / `@INSERT` / `@REPLACE` / `@DELETE` / `@AGGREGATE` / `@INDEXES` / `@SERVER_INFO` operations with Canonical Extended JSON `_id` fidelity, plus interactive `show dbs`, `show collections`, `db.<collection>.find(...)`, `aggregate(...)`, and read-only allow-listed database commands.
- **Safety Guards**: Enforces Docklet's `MutationNotConfirmed` guard on all mutating operations and `$out` / `$merge` aggregation stages.

## Development

```sh
go vet ./...
go test -race ./...
./scripts/package.sh
```
