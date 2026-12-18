# sealpost

Seal anything from anywhere, post it anywhere.

sealpost takes artifacts produced by your services (database dumps, exports,
config archives), compresses and encrypts them with [age](https://age-encryption.org),
and posts the sealed result to a destination of your choice. The model is
**source → seal → sink**, with **reporters** publishing run status and metrics
(status files, chat messages, Prometheus, webhooks, ...). Sources, sinks and
reporters are pluggable; sealing is not. Producers never see encryption keys or
destination credentials.

**Status: pre-alpha.** The core works end to end with the spool source, the
`local` directory sink and the `status-file` reporter (`ship`, `produce`,
`retry`, `restore`, `verify`). The Telegram sink and reporter, the NixOS module
and `serve` are not built yet. See [docs/design.md](docs/design.md) for the v1 design.

## Development

```sh
nix develop      # go, gopls, golangci-lint, age, zstd
go test ./...
nix flake check  # build, tests, lint
```

## License

AGPL-3.0-only
