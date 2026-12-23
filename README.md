# sealpost

Seal anything from anywhere, post it anywhere.

sealpost takes artifacts produced by your services (database dumps, exports,
config archives), compresses and encrypts them with [age](https://age-encryption.org),
and posts the sealed result to a destination of your choice. The model is
**source → seal → sink**, with **reporters** publishing run status and metrics
(status files, chat messages, Prometheus, webhooks, ...). Sources, sinks and
reporters are pluggable; sealing is not. Producers never see encryption keys or
destination credentials.

**Status: pre-alpha.** Sources: spool. Sinks: `telegram`, `local`. Reporters:
`telegram`, `status-file`. Ships with a NixOS module (`services.sealpost`). See
[docs/design.md](docs/design.md) for the design.

## Restore

You need your age identity (private key) and access to the Telegram chat. The
machine that made the backup is not needed, and neither is the bot.

1. In Telegram, open the job's topic and save the run's `….index.json` and all
   its `….partNNNNofNNNN` files into one folder.
2. Run:

   ```sh
   nix run github:a-jay98/sealpost -- restore ~/Downloads/app-RUN.index.json
   ```

The key is read from `~/.config/sealpost/identity.txt` (or `--identity FILE`),
and the result goes to `./<job>-<run>` (or `--out DIR`). Every part, the whole
object and every restored file are checked against their recorded hashes.

With many parts, save only the index and let sealpost download the rest with
the token of the bot that sent them: add `--set bot_token_file=./token`.

`sealpost verify` takes the same input and checks a backup without the key.

### Without sealpost

A backup is a plain age file cut into parts, so standard tools open it too:

```sh
cat app-RUN.part* | age -d -i identity.txt | zstd -d | tar -x
```

The files are under `data/`. An `age1pq1…` key needs age 1.3 or newer.

## Development

```sh
nix develop      # go, gopls, golangci-lint, age, zstd
go test ./...
nix flake check  # build, tests, lint
```

## License

AGPL-3.0-only
