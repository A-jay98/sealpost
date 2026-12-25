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

1. In Telegram, open the job's topic and save the run's `.age` file.
2. Run:

   ```sh
   nix run github:a-jay98/sealpost -- restore --identity KEY_FILE ~/Downloads/app-RUN.age
   ```

`KEY_FILE` is your age private key. The result goes to `./<job>-<run>` (or
`--out DIR`). Every restored file is checked against its recorded hash.

A backup over 49 MB doesn't fit in one bot message (2000 MB with a
[local Bot API server](docs/design.md#81-telegram-sink)), so it arrives as
`.partNNNNofNNNN` files and an `.index.json`. Save them all to one folder and
pass the `.index.json` instead. With many parts, save only the index and add
`--set bot_token_file=./token` to download the rest through the bot that sent
them.

`sealpost verify` takes the same input but no key. For an `.age` file it
prints the sha256 to compare with the one in the message.

### Without sealpost

A backup is a plain age file, so standard tools open it too:

```sh
age -d -i identity.txt app-RUN.age | zstd -d | tar -x
cat app-RUN.part* | age -d -i identity.txt | zstd -d | tar -x   # split backup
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
