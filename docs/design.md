# sealpost design (v1)

Status: accepted for v1 implementation. Formats marked `version: 1` are stable once released;
everything else may change before 1.0.

sealpost seals anything from anywhere and posts it anywhere:

```
source ──run──▶ seal (core) ──sealed object──▶ sink(s)
                     │
                     └── run events ──▶ reporter(s)
```

- **Source** (plugin) produces a *run*: a set of plain artifacts plus an optional manifest.
- **Seal** (core, not pluggable) turns a run into one *sealed object*: `tar | zstd | age`.
- **Sink** (plugin) stores a sealed object, owns how it is chunked and catalogued, and can fetch it back.
- **Reporter** (plugin) receives run events and the job inventory; it may also expose *controls*
  (status queries, later "run now").

Plugins are compiled in. Each kind has a Go interface and a registry keyed by `type`; a job selects
instances by name in config. v1 ships: `spool` source; `telegram` and `local` sinks (plus an
in-memory sink for tests); `status-file` and `telegram` reporters. The design must make an `s3`
sink and `prometheus` / `webhook` reporters straightforward additions with no core changes.

## 1. Vocabulary

| Term | Meaning |
|---|---|
| job | A configured backup: one source, recipients, one or more sinks, zero or more reporters. Name `^[a-z0-9][a-z0-9-]{0,62}$`. |
| run | One execution of a job. Id chosen by the producer, `^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`; recommended form `20261218T071500Z`. `(job, run)` is unique. |
| artifact | A regular file inside a run. Paths are relative, `/`-separated, no `..`. |
| sealed object | The encrypted stream for one run. Opaque to sinks. |
| locator | Sink-specific JSON that is enough (with credentials) to fetch a sealed object back. |
| run record | sealpost's JSON record of a run: state, seal info, per-sink locators. |

## 2. Go interfaces

Package layout: `internal/core` (pipeline, state, events), `internal/seal`, `plugin` (public
interfaces + registry, importable by out-of-tree builds), `plugins/<kind>/<type>`, `plugins/all`
(blank imports, used by `cmd/sealpost`).

```go
package plugin

// ---- Source --------------------------------------------------------------

type Source interface {
    // Pending returns runs ready to ship, oldest first. Pull-style sources
    // (future: paths, command) may create a run here when invoked.
    Pending(ctx context.Context) ([]RunRef, error)
    // Claim takes exclusive ownership of a run so a producer can no longer
    // modify it, and returns a handle to read it.
    Claim(ctx context.Context, ref RunRef) (Run, error)
    // Release finishes a claimed run. On success the source may delete it;
    // on final failure it must keep it for inspection.
    Release(ctx context.Context, ref RunRef, outcome Outcome) error
}

type RunRef struct{ Job, ID string }

type Run interface {
    Ref() RunRef
    Manifest() *Manifest           // nil if the producer wrote none
    // Walk yields artifacts in a stable (lexical) order.
    Walk(ctx context.Context, fn func(Artifact) error) error
}

type Artifact struct {
    Path    string // relative, slash-separated
    Size    int64
    Mode    fs.FileMode // permission bits only
    ModTime time.Time
    Open    func() (io.ReadCloser, error)
}

// ---- Sink ----------------------------------------------------------------

type Sink interface {
    // Put stores obj. It must be idempotent for the same (job, run): it uses
    // cp to resume a previous partial attempt and to skip work already done.
    Put(ctx context.Context, obj Object, cp Checkpoint) (Locator, error)
    // Open fetches a sealed object back as one verified stream.
    Open(ctx context.Context, loc Locator) (io.ReadCloser, error)
}

type Object struct {
    Job, Run   string
    Size       int64
    SHA256     [32]byte
    Body       io.ReaderAt   // re-readable: sinks may retry any byte range
    Summary    Summary       // non-secret metadata sinks may publish (see §4.3)
}

type Locator struct {
    Type string          `json:"type"`  // sink type, e.g. "telegram"
    Data json.RawMessage `json:"data"`  // sink-defined, versioned by the sink
}

// Checkpoint is a small per-(job, run, sink) key/value store persisted by core.
type Checkpoint interface {
    Load(v any) (bool, error)
    Save(v any) error
}

// Optional sink capabilities.
type RefParser interface { // restore: turn a human ref (URL, key) into a Locator
    ParseRef(ref string) (Locator, error)
}
type Lister interface {    // restore: discover runs (e.g. S3 prefix listing)
    List(ctx context.Context, job string) ([]Locator, error)
}

// ---- Reporter ------------------------------------------------------------

type Reporter interface {
    // Report is best effort: an error is logged and never fails the run.
    Report(ctx context.Context, ev Event) error
}

type Event struct {
    Kind   EventKind   // run.claimed | run.sealed | run.succeeded | run.failed | inventory
    Time   time.Time
    Job    string
    Record *RunRecord  // nil for inventory
    Final  bool        // run.failed: no more automatic retries
    Jobs   []JobInfo   // inventory only
}

// Optional: long-running interactive surface, hosted by `sealpost serve`.
type Controls interface {
    Serve(ctx context.Context, c Controller) error
}

// Controller is implemented by core over the state directory (read-mostly).
type Controller interface {
    Jobs(ctx context.Context) ([]JobInfo, error)
    Runs(ctx context.Context, job string, limit int) ([]RunRecord, error)
    // RunNow(ctx, job) is reserved for a later version.
}

// ---- Registry ------------------------------------------------------------

type Deps struct {
    Logger  *slog.Logger
    Secrets SecretResolver // resolves *_file settings, see §6
    Clients *ClientPool    // shared clients, e.g. one Telegram bot per token
    State   string         // private state dir for this instance
}

func RegisterSource(typ string, f func(name string, cfg json.RawMessage, d Deps) (Source, error))
func RegisterSink(typ string, f func(name string, cfg json.RawMessage, d Deps) (Sink, error))
func RegisterReporter(typ string, f func(name string, cfg json.RawMessage, d Deps) (Reporter, error))
```

Plugins register in `init()`. Unknown `type` or invalid settings fail config load, before any
run is touched. Settings are decoded with `DisallowUnknownFields`.

## 3. Seal (core)

Pipeline, streaming, no external binaries:

```
artifacts ─▶ archive/tar ─▶ klauspost/compress/zstd ─▶ filippo.io/age (X25519) ─▶ sha256 tee ─▶ staging file
```

- Tar layout (PAX format, deterministic order, uid/gid zeroed, names only):
  - `sealpost/manifest.json`: the producer manifest, if any.
  - `data/<artifact path>`: artifacts, lexical order.
  - `sealpost/seal.json`: last entry; sealpost's own manifest with size and sha256 of every
    artifact (computed while streaming), job, run, tool version, `format: "sealpost/v1"`.
- Only regular files and directories. Symlinks, devices, FIFOs and sockets are rejected (run fails),
  opened with `O_NOFOLLOW` beneath the run dir (`openat2` `RESOLVE_BENEATH` where available).
- zstd level configurable (default 3). age recipients: one or more `age1…` X25519 keys per job;
  the shipping host never holds an identity.
- The sealed stream goes to `state/<job>/<run>/sealed.age` (0600). Staging trades disk space for:
  retrying any byte range, several sinks per job, and resuming after a crash without re-sealing
  (age output is non-deterministic, so re-sealing would orphan earlier uploads). The staging file
  is deleted when the run succeeds or finally fails.
- Optional `max_plain_bytes` per job guards against a runaway producer.

## 4. Formats (JSON, `version: 1`, schemas in `docs/schemas/`)

### 4.1 Producer manifest: `<run>/sealpost.json` (optional)

```json
{
  "version": 1,
  "created_at": "2026-12-18T07:15:00Z",
  "producer": {"name": "example-app", "version": "1.4.2"},
  "labels": {"kind": "full"},
  "artifacts": [{"path": "db.sql", "sha256": "…"}]
}
```

If `artifacts` is present the run must contain exactly that set and any given `sha256` must match;
otherwise every regular file in the run is an artifact. `sealpost.json` itself is not an artifact.

### 4.2 Run record: `state/<job>/runs/<run>.json`

The source of truth for a run, written atomically (temp file + rename) at every state change.

```json
{
  "version": 1,
  "job": "example",
  "run": "20261218T071500Z",
  "state": "succeeded",
  "attempts": 1,
  "next_attempt_at": null,
  "claimed_at": "…", "finished_at": "…",
  "error": null,
  "plain": {"artifacts": 3, "bytes": 52428800},
  "seal": {
    "format": "sealpost/v1",
    "bytes": 9123456,
    "sha256": "…",
    "recipients": ["age1…"]
  },
  "sinks": [
    {"name": "offsite", "state": "succeeded", "required": true,
     "locator": {"type": "telegram", "data": {"…": "…"}}, "error": null}
  ]
}
```

`state`: `claimed → sealing → uploading → succeeded | retrying | failed`. `error` is
`{"code": "sink_put", "message": "…", "sink": "offsite"}`; codes are a closed, documented set.

### 4.3 Status file (for producers): `spool/<job>/status/<run>.json` and `latest.json`

Written by the `status-file` reporter. Same schema as the run record minus `recipients`, plus
`"final": true|false`. Producers read it to show "last backup ok/failed" without any credentials.

`Summary` (what a sink may publish next to the data, e.g. a Telegram caption): job, run, sealed
bytes, sealed sha256, sealpost version. Artifact names and producer labels are never published
outside the sealed object.

## 5. Spool source

Layout per job, `<spool>/<job>/`:

| Dir | Owner:group, mode | Who writes |
|---|---|---|
| `incoming/` | `sealpost:<job-group>` 2770 + default ACL `u:sealpost:rwx` | producer creates `incoming/<run>/` |
| `ready/` | `sealpost:<job-group>` 2770 + default ACL | producer renames `incoming/<run>` → `ready/<run>` (atomic, same fs) |
| `work/` | `sealpost:sealpost` 0700 | shipper only |
| `failed/` | `sealpost:sealpost` 0700 | shipper only |
| `status/` | `sealpost:<job-group>` 2750 | shipper only; producers read |

Producer contract: write everything under `incoming/<run>/`, make files readable by the job group,
then `rename` into `ready/`. A run id that already exists (in any dir or in run records) is
rejected. The default ACLs mean shipper access does not depend on the producer's umask.

- **Claim**: `rename ready/<run> → work/<run>`. From then on the producer cannot reach the files
  (`work/` is 0700), so the bytes sealed are the bytes that will be restored.
- **Release(success)**: delete `work/<run>` (option `keep_succeeded: N` keeps the last N).
- **Release(final failure)**: move to `failed/<run>`; an operator retries with
  `sealpost retry <job> <run>` or deletes it.
- **Locking**: `flock` on `state/<job>/lock` per job; a second shipper for the same job exits 0.
- A helper, `sealpost produce <job> [--run ID] -- <cmd…>`, runs `cmd` with `$SEALPOST_OUT` set to a
  fresh `incoming/<run>/`, commits it on exit 0 and deletes it otherwise. Producers that are not
  shell commands (an app's own "Back up now") implement the two-step contract directly.

## 6. Configuration

One JSON file (the NixOS module generates it). Secrets never appear in it: any setting ending in
`_file` names a file to read, and `${CREDENTIALS_DIRECTORY}` is expanded so systemd credentials work.

```json
{
  "version": 1,
  "state_dir": "/var/lib/sealpost/state",
  "spool_dir": "/var/lib/sealpost/spool",
  "sinks": {
    "offsite": {"type": "telegram", "settings": {
      "bot_token_file": "${CREDENTIALS_DIRECTORY}/telegram-token",
      "chat_id": -1001234567890, "part_bytes": 19922944}}
  },
  "reporters": {
    "status": {"type": "status-file", "settings": {}},
    "chat":   {"type": "telegram", "settings": {
      "bot_token_file": "${CREDENTIALS_DIRECTORY}/telegram-token",
      "chat_id": -1001234567890, "controls": {"allowed_user_ids": [12345]}}}
  },
  "jobs": {
    "example": {
      "source": {"type": "spool", "settings": {}},
      "recipients": ["age1…"],
      "sinks": ["offsite"],
      "reporters": ["status", "chat"],
      "zstd_level": 3,
      "retry": {"max_attempts": 5, "backoff": "1h"}
    }
  }
}
```

Instances are named and shared across jobs. Plugins that talk to the same service with the same
credential share one client through `Deps.Clients` (one Telegram bot client serves the sink and the
reporter).

## 7. Ship loop and failure semantics

`sealpost ship --job J` (or `--all`):

1. Lock job. Emit `inventory` once per invocation.
2. Resume runs in `work/` whose record is `retrying` and due, then claim `ready/` runs, oldest first.
3. Seal to staging (skipped if a staged file with the recorded sha256 exists). Emit `run.sealed`.
4. For each sink not yet `succeeded`: `Put` with its checkpoint. Sinks retry transient errors
   internally (backoff, honour rate-limit hints); `Put` returns only on success or a permanent /
   exhausted error.
5. All required sinks succeeded → `succeeded`, `Release(success)`, delete staging, `run.succeeded`.
   Otherwise `attempts++`; if `attempts < max_attempts` → `retrying` with `next_attempt_at`,
   `run.failed{final:false}`; else `failed`, `Release(failure)`, `run.failed{final:true}`.

Idempotency: `(job, run)` is the key everywhere. A succeeded run id is never shipped again. Sink
checkpoints make a resumed `Put` skip finished parts. Exit code: 0 if every run handled this
invocation succeeded or was scheduled for retry, 1 on final failures or config errors.

## 8. Telegram plugins

Both use one bot client per token, with 429 `retry_after` handling and a configurable `api_url`
(lets tests point at a fake Bot API).

### 8.1 `telegram` sink

- Chat: a **forum supergroup** (channels have no topics). The bot needs "manage topics" and
  "pin messages" admin rights.
- One topic per job, created on first use (`createForumTopic`, name = job). Topic ids are cached in
  the sink's state dir; `topics: {job: id}` in settings pins them explicitly.
- Parts: the sealed object is cut into `part_bytes` pieces (default 19 MiB, max 20 000 000, since
  `getFile` only serves files up to 20 MB). Each part is a `sendDocument`
  (`<job>-<run>.part0001of0003`, silent). The checkpoint stores `message_id`, `file_id`, size and
  sha256 per part.
- Index: after all parts, one `sendDocument` of `<job>-<run>.index.json` with a caption carrying
  the `Summary`. Index content: `{version, job, run, sealed: {bytes, sha256}, parts: [{n, bytes,
  sha256, message_id, file_id}], chat_id, topic_id}`.
- Locator data: `{chat_id, topic_id, index_message_id, index_file_id}`.
- Open: get the index (by `index_file_id`, or if that is unusable by forwarding `index_message_id`
  to recover a fresh `file_id`), then download each part via `getFile`, verify its sha256, and
  stream the concatenation; the total sha256 is checked at EOF.
- RefParser: accepts `https://t.me/c/<chat>/<topic>/<msg>` links to the index message. Bots cannot
  read history or fetch a message by id; `forwardMessage` returns the full `Message` (with
  `document.file_id`), so the restore tool forwards the index message into the same chat, reads the
  file id, and deletes the forwarded copy. This also works with a different bot that is a member,
  because `file_id`s are per bot. To be confirmed against the live API in M3.
- Not in v1: deleting old messages (bots can only delete messages younger than 48 h).

### 8.2 `telegram` reporter

- A `Status` topic with one pinned message per sealpost instance, edited after every event: one line
  per job with last result, age and size.
- Optional per-run notices in the job's topic (off by default; the index message already shows
  success). Final failures are always posted, with notification.
- Controls (in `sealpost serve`): long-polls `getUpdates`; `/status [job]`, `/jobs`. Commands are
  accepted only from the configured chat and from `allowed_user_ids`. Only one process may poll
  per bot token, so `ship` never polls.

## 9. Restore

```
sealpost restore --from <ref|record.json> --identity <age-key-file> --out <dir> [sink flags]
sealpost verify  --from <ref|record.json> [sink flags]      # fetch + hash check, no key needed
```

- Works without the shipping host or its config: the sink is built from flags
  (`--sink telegram --telegram-token-file F`); `--from` is a sink ref (Telegram message link) or a
  run record / status file, which already contains the locator.
- Flow: `Sink.Open` (per-part and total sha256 verified) → age decrypt (authenticated, detects
  truncation) → zstd → tar extract into `<out>.partial/` → verify every artifact against
  `sealpost/seal.json` → rename to `<out>`. Any mismatch deletes the partial output and exits non-zero.
- Extraction refuses absolute paths, `..`, links and anything outside `data/`.

## 10. NixOS module (`services.sealpost`)

```nix
services.sealpost = {
  enable = true;
  package = pkgs.sealpost;              # default: the flake's package
  stateDir = "/var/lib/sealpost";       # spool/ and state/ live here
  recipients = [ "age1…" ];             # default for all jobs
  credentials = { telegram-token = "/run/secrets/telegram-token"; };  # LoadCredential
  sinks.offsite = { type = "telegram"; settings = { chat_id = -100…; bot_token_file = "telegram-token"; }; };
  reporters.status = { type = "status-file"; };
  reporters.chat = { type = "telegram"; settings = { … }; };
  retryInterval = "hourly";

  jobs.example = {
    group = "sealpost-example";         # created unless it already exists
    producers = [ "example" ];          # users added to the group
    recipients = null;                  # null → top-level recipients
    sinks = [ "offsite" ]; reporters = [ "status" "chat" ];
    source = { type = "spool"; settings = { }; };
    dump = {                            # optional, null by default
      command = "example-app export --out \"$SEALPOST_OUT\"";
      user = "example"; startAt = "daily"; path = [ ];
      serviceConfig = { };              # merged into the dump unit
    };
    retry.maxAttempts = 5;
  };
};
```

`bot_token_file = "telegram-token"` (a bare name) is resolved inside `$CREDENTIALS_DIRECTORY`.

Generated units:

| Unit | Purpose |
|---|---|
| `sealpost-ship@<job>.path` | `DirectoryNotEmpty=<spool>/<job>/ready` → starts the service |
| `sealpost-ship@<job>.service` | oneshot `sealpost ship --job <job>`; the only units with network and credentials |
| `sealpost-retry.timer/.service` | `sealpost ship --all` on `retryInterval` (due retries) |
| `sealpost-dump-<job>.timer/.service` | if `dump` set: `sealpost produce <job> -- <command>` as `dump.user` |
| `sealpost-serve.service` | if any reporter offers controls: `sealpost serve` |
| `systemd-tmpfiles` rules | spool dirs, modes and default ACLs from §5 |

Hardening for ship/serve: static `sealpost` user, `ProtectSystem=strict`,
`ReadWritePaths=<stateDir>`, `PrivateTmp`, `PrivateDevices`, `NoNewPrivileges`,
`CapabilityBoundingSet=` (empty), `RestrictAddressFamilies=AF_UNIX AF_INET AF_INET6`,
`SystemCallFilter=@system-service`, `MemoryDenyWriteExecute`, `ProtectHome`, `UMask=0077`,
`LoadCredential=` for secrets. Dump units get no credentials and `ReadWritePaths` only on
their job's `incoming/`.

## 11. Threat model

| Event | Impact | Mitigation |
|---|---|---|
| Bot token leaked | Attacker can download sealed parts (still encrypted), delete messages < 48 h old, post fake index messages, spam. | age keeps contents confidential. Restore verifies hashes from the index; prefer `--from record.json` from a trusted copy. Revoke the token in BotFather; existing `file_id`s and messages survive. Use a second sink for important jobs. |
| Fake backup injected | Anyone with a recipient public key can create a valid age stream; age does not authenticate the sender. | v1: trust comes from the run record / index you choose. Future: optional signing (`seal.json` signed with an ed25519 key held by the shipper). |
| age identity leaked | Every backup sealed to it is readable by whoever holds the blobs. No forward secrecy. | Identity never on the shipping host; keep offline. Rotate by adding a new recipient and removing the old one; old backups stay exposed. |
| Shipping host compromised | Live data is exposed anyway; attacker gets the token (see above) but cannot decrypt past backups. | Same as token leak. |
| Producer compromised | Can write arbitrary data into its own spool and read its own status. Cannot read other jobs, the token, or the state dir. | Group per job; `work/` is private; symlinks rejected; `max_plain_bytes`. |
| Partial upload | Parts without an index message. | Not restorable by design; restore only starts from an index. The checkpoint resumes the upload; orphaned parts are harmless (cleanup out of scope). |
| Telegram loses or bans data | Backups gone. | Telegram is a convenience sink, not a guarantee. Multiple sinks per job; restore drills. |

## 12. Out of scope for v1

Retention and deletion of old remote objects, incremental or deduplicated backups, signing,
`RunNow` control, pull-style sources, S3 sink, Prometheus/webhook reporters (interfaces allow
all of these without core changes).
