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
    // Claimed returns runs that were claimed but never released (crash
    // recovery, runs waiting for a retry), oldest first.
    Claimed(ctx context.Context) ([]RunRef, error)
    // Claim takes exclusive ownership of a run so a producer can no longer
    // modify it, and returns a handle to read it. Claiming an already claimed
    // run reopens it (a claimed run wins over a newcomer with the same id,
    // which the core rejects). A *RunError means the run is unusable (it stays
    // claimed and is released as failed).
    Claim(ctx context.Context, ref RunRef) (Run, error)
    // Release finishes a claimed run. On success the source may delete it;
    // on final failure it must keep it for inspection. Idempotent.
    Release(ctx context.Context, ref RunRef, outcome Outcome) error
    // Reject moves an unclaimed run aside without reading it (duplicate id).
    Reject(ctx context.Context, ref RunRef, why *RunError) error
}

// Optional: makes a finally failed run claimable again (`sealpost retry`).
type Retrier interface { Retry(ctx context.Context, ref RunRef) error }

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
    // Open returns the content. The reader returns a *RunError{modified}
    // instead of io.EOF if the file changed while it was read.
    Open func() (io.ReadCloser, error)
}

// ---- Sink ----------------------------------------------------------------

type Sink interface {
    // Put stores obj. It must be idempotent for the same (job, run): it uses
    // cp to resume a previous partial attempt and to skip work already done.
    Put(ctx context.Context, obj Object, cp Checkpoint) (Locator, error)
    // Open fetches a sealed object back as one verified stream.
    Open(ctx context.Context, loc Locator) (io.ReadCloser, error)
}
// Any plugin may also implement io.Closer; core closes plugins on exit
// (flushes batched reporters, closes clients).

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
// A sink that publishes an index document may also call RegisterIndexParser, so a
// hand-downloaded index can start a restore.
type Lister interface {    // restore: discover runs (e.g. S3 prefix listing)
    List(ctx context.Context, job string) ([]Locator, error)
}
// Reserved for retention (not v1): Deleter { Delete(ctx, Locator) error }.
// Retention policy will be new core code; existing plugins stay unchanged.

// ---- Reporter ------------------------------------------------------------

type Reporter interface {
    // Report is best effort: an error is logged and never fails the run.
    Report(ctx context.Context, ev Event) error
}

type Event struct {
    Kind     EventKind   // run.claimed | run.sealed | run.succeeded | run.failed | inventory
    Instance string      // config "instance" (default: hostname), for multi-host reporters
    Time     time.Time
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
    Logger     *slog.Logger
    Secrets    SecretResolver // ReadFile(setting string) ([]byte, error); a struct; see §6
    Clients    *ClientPool    // Get(key string, new func() (any, error)) (any, error):
                              // one shared client per key, e.g. "telegram:"+tokenFile
    State      string         // private, persistent state dir for this plugin instance
    SpoolDir   string         // config spool_dir (spool source, status-file reporter)
    Instance   string         // config "instance"
    Controller Controller     // read-only view of all jobs and run records
}

func RegisterSource(typ string, f func(name string, cfg json.RawMessage, d Deps) (Source, error))
func RegisterSink(typ string, f func(name string, cfg json.RawMessage, d Deps) (Sink, error))
func RegisterReporter(typ string, f func(name string, cfg json.RawMessage, d Deps) (Reporter, error))
```

Plugins register in `init()`. Unknown `type` or invalid settings fail config load, before any
run is touched. Settings are decoded with `DisallowUnknownFields`. A job's source is instantiated once per job and
receives the job name as its `name`.

## 3. Seal (core)

Pipeline, streaming, no external binaries:

```
artifacts ─▶ archive/tar ─▶ klauspost/compress/zstd ─▶ filippo.io/age (X25519) ─▶ sha256 tee ─▶ staging file
```

- Tar layout (PAX format, deterministic order, uid/gid zeroed, names only):
  - `sealpost/manifest.json`: the producer manifest, if any.
  - `data/<artifact path>`: artifacts, lexical order. Only files are archived; empty directories are
    not preserved. Restore creates parent directories (0755 before umask) and applies each file's
    permission bits.
  - `sealpost/seal.json`: last entry; sealpost's own manifest with size and sha256 of every
    artifact (computed while streaming), job, run, tool version, `format: "sealpost/v1"`.
- Only regular files and directories. Symlinks, devices, FIFOs and sockets are rejected (run fails).
  The run dir is opened with `O_DIRECTORY|O_NOFOLLOW`; everything below it with `O_NOFOLLOW`
  relative to that fd (`openat2` `RESOLVE_BENEATH|RESOLVE_NO_SYMLINKS` where available).
- Each artifact is hashed from the same read that feeds tar, so `seal.json` always matches the
  sealed bytes. After reading a file, its size and mtime are checked against the tar header; a
  change means the producer is still writing, and the run fails with `modified`.
- zstd level configurable (default 3, 1..22). age recipients: one or more `age1…` X25519 keys or
  hybrid post-quantum `age1pq1…` keys per job (age refuses to mix the two kinds in one file);
  the shipping host never holds an identity. Recipients come from the job's `recipients`, its
  `recipients_file`, or both (§6).
- The sealed stream goes to `<state_dir>/jobs/<job>/staging/<run>.age` (0600). Staging trades disk space for:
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

Paths in `artifacts` must be canonical: relative, `/`-separated, no empty, `.` or `..` segments,
no backslash or NUL, no trailing `/`.

### 4.2 Run record: `<state_dir>/jobs/<job>/runs/<run>.json`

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
`{"code": "sink_put", "message": "…", "sink": "offsite"}`; codes are a closed set: `source_invalid`,
`permissions`, `modified`, `duplicate_run`, `too_large`, `source_io`, `seal`, `sink_put`, `internal`.

### 4.3 Status file (for producers): `spool/<job>/status/runs/<run>.json` and `status/latest.json`

Written by the `status-file` reporter. Same schema as the run record minus `recipients`, plus
`"final": true|false`. Producers read it to show "last backup ok/failed" without any credentials.

`Summary` (what a sink may publish next to the data, e.g. a Telegram caption): job, run, sealed
bytes, sealed sha256, sealpost version. Artifact names and producer labels are never published
outside the sealed object.

## 5. Spool source

Layout per job, `<spool>/<job>/`:

| Dir | Owner:group, mode | Who writes |
|---|---|---|
| `incoming/` | `sealpost:<job-group>` 2770 | producer creates `incoming/<run>/` |
| `ready/` | `sealpost:<job-group>` 2770 | producer renames `incoming/<run>` → `ready/<run>` (atomic, same fs) |
| `work/` | `sealpost:sealpost` 0700 | shipper only |
| `failed/` | `sealpost:sealpost` 0700 | shipper only |
| `status/` | `sealpost:<job-group>` 2750 | shipper only; producers read |
| `done/` | `sealpost:sealpost` 0700 | shipper only; the last `keep_succeeded` shipped runs (default 0: none) |

The `sealpost` user is a member of every job group. Producer contract: write everything under
`incoming/<run>/` with directories group `rwx` and files group `r` (umask `0007`; setgid dirs keep
the job group), close all files, then `rename` into `ready/`. `sealpost produce` enforces the modes
itself before committing. On claim the shipper checks access; a run it cannot fully read and
delete fails with `permissions`. Run ids are unique per job: the shipper moves a run whose id
already has a record to `failed/` with `duplicate_run`. `produce` defaults to
`<UTC timestamp>-<4 random hex>` ids; producers can check `status/runs/` for ids already used.

- **Claim**: `rename ready/<run> → work/<run>`. From then on the producer cannot open the files by
  path (`work/` is 0700). A producer that still holds an open fd could change bytes; §3's size and
  mtime check catches that, and the per-artifact hashes guarantee the restore matches `seal.json`.
- **Release(success)**: delete `work/<run>` (source setting `keep_succeeded: N` moves it to `done/`
  and keeps the last N).
- **Pending** quarantines anything in `ready/` that is not a directory with a valid run id (moved to
  `failed/`), so `ready/` always drains. A run directory the shipper may not rename (not group
  writable) cannot be moved: an error is logged, no record is written, it counts as a failure of the
  invocation and the directory stays in `ready/` until an operator fixes or removes it. It is tried
  once per invocation, so there is no loop. Files with several hard links are rejected (`source_invalid`).
- **Reject** (duplicate ids): the run is renamed to `failed/<run>.rejected-<ns>`, without a record.
- **Claimed** lists `work/`; a run there without a record (crash between claim and first save) gets a
  fresh record.
- **Release(final failure)**: move to `failed/<run>`; an operator retries with
  `sealpost retry <job> <run>` (resets attempts and sink results, moves the run back to `work/` and
  ships it right away unless `--no-ship`) or deletes it.
- **Locking**: `flock` on `<state_dir>/jobs/<job>/lock` per job. A second shipper waits for the lock (bounded,
  default 30 min) rather than exiting, so `ready/` is always drained when a ship exits.
- **Draining**: a ship invocation never leaves a run in `ready/`: invalid runs go to `failed/`, so the
  `DirectoryNotEmpty` path unit cannot loop.
- A helper, `sealpost produce <job> [--run ID] -- <cmd…>`, runs `cmd` with `$SEALPOST_OUT` set to a
  fresh `incoming/<run>/`, commits it on exit 0 and deletes it otherwise. Producers that are not
  shell commands (an app's own "Back up now") implement the two-step contract directly.

## 6. Configuration

One JSON file (the NixOS module generates it). Secrets never appear in it: any setting ending in
`_file` names a file to read, and `${CREDENTIALS_DIRECTORY}` is expanded so systemd credentials work. A bare name with no `/` is
resolved inside `$CREDENTIALS_DIRECTORY`.

A job's `recipients_file` follows the same rules. It lists one recipient per line, with blank
lines and `#` comments ignored, and keeps public keys out of the config and the Nix store for
deployments that don't want them published. It is read every time a run is sealed, so a rotated
file applies to the next run. A job needs `recipients`, `recipients_file`, or both. If the file
is missing, unreadable, holds no recipient or has an invalid line, the run fails with `seal`
before anything is encrypted or uploaded, and is retried like any other failure.

```json
{
  "version": 1,
  "instance": "backup-host-1",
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
      "recipients_file": "age-recipients",
      "sinks": ["offsite"],
      "optional_sinks": [],
      "reporters": ["status", "chat"],
      "zstd_level": 3,
      "retry": {"max_attempts": 5, "backoff": "1h"}
    }
  }
}
```

A run succeeds when every sink in `sinks` succeeded; failures in `optional_sinks` are recorded
but do not fail the run. Instances are named and shared across jobs. Plugins that talk to the same service with the same
credential share one client through `Deps.Clients` (one Telegram bot client serves the sink and the
reporter).

## 7. Ship loop and failure semantics

`sealpost ship --job J` (or `--all`):

1. Lock job. Emit `inventory` once per invocation.
2. Resume runs in `work/` whose record is non-terminal: `retrying` and due, or `claimed`, `sealing`
   or `uploading` (left by a crash; this counts as an attempt). Then claim `ready/` runs, oldest first.
3. Seal to staging (skipped if a staged file with the recorded sha256 exists). Emit `run.sealed`.
4. For each sink not yet `succeeded`: `Put` with its checkpoint. Sinks retry transient errors
   internally (backoff, honour rate-limit hints); `Put` returns only on success or a permanent /
   exhausted error.
5. All required sinks succeeded → `succeeded`, `Release(success)`, delete staging, `run.succeeded`.
   Otherwise `attempts++`; if `attempts < max_attempts` → `retrying` with `next_attempt_at`,
   `run.failed{final:false}`; else `failed`, `Release(failure)`, `run.failed{final:true}`.

Idempotency: `(job, run)` is the key everywhere. A succeeded run id is never shipped again. Sink
checkpoints make a resumed `Put` skip finished parts. Exit code: 0 if every run handled this
invocation succeeded or was scheduled for retry, 1 on final failures, rejected runs or config errors.
Deterministic failures (`source_invalid`, `permissions`, `duplicate_run`, `too_large`) fail finally
at once; the others are retried up to `max_attempts` (flat `backoff`, default 1 h). A shipper that is
interrupted by a signal records the run as due again without counting an attempt.

## 8. Telegram plugins

Both use one bot client per token, with 429 `retry_after` handling and a configurable `api_url`
(lets tests point at a fake Bot API).

### 8.1 `telegram` sink

- Settings: `bot_token_file`, `chat_id` (required to store, not to restore), `api_url`, `single_bytes`
  (default 49 000 000, or `part_bytes` when only that is set; at most 49 000 000, or 2 000 000 000
  with a local server, below), `part_bytes`
  (1 to 20 000 000), `topics`. The topic cache is `topics.json` in the plugin state dir, guarded by a
  file lock and keyed by chat id.
- Chat: a **forum supergroup** (channels have no topics). The bot needs "manage topics" and
  "pin messages" admin rights.
- One topic per job, created on first use (`createForumTopic`, name = job). Topic ids are cached in
  the sink's state dir; `topics: {job: id}` in settings pins them explicitly.
- One message when possible: an object of up to `single_bytes` is one `sendDocument`,
  `<job>-<run>.age`, with a caption carrying the `Summary` and the restore command. There is no index
  message; the locator embeds the index instead (`index`). Bots can upload 50 MB but download only
  20 MB, so an object between the two must be saved from the chat by hand to restore it. Set
  `single_bytes` to 20000000 to keep every object fetchable with the bot token.
- Local Bot API server: a self-hosted `telegram-bot-api --local` takes uploads of up to 2000 MB.
  Point `api_url` at it and raise `single_bytes`; the default stays 49 MB because a server without
  `--local` keeps the public limits. Uploads are streamed, never held in memory. Such a server
  answers `getFile` with a path on its own disk, so while `api_url` points at one, runs are restored
  from files saved by hand. The server hangs up 500 s after receiving a file but may still post it, so
  a slower upload counts as failed and each retry of the run can post another copy. Keep
  `single_bytes` below the server's upload speed times 500 s (2 GB needs 4 MB/s).
- Parts: a larger object is cut into `part_bytes` pieces (default 19 MiB, max 20 000 000, since
  `getFile` only serves files up to 20 MB). Each part is a `sendDocument`
  (`<job>-<run>.part0001of0003`, silent). The checkpoint stores `message_id`, `file_id`, size and
  sha256 per part.
- Index: after all parts, one `sendDocument` of `<job>-<run>.index.json` with a caption carrying
  the `Summary`. Content per `docs/schemas/telegram-index.v1.schema.json`: job, run, chat, topic,
  sealed size and sha256, and for every part its size, sha256, `message_id` and `file_id`.
- Locator data: `{chat_id, topic_id, index_message_id, index_file_id}`, or `{chat_id, topic_id, index}`
  for a single document.
- Open: fetch the index by `index_file_id`, then each part by its `file_id` via `getFile`, verify
  each part's sha256, and stream the concatenation; the total sha256 is checked at EOF.
- `file_id`s only work for the bot that received them. Bots cannot read history or fetch a message
  by id, but `forwardMessage` returns the full `Message` including `document.file_id`. So when a
  `file_id` is rejected (another bot, or only a message link is known), Open forwards that message
  (index, then each part by the `message_id` in the index) into the same chat's General topic,
  takes the fresh `file_id`, and deletes the copy. This needs the bot to be an admin of the group
  and the group's "restrict saving content" setting off. To be checked against the live API before
  release.
- In a private chat with the bot there is no other admin bot that could forward, and no message
  links. If the bot is lost, save the files by hand (section 9). A revoked token is not a lost bot.
- RefParser: accepts links to the index message or to a single document, `https://t.me/c/<id>/<topic>/<msg>` or
  `https://t.me/c/<id>/<msg>`; the Bot API chat id is `-100<id>`.
- Not in v1: deleting old messages (bots can only delete messages younger than 48 h).

### 8.2 `telegram` reporter

- Settings: `bot_token_file`, `chat_id`, `api_url`, `status_topic` (name, default `Status`),
  `status_topic_id` (use an existing topic), `topics` (job to topic id, for failures and notices),
  `notices` (default false), `controls` (`allowed_user_ids`, required and non-empty when present).
- Chat: a forum supergroup, or a private chat with the bot that has topics enabled (the topic calls
  are the same). The bot needs "manage topics" and "pin messages" in a group.
- A `Status` topic with one pinned message per sealpost `instance`, edited after every event: one
  line per job with last result, age and size, rendered from `Deps.Controller` (all jobs), not from
  the single event (the event's record overrides the controller's view of its own job, which may lag).
  Concurrent ship processes serialise on a `flock` in the reporter's state dir, where the topic and
  pinned message ids are stored (`status.json`). "message is not modified" is not an error; a deleted
  status message or topic is recreated.
- Final failures are always posted with notification, in the job's topic from `topics` or else in the
  Status topic. Optional per-run notices (`notices`, off by default; the index message already
  shows success) are silent and go to the same place.
- Controls (`sealpost serve`, which hosts every reporter that implements `Controls`): long-polls
  `getUpdates` and answers `/status [job]` and `/jobs` in the topic the command came from. Commands
  are accepted only from `chat_id` and from `allowed_user_ids`; everything else is ignored silently.
  The update offset is stored in the state dir so acknowledged commands are not replayed. Only one
  process may poll per bot token, so `ship` never polls.

## 9. Restore

```
sealpost restore <run.age|index.json|record.json|ref> --identity <age-key-file> [--out <dir>] [sink flags]
sealpost verify  <run.age|index.json|record.json|ref> [sink flags]      # fetch + hash check, no key needed
```

- The input is an argument, anywhere among the flags, or `--from`. `--identity` is always
  required, so the key in use is never a surprise; `--out` defaults to `./<job>-<run>`, named by the archive.
- **Disaster path, needs only the destination account and the identity:** save the run's
  `.age` file and pass it. For a split run, save the index and part files into one folder and pass the index. Parts are matched by size and sha256, not by name,
  and the sink is never contacted. If parts are missing and sink settings are given
  (`--set bot_token_file=./token`; the type comes from the index), the whole object is fetched
  through the sink instead. A sink opts in with `plugin.RegisterIndexParser`.

- Works without the shipping host: the sink is built generically from `--sink <type>` plus
  `--set key=value` settings (the same keys as in config, so `--set bot_token_file=./token`), or
  from `--config <file> --sink-name <name>`. No plugin-specific flags, so new sinks need no CLI
  changes. A sink ref is e.g. a Telegram message link; a run record / status file
  already contains the locator.
- Flow: `Sink.Open` (per-part and total sha256 verified) → age decrypt (authenticated, detects
  truncation) → zstd → tar extract into `<out>.partial/` → verify every artifact against
  `sealpost/seal.json` → rename to `<out>`. Any mismatch deletes the partial output and exits non-zero.
- Extraction refuses absolute paths, `..`, links and anything outside `data/`.

## 10. NixOS module (`services.sealpost`)

```nix
services.sealpost = {
  enable = true;
  package = pkgs.sealpost;              # default: the flake's package
  instance = config.networking.hostName;
  dataDir = "/var/lib/sealpost";        # holds spool/ and state/
  recipients = [ "age1…" ];             # default for all jobs
  recipientsFile = "age-recipients";    # default for all jobs; a credential name or a path
  credentials = { telegram-token = "/run/secrets/telegram-token"; };  # LoadCredential
  sinks.offsite = { type = "telegram"; settings = { chat_id = -100…; bot_token_file = "telegram-token"; }; };
  reporters.status = { type = "status-file"; };
  reporters.chat = { type = "telegram"; settings = { … }; };
  retryInterval = "hourly";

  jobs.example = {
    group = "sealpost-example";         # created unless it already exists
    producers = [ "example" ];          # users added to the group
    recipients = null;                  # null → top-level recipients
    recipientsFile = null;              # null → top-level recipientsFile
    sinks = [ "offsite" ]; optionalSinks = [ ]; reporters = [ "status" "chat" ];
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
| `sealpost-ship@<job>.service` | oneshot `sealpost ship --job <job>` |
| `sealpost-retry.timer/.service` | `sealpost ship --all` on `retryInterval` (due retries) |
| `sealpost-dump-<job>.timer/.service` | if `dump` set: `sealpost produce <job> -- <command>` as `dump.user` |
| `sealpost-serve.service` | if any reporter offers controls: `sealpost serve` |
| `systemd-tmpfiles` rules | spool dirs and modes from §5; the `sealpost` user joins every job group |

Only the ship, retry and serve units get network and credentials; all three share this hardening:
static `sealpost` user, `ProtectSystem=strict`,
`ReadWritePaths=<dataDir>`, `PrivateTmp`, `PrivateDevices`, `NoNewPrivileges`,
`CapabilityBoundingSet=` (empty), `RestrictAddressFamilies=AF_UNIX AF_INET AF_INET6`,
`SystemCallFilter=@system-service`, `MemoryDenyWriteExecute`, `ProtectHome`, `UMask=0077`,
`LoadCredential=` for secrets. Dump units get no credentials and `ReadWritePaths` only on
their job's spool directory, with `UMask=0007` (one mount: separate mounts for `incoming/` and
`ready/` would make the commit rename fail with EXDEV; file modes keep the producer out of the rest).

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

Retention and deletion of old remote objects (needs the reserved `Deleter` capability and a core
policy), incremental or deduplicated backups, signing, `RunNow` control, pull-style sources.
An S3 sink and Prometheus / webhook reporters fit the v1 interfaces without core changes.
