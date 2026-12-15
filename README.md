# dcache tools

Tools for working with dCache:

- **`dcache_cp`** — Copy files to/from dCache with **Adler-32 checksum verification**.
  Downloads include automatic **tape staging** (bulk pin) and optional destaging.
- **`dcache_mv`** — Move files to/from dCache by running a verified copy and then
  deleting the source file only after success.
- **`dcache_ls`** — List dCache directory contents like `ls`, with file locality
  and pin status.

## Requirements

- Python ≥ 3.9 (standard library only; `certifi` is used if present)
- `curl` (uploads of very large files, see *Upload flow*; also a download fallback)
- An rclone WebDAV config for the dCache remote (typically a macaroon `.conf`)

That is all an **upload** (and `dcache_ls`) needs: checksums and listings are read
from the dCache REST API in Python, and rclone is downloaded automatically.
[`ada`](https://github.com/sara-nl/SpiderScripts) (SURF's dCache API tool, a bash
script that needs `curl` and `jq`) is only fetched and used for **downloads**
(tape staging), `--quota-pool`, or when chosen explicitly with `--ada`, `$ADA`
or `DCACHE_CP_CHECKSUM=ada`.

- **rclone**: uses `$DCACHE_CP_RCLONE`, else `rclone` on `PATH`, else a cached copy in
  `~/.local/share/dcache_cp/rclone`. If none exists, the current official release
  for your platform (Linux/macOS, amd64/arm64) is downloaded from
  `downloads.rclone.org`, verified against its `SHA256SUMS`, and cached. If that
  fails, the tool stops before transferring anything and tells you how to install rclone.
- **ada** (only when needed, see above): uses `$ADA`, else a copy cached in
  `~/.local/share/dcache_cp/ada` that is refreshed from GitHub at most once per day.

Downloads fall back to the `certifi` CA bundle (and then to `curl`) when
Python's own certificate store is missing, as happens with relocated conda
environments or python.org builds on macOS.

## Installation

```bash
# From the dcache_cp directory:
pip install .

# Or in development / editable mode:
pip install -e .
```

Or straight from GitHub (no clone needed):

```bash
pip install git+https://github.com/holstegelab/dcache_cp.git
```

This installs the `dcache_cp`, `dcache_mv`, and `dcache_ls` commands.

On a minimal server without git or pip, run it straight from the source archive
(no build step, no third-party packages):

```bash
curl -L -o dcache_cp.tar.gz https://github.com/holstegelab/dcache_cp/archive/refs/heads/main.tar.gz
tar xzf dcache_cp.tar.gz
export PYTHONPATH=$PWD/dcache_cp-main/src
python3 -m dcache_cp.cli --help      # = dcache_cp
python3 -m dcache_cp.ls  --help      # = dcache_ls
```

### Uploading with a macaroon you received

Collaborators who were sent an upload macaroon (an rclone `.conf` file) can keep
it anywhere and pass it with `--config`. With a single-section config, any
prefix works; the remote root (`remote:/`) is the folder the macaroon is
confined to:

```bash
dcache_cp --config ./eadb_wgs_upload.conf --dry-run /path/to/data/ eadb_wgs_upload:/ -R
dcache_cp --config ./eadb_wgs_upload.conf           /path/to/data/ eadb_wgs_upload:/ -R
dcache_ls --config ./eadb_wgs_upload.conf -lRH --checksum eadb_wgs_upload:/
```

Re-running the same command resumes: files already uploaded with a matching
checksum are skipped. A macaroon without `DELETE` cannot overwrite: if a
*different* file already exists, that file is refused before anything is uploaded.
Add `--replace-existing` to replace it and keep the old version (see
[Existing files](#existing-files)). Interrupted uploads may leave
`.dcache-cp-*.part` files that the data owner must remove.

Before transferring, `dcache_cp`/`dcache_ls` check the macaroon and stop with a
clear message instead of retrying every file: an expired macaroon is detected
offline (and a warning is shown if it expires within 7 days), and a macaroon that
dCache rejects (HTTP 401, e.g. this machine's IP is outside the macaroon's
allowed range) is reported with dCache's reason. `--dry-run` only does the
offline check.

## Quick start

```bash
# Upload a directory to dCache
dcache_cp ./experiment_results/ dcache:/results/ -R

# Move a file into dCache (delete local source after verified upload)
dcache_mv ./sample.bam dcache:/results/sample.bam

# Download from dCache (stages from tape automatically, in batches)
dcache_cp dcache:/results/ ./local_copy/ -R

# Download a single file to an exact local filename
dcache_cp dcache:/results/sample.bam ./renamed.bam

# Move a file out of dCache (delete remote source after verified download)
dcache_mv dcache:/results/sample.bam ./sample.bam

# Download using a custom remote prefix (uses ~/macaroons/analysis.conf)
dcache_cp analysis:/archive/run42/ ./run42/ -R

# From a two-column TSV file list
dcache_cp --file-list transfers.tsv

# With quota tracking in the progress bar
dcache_cp dcache:/data/ ./data/ -R --quota-pool agh_rwtapepools
```

## How it works

### Direction detection

The `dcache:` (or any custom) prefix on **source** or **destination** determines
the transfer direction:

| Command | Direction |
|---|---|
| `dcache_cp ./local dcache:/remote` | Upload |
| `dcache_cp dcache:/remote ./local` | Download |

### Config file resolution

The prefix name selects the rclone config / macaroon file:

| Prefix | Config file tried first |
|---|---|
| `dcache:` | `~/macaroons/dcache.conf` |
| `analysis:` | `~/macaroons/analysis.conf` |
| `mystore:` | `~/macaroons/mystore.conf` |

If not found in `~/macaroons/`, the tool searches project-level directories:

- **Snellius**: reads the `MYQUOTA_PROJECTSPACES` environment variable
  (space-separated project names) and checks
  `/gpfs/work*/0/<project>/macaroons/<prefix>.conf`.
  Falls back to the user's UNIX group names when the env var is unset.
- **Spider**: uses the user's UNIX group memberships to check
  `/project/<group>/Data/macaroons/<prefix>.conf` — no directory scanning.

Falls back to `$RCLONE_CONFIG`, `~/config/rclone/rclone.conf`,
`~/.config/rclone/rclone.conf` if no match is found.
Use `--config` to override explicitly. The config section is chosen with
`--remote`; if the config has a single section it is used regardless of the
prefix you typed.

### Download destinations and dry runs

A single remote file is copied to the exact local destination filename. If the
destination is an existing directory or ends with `/`, the source filename is
appended instead. Multiple remote sources always use a destination directory.
Directory downloads place the directory's contents under the local destination.

Both `dcache_cp --dry-run` and `dcache_mv --dry-run` stop after planning. They may
list remote paths to build the plan, but do not compare checksums, stage data,
copy files, or delete sources. Already verified files remain in the preview;
checksum-based skipping happens only during an actual transfer.

### Pool sidecar file

Place a plain-text `.pool` file next to the config to enable automatic quota
tracking without `--quota-pool`:

```
# ~/macaroons/dcache.pool
agh_rwtapepools
```

When `dcache_cp` resolves `~/macaroons/dcache.conf`, it also checks for
`~/macaroons/dcache.pool`.  If found, the poolgroup inside is used for
`ada --space` quota queries — no need for `--quota-pool` on every invocation.

### Upload flow

1. Enumerate local files. A directory source keeps its name under a directory
   destination (`data/` → `remote:/batch1/data/…`). An empty destination
   (`remote:` or `remote:/`) is the remote root and is treated as a directory.
   Symlinks are followed: a linked file is uploaded under the link's name with the
   target's content, and a linked directory is descended into (so batches can be
   assembled with links). A broken symlink, an unreadable directory, or a symlink
   loop stops the run instead of silently skipping data. `dcache_mv` refuses
   directory symlinks inside the tree, so it never deletes shared target data.
2. For each file (parallel, `--workers` threads):
   - Skip if remote checksum already matches (`--no-skip-verified` to disable)
   - Copy to a unique temporary remote file using `rclone copyto --ignore-times`
     (files of 100 GiB or more are sent with `curl` instead, see below)
   - Verify Adler-32 and confirm the local source is unchanged
   - Promote the verified temporary copy with `rclone moveto --ignore-times --no-check-dest`
   - Retry failed copies or verification (up to `--max-retries`)

**Large files.** rclone's TLS client aborts a single WebDAV upload once about
2^37 bytes (128 GiB) have crossed one connection: the whole file is sent, then the
transfer fails with `local error: tls: unexpected message`, on every retry. Files
of at least 100 GiB are therefore uploaded with `curl` (OpenSSL), with the bearer
token passed in a private header file rather than on the command line. Checksum
verification and promotion are unchanged. Set `DCACHE_CP_CURL_UPLOAD_BYTES` to
change the threshold, or to `0` to always use rclone.

Existing destinations survive copy and verification failures. Cleanup removes
only the temporary copy. If upload promotion fails, any remaining verified
temporary file is retained and its path is reported for recovery.
Allow space for a complete temporary copy alongside an existing destination.
Interrupted transfers may leave temporary files; inspect them before removing
them or retrying, and retain the source until verification succeeds.

#### Existing files

| File on dCache | Default | `--replace-existing` |
|---|---|---|
| Same checksum | skipped | skipped |
| Different, macaroon has `DELETE` | overwritten, with a warning | old file kept, see below |
| Different, macaroon lacks `DELETE` | refused before uploading | old file kept, see below |

With `--replace-existing` the new file is first uploaded and verified. Then the old
file is renamed to `<name>.replaced-<YYYYMMDD-HHMMSS>-<adler32>` and the new one gets
the final name. This needs `MANAGE`, not `DELETE`. If a rename fails, the old file is
put back. Nothing is deleted: old versions keep using space, are listed in the transfer
summary, and are included when the directory is downloaded.

### Download flow

1. Enumerate remote files via `rclone lsjson`
2. Unless `--no-skip-verified` is set, compare existing local files against remote
  checksums first and skip already verified files before staging them
3. Check which files are already ONLINE (one REST lookup per directory). Those
   are downloaded right away without a stage request or pin, so a fully online
   download needs no `ada`, no STAGE permission and no polling. Should dCache
   evict such a cached copy before it is read, the failed download is not
   counted; the file is staged with the rest. `--stage-all` stages and pins
   every file instead (the old behaviour, guaranteeing files stay online).
4. Process the remaining files in batches of `--stage-batch` (default 10000, also limited by `--stage-batch-bytes`) to avoid exceeding staging area:
   - **Stage** the batch via `ada --stage --from-file`
   - If the initial ADA stage command or a per-file stage request fails, `dcache_cp`
     falls back to authenticated 1-byte WebDAV reads to trigger dCache's normal
     on-read staging path for those files
   - **Poll** each file and its PIN request; download once it is ONLINE and its
     requested pin has completed
   - **Download** in parallel to unique local temporary files, verify Adler-32,
     then atomically replace the final filenames
   - **Destage** the batch after its downloads finish, releasing only pins belonging
     to its stage request IDs. Wait for UNPIN completion before staging another batch
5. Repeat for the next batch

At most one batch of this command's explicit pins is active at a time. Released
copies may remain cached, and other jobs share the pool: batch limits are not a
space reservation. WebDAV fallback reads do not guarantee explicit pins.

Online files are detected automatically. `--no-stage` never stages (files only
on tape then fail to download). Use `--no-destage` to keep
them pinned. With `--no-destage`, the entire retained set must fit the configured
file and byte limits. A file larger than `--stage-batch-bytes` is rejected before
staging; increase the limit explicitly. Failed pin release prevents the next batch.
Cleanup has a 120-second budget. Pending owned PIN requests are cancelled and
settled before their pins are released. Cleanup never releases another request's
pins, including when staging used only the WebDAV fallback.

Each unique remote source is staged once per batch. Copy requests for that source
to several local destinations are all preserved. Bearer tokens are passed to curl
through owner-only temporary header files rather than command-line arguments.
The tool follows ADA's returned bulk-request URLs for status and release, so
this also works with ADA versions lacking `--stat-request`. Paginated target
statuses are checked, and UUIDs in filenames are not mistaken for request IDs.

### Move flow

`dcache_mv` reuses the same transfer engine as `dcache_cp`, but deletes the
source only after the copy has been checksum-verified.

- Upload move: verified upload, then delete the local source file
- Download move: verified download, then delete the remote source file
- Moves use fresh local checksums and recheck source identity/content immediately
  before deletion. Keep move inputs quiescent: external writers must not modify
  the source or destination while a move is running.
- A file symlink upload copies its target and removes only the requested link.
  Moving through a directory symlink is rejected; select its explicit target.
- Recursive moves delete transferred source files, but do not remove now-empty
  source directories
- In `--file-list` mode, resumed move rows are skipped when the source is
  already gone but the destination file already exists

### File list mode

Instead of source/destination arguments, provide a two-column TSV file:

```tsv
# Upload example
./sample_01.bam	dcache:/bams/sample_01.bam
./sample_02.bam	dcache:/bams/sample_02.bam

# Download example
dcache:/results/out.vcf	./results/out.vcf
dcache:/results/out.bam	./results/out.bam
```

Rules:
- Tab-separated, two columns: source and destination
- Exactly one column must have a remote prefix (e.g. `dcache:`)
- All rows must be the same direction (all uploads or all downloads)
- Lines starting with `#` are comments; blank lines are skipped
- Quoted TSV fields are supported; exactly two columns are required
- Every destination must be unique, with no overlapping file/child paths
- Use one remote prefix per invocation. A move source may appear only once;
  copy it to all required destinations before moving it

`--remote` selects the same config section for rclone and ADA. Both literal
`bearer_token` and `bearer_token_command` configurations are supported; ADA gets
only the selected token in an owner-only temporary config. Percent-encoded URLs
are read literally. `--ada` and help/version output do not trigger default ADA
resolution or downloads. Metadata commands have a 120-second bound, and checksum
and staging calls also respect their remaining command deadlines. Cancellation
stops queued work and terminates active subprocess groups.

```bash
dcache_cp --file-list transfers.tsv
```

For a download list naming exact physical files, add `--literal-file-list` to
skip listing their parent directories and resolving logical bundle members:

```bash
dcache_cp --file-list downloads.tsv --literal-file-list
```

The short-read pipeline uses this after selecting and staging samples from its
dCache inventory. This option is limited to download copies; uploads and
`dcache_mv` are rejected. Staging, retries, Adler-32 verification, resume checks,
and atomic installation still apply. Missing remote files fail during transfer.
File sizes are unknown during planning, so byte totals and byte-based staging
limits cannot account for these files; `--stage-batch` still limits their count.
Use `--no-stage` when a preceding step has already staged and pinned the files.

### Quota tracking

Pass `--quota-pool <poolgroup>` to show live dCache storage quota in the
progress bar.  The quota is fetched via `ada --space <poolgroup>` and
refreshed every 2 minutes.

```bash
dcache_cp ./data/ dcache:/archive/data/ -R --quota-pool agh_rwtapepools
```

The progress bar will show available space, pinned capacity, and totals.
The final summary also prints the current quota state.

### Bundling small files

When uploading directories with many small files, `--bundle-small-files` packs
eligible files into SquashFS archives before uploading.  This dramatically
reduces the number of physical objects on dCache (and therefore tape overhead)
while keeping the logical file structure intact.

```bash
# Upload with bundling
dcache_cp ./many_small_files/ dcache:/archive/run42/ -R --bundle-small-files

# Multiple source directories (each bundled independently)
dcache_cp ./dir1/ ./dir2/ dcache:/archive/ -R --bundle-small-files

# Download transparently unpacks bundles back to individual files
dcache_cp dcache:/archive/run42/ ./local_copy/ -R
```

How it works:

1. Files smaller than `--bundle-max-file-size` (default 64 MiB) in directories
   whose total exceeds `--bundle-min-dir-total` (default 256 MiB) are grouped
   into SquashFS bundles (zstd compressed, 1 MiB blocks)
2. Bundle metadata is stored as dCache extended attributes (xattrs) on both the
   anchor directory and the bundle object — no sidecar database needed
3. Re-running the same upload is incremental: unchanged bundles are reused,
   only new/modified files produce new bundle generations
4. Downloads transparently read bundle xattrs and extract individual members,
   either via sparse reads or full bundle download + local extraction
5. `dcache_ls` shows bundled files as logical members under a `bundles:` section

Bundling options:

| Flag | Default | Description |
|---|---|---|
| `--bundle-small-files` | off | Enable bundling for uploads |
| `--bundle-target-size SIZE` | 1GiB | Target uncompressed bytes per bundle |
| `--bundle-max-file-size SIZE` | 64MiB | Max file size eligible for bundling |
| `--bundle-min-dir-total SIZE` | 256MiB | Min directory total before bundling activates |
| `--bundle-max-members N` | 10000 | Max members per bundle |
| `--no-unpack-bundles` | off | Download raw `.dcpbundle` objects without unpacking |
| `--ignore-bundle-xattrs` | off | Ignore bundle xattrs, treat as plain files |

## Options

```
positional arguments:
  path [path ...]      Source(s) and destination. Last argument is the destination
                       (prefix with <remote>: for dCache). Multiple sources supported.

options:
  --file-list TSV      Two-column TSV: source<TAB>destination per line
  --literal-file-list  Download exact file-list paths without parent listings
  -R, --recursive      Copy directories recursively
  --config PATH        rclone config file override
  --remote NAME        rclone remote name (default: only section in config)
  --ada CMD            ada executable (default: ada or $ADA)
  --api URL            dCache API URL override
  --dry-run            Show planned transfers without copying
  --no-skip-verified   Re-transfer even if checksum already matches
  --replace-existing   Upload: keep a different existing file under another name
  --workers N          Concurrent transfer threads (default: 4)
  --max-retries N      Max retries on checksum mismatch (default: 3)
  --retry-wait SEC     Seconds between retries (default: 60)
  --copy-timeout VAL   rclone idle --timeout value (default: 300m)
  --checksum-timeout N Max seconds to wait for dCache checksum (default: 14400 = 4h)
  --bundle-small-files Bundle small files into SquashFS archives on upload
  --bundle-target-size Target bytes per bundle (default: 1GiB)
  --bundle-max-file-size Max file size for bundling (default: 64MiB)
  --bundle-min-dir-total Min dir total to activate bundling (default: 256MiB)
  --bundle-max-members Max members per bundle (default: 10000)
  --no-unpack-bundles  Download raw bundle objects without unpacking
  --ignore-bundle-xattrs Ignore bundle xattrs, treat remote as plain files
  --no-stage           Never stage, download everything directly (download only)
  --stage-all          Also stage and pin files that are already online
  --no-destage         Keep files staged after download
  --stage-batch N      Files to stage per batch (default: 10000)
  --stage-batch-bytes N Max staged bytes (default: 5497558138880 = 5 TiB)
  --stage-timeout SEC  Max wait for staging (default: 86400 = 24h)
  --stage-poll SEC     Poll interval for staging (default: 60)
  --stage-lifetime DUR Pin lifetime (default: 7D)
  --quota-pool GROUP   Show live quota from ada --space in progress bar
  --verbose            Debug logging
  --version            Show version
```

## Environment variables

| Variable | Effect |
|---|---|
| `RCLONE_CONFIG` | Default rclone config path |
| `RCLONE_REMOTE` | Default remote name |
| `ADA` | Path to ada executable |
| `DCACHE_CP_CHECKSUM` | `ada` to use ada instead of the built-in REST client for checksums/listing |
| `DCACHE_CP_RCLONE` | Path to rclone executable (skips PATH lookup and auto-download) |
| `DCACHE_CP_CURL_UPLOAD_BYTES` | Size at or above which uploads use curl (default 100 GiB; 0 disables) |
| `DCACHE_API` / `ADA_API` | dCache API URL (see [API address](#api-address)) |
| `MYQUOTA_PROJECTSPACES` | Space-separated project names for Snellius config discovery |

## API address

Files are transferred over WebDAV (the `url` in the rclone config). Checksums come
from the dCache REST API, which can be on another host and port. Its address is the
first of: `--api`, `$DCACHE_API` / `$ADA_API`, `api = URL` in the rclone config,
`api=` in `~/.ada/ada.conf` or `/etc/ada.conf`, and otherwise a guess from the
WebDAV URL: `https://dcacheview.grid.surfsara.nl:22880/api/v1` for SURF's
`webdav*.grid.surfsara.nl` hosts, `<webdav host>/api/v1` for others.

The address is checked before anything is transferred. If it is not a dCache REST
API the run stops; if it cannot be reached you get a warning, usually because a
firewall blocks outgoing connections to that port (22880 at SURF).

## Example output

```
2026-04-01 10:00:00 [INFO] version : dcache_cp 0.1.0 (facfa3a 2026-12-01)
2026-04-01 10:00:00 [INFO] config  : /home/user/macaroons/dcache.conf
2026-04-01 10:00:00 [INFO] remote  : dcache_webdav
2026-04-01 10:00:00 [INFO] mode    : upload
2026-04-01 10:00:00 [INFO] files   : 42 (1.3GiB)
2026-04-01 10:00:00 [INFO] workers : 4  retries: 3  skip-verified: yes

  ████████████████████░░░░░░░░░░  28/42 files  890.2MiB/1.3GiB  05:12<01:58  | quota: 2.1TiB avail / 10.0TiB total  pinned: 1.5TiB

2026-04-01 10:05:30 [INFO]
2026-04-01 10:05:30 [INFO] ====== transfer summary ======
2026-04-01 10:05:30 [INFO]   direction : upload
2026-04-01 10:05:30 [INFO]   version   : 0.1.0 (facfa3a 2026-12-01)
2026-04-01 10:05:30 [INFO]   planned   : 42 files, 1.3GiB
2026-04-01 10:05:30 [INFO]   uploaded  : 42 files, 1.3GiB
2026-04-01 10:05:30 [INFO]   elapsed   : 05:30
2026-04-01 10:05:30 [INFO]   speed     : 4.1MiB/s
2026-04-01 10:05:30 [INFO]   status    : COMPLETED
2026-04-01 10:05:30 [INFO] ==============================
```

---

## dcache_ls

List dCache directory contents like the standard `ls` command, with
optional columns for file locality (ONLINE / NEARLINE), pin lifetime,
and Adler-32 checksums.

### Quick start

```bash
# Simple listing
dcache_ls dcache:/data/

# Long format with human-readable sizes
dcache_ls -lH dcache:/data/

# Show pin lifetime and locality
dcache_ls -l --pin dcache:/data/

# Recursive listing with checksums
dcache_ls -lR --checksum dcache:/data/

# Custom prefix (uses ~/macaroons/analysis.conf)
dcache_ls -l analysis:/archive/run42/

# Hide bundle-aware listing (physical files only)
dcache_ls --no-bundles dcache:/data/

# Reveal logically deleted bundle members
dcache_ls --show-deleted-bundles dcache:/data/
```

### Bundle awareness

When a directory contains bundled files (uploaded with `--bundle-small-files`),
`dcache_ls` automatically resolves bundle xattrs and shows logical members
grouped by bundle object under a `bundles:` section.  Members that have been
deprecated (superseded by a newer generation) are shown by default with a
`[deprecated]` tag and a per-bundle health summary.  Logically deleted members
stay hidden unless `--show-deleted-bundles` is passed, in which case they are
shown with a `[deleted]` tag.

### Output

The long format (`-l`) shows permissions, owner, group, size, date,
and file name — just like `ls -l`.  Extra columns are added with flags:

| Flag | Column | Description |
|---|---|---|
| *(default with -l)* | locality | File locality: ONLINE (green), NEARLINE (yellow) |
| `--pin` | pin | Pin/staging lifetime remaining |
| `--checksum` | checksum | Adler-32 checksum (one API call per file) |
| `--no-locality` | | Hide the locality column |
| `--show-deleted-bundles` | | Reveal logically deleted bundle members in bundle-aware output |

Directories are shown in bold blue, symlinks in cyan.  ONLINE files
are green, NEARLINE files are yellow.  Colors respect `NO_COLOR` and
non-TTY output.

The summary line at the bottom shows file/directory counts and an
online/nearline breakdown.

### Options

```
positional arguments:
  path                 Remote path (prefix with <remote>:)

options:
  -l, --long           Long listing format
  -H, --human-readable Human-readable sizes (e.g. 1.5GiB)
  -R, --recursive      List directories recursively
  --pin                Show pin/staging lifetime column
  --locality           Show file locality column (default with -l)
  --no-locality        Hide file locality column
  --checksum           Show Adler-32 checksum column
  --bundles            Show bundle-aware logical members (default)
  --no-bundles         Hide bundle-aware logical members
  --show-deleted-bundles
                       Reveal logically deleted bundle members in bundle-aware output
  --config PATH        rclone config file override
  --remote NAME        rclone remote name
  --ada CMD            ada executable (default: ada or $ADA)
  --api URL            dCache API URL override
  --version            Show version
```

---

## License

MIT
