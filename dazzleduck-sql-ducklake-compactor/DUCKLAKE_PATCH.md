# Patched DuckLake Extension

Every image that loads DuckLake bakes in a custom-built DuckLake extension instead of the stock one
DuckDB would otherwise fetch over the network: this module's GraalVM native and Jib images, the
runtime (`dazzleduck/dazzleduck`) Jib image, and the otel-collector's Jib and native images. This document explains what the patch is, how it's built and published, how the images
consume it, and the exact steps to update it when `duckdb.version` changes.

## What the patch fixes

DuckLake's compaction-conflict check operates at table granularity: two transactions compacting
the same table always conflict, even when they retire completely disjoint sets of files. That
makes it impossible to run this module's tiered compaction (`minor`/`major`/etc.) concurrently
against one table — exactly what the N-tier design (see the module README) depends on.

The fix is [`duckdb/ducklake#1453`](https://github.com/duckdb/ducklake/pull/1453) (not merged
upstream at time of writing), which escalates the conflict check to file granularity. Two
follow-ups are carried alongside it (also unmerged upstream):
[`duckdb/ducklake#1482`](https://github.com/duckdb/ducklake/pull/1482) detects two concurrent
deletes that each replace a file's existing delete file (previously both committed and corrupted
the table), and [`duckdb/ducklake#1484`](https://github.com/duckdb/ducklake/pull/1484) narrows
compaction-vs-delete conflicts to file granularity too, so a compaction no longer fails whenever
the table is updated during it.

The patch also carries rowid file pruning from
[`duckdb/ducklake` discussion #1389](https://github.com/duckdb/ducklake/discussions/1389): each data
file's row id range is stored as a stats row (`column_id = 2147483540`, the row id field id) in
`ducklake_file_column_stats`, so predicates and joins on `rowid` skip files whose range can't match.
It adds `ducklake_backfill_row_id_stats(...)`, which fills in that row for files written before the
patch (they are never pruned until then), and fixes `ducklake_merge_adjacent_files` renumbering row
ids that an `UPDATE` preserved or that a sorted table's compaction re-sorted.

From `v1.5.6-dazzleduck.3` it also carries
[`duckdb/ducklake#1949`](https://github.com/duckdb/ducklake/pull/1949), the fix for
[`duckdb/ducklake#1895`](https://github.com/duckdb/ducklake/issues/1895): a `DELETE` no longer
conflicts with every concurrent insert into the table, only with inserted files whose statistics
could match the delete, and an insert that never read the table no longer conflicts with a
concurrent delete. Data retention depends on it: its `DELETE` would otherwise keep failing against
continuous ingestion. `RetentionConcurrentIngestionTest` runs against the pinned release and fails
on the stock extension.

From `v1.5.6-dazzleduck.4` it also carries
[`duckdb/ducklake#1410`](https://github.com/duckdb/ducklake/pull/1410) and the partition-value part
of [`duckdb/ducklake#1707`](https://github.com/duckdb/ducklake/pull/1707): the file list of a
`merge_adjacent_files` or `rewrite_data_files` call reads the partition values of its own table only
(a rewrite: of its candidate files only). Before, every call aggregated the partition values of every
file in the catalog, whatever the table, and with a PostgreSQL catalog the postgres scanner copied
them all into DuckDB: on a catalog of about 1.4 million files every call failed with
`Failed to get compaction file list` at a few hundred MB of `memory_limit`.

From `v1.5.6-dazzleduck.5` it also carries two compaction fixes (dazzleduck-web/ducklake#3):

- A backport of [`duckdb/ducklake#1580`](https://github.com/duckdb/ducklake/pull/1580): an autocommit
  compaction call commits its catalog transaction once the merge is planned and reopens it for the
  commit, so a long rewrite no longer leaves the catalog session idle in a transaction, where a
  catalog's `idle_in_transaction_session_timeout` killed it.
- New, not upstream: a `merge_adjacent_files` call with `max_compacted_files` lists only the files of
  the oldest groups it can fill (twice the cap, in chunks of `target_file_size`), not every
  candidate file of the size band, whose list alone ran out of a few hundred MB on a table with a
  backlog of about 569,000 small files. Files with a delete file or inlined deletions are left out,
  as the merge skips them.

The runtime and the otel-collector need it as well, not only the compactor. A commit's conflict
check runs in the committing process, so an ingestion commit made with the stock extension can
still fail against a concurrent retention `DELETE` or compaction even when the compactor is
patched; the otel-collector also runs its own DuckLake maintenance. One DuckLake build everywhere
also means every process writes the same metadata, including the rowid stats rows.

All of it is backported onto DuckLake's `v1.5-variegata` branch at its DuckDB `v1.5.6` bump
(`343df36a`). Its extension source is exactly `ac7595b0`, the DuckLake commit DuckDB `v1.5.6` pins via
its own `.github/config/extensions/ducklake.cmake` (the bump commit only changes CI files and
submodule pins), so it's ABI-compatible with the DuckDB build this repo's `duckdb.version`
(`1.5.6.0`) actually ships. That match was verified directly, not just inferred from the pin file:

```sql
-- against duckdb_jdbc:1.5.6.0
select * from pragma_version();
-- library_version = v1.5.6, source_id = 069cc9f9b5  (matches the duckdb/duckdb v1.5.6 tag exactly)

-- with allow_unsigned_extensions=true as a connection property
load '/path/to/ducklake.duckdb_extension';   -- the patched release asset
select extension_version from duckdb_extensions() where extension_name = 'ducklake';
-- the dazzleduck-web/ducklake commit the release was built from
```

## Where things live

| Component | Location |
|---|---|
| Patched source | [`dazzleduck-web/ducklake`](https://github.com/dazzleduck-web/ducklake), branch `backport/v1.5.6-dazzleduck` |
| Build + publish workflow | same repo, `.github/workflows/build-and-publish-extension.yml` (manually triggered) |
| Published binaries | GitHub Releases on that repo, e.g. [`v1.5.6-dazzleduck.5`](https://github.com/dazzleduck-web/ducklake/releases/tag/v1.5.6-dazzleduck.5), assets `ducklake-<platform>.duckdb_extension` for `linux_amd64`, `linux_arm64` (the Docker images), `osx_amd64`, `osx_arm64` and `windows_amd64` (native binaries and local testing) |
| Version pins in this repo | the parent `pom.xml`: `ducklake.patch.release`, `ducklake.patch.built.for.duckdb.version`, `ducklake.extension.cache.version` |
| Drift guard | `DuckLakePatchVersionTest` (fails the build if `duckdb.version` diverges from `ducklake.patch.built.for.duckdb.version`, or if `ducklake.extension.cache.version` no longer matches `duckdb.version`'s first three components) |
| Runtime enablement | `allow_unsigned_extensions=true`, always as a JDBC connection **property** (not a `SET` statement — DuckDB rejects changing it once the instance is running). In the compactor: `RawConnections.java` for the compaction/housekeeping connections, and `src/main/resources/duckdb.properties` for the shared commons singleton `Main.java` runs the startup script against first (`ConnectionPool.executeOnSingleton` has no other hook for connection properties). In the runtime and the otel-collector: each module's `src/main/resources/duckdb.properties`, read by `ConnectionPool` |

The build itself runs via DuckDB's own official `duckdb/extension-ci-tools` reusable workflow —
the same manylinux-style environment official extensions use — so the binaries link against an
old-enough glibc for both `debian:12-slim` (native image runtime) and the Ubuntu Noble Jib base
image.

## How the images consume it

Neither the native Dockerfile nor the Jib packaging talks to the ducklake fork's git repo — both
just download the two published release assets and place them at the exact local path DuckDB
resolves `LOAD ducklake` from: `~/.duckdb/extensions/<ducklake.extension.cache.version>/linux_<arch>/ducklake.duckdb_extension`.

- **`dazzleduck/base-jre`** (`dazzleduck-sql-runtime/docker/Dockerfile.base`) bakes it, together
  with the core and community extensions the images load, into `/opt/duckdb/extensions`, linked
  from both root's and uid 1000's `~/.duckdb/extensions` — one place that every image built on it
  inherits (see the runtime's `docker/README.md`, "Pre-installed extensions"). The sha256 of each
  linux asset is pinned there and checked at build time, and the base tag carries the patch
  release (`…-duckdb-1.5.6.0-dazzleduck.5`), so a bump is a new tag. The Jib mechanism below
  predates it and must go in the **same** change that moves a module to such a tag: its
  `extraDirectories` entry for `/root/.duckdb/extensions/...` is a directory entry in the image
  layer, which replaces the base's symlink with a real directory holding only `ducklake`, hiding
  every other baked extension. The native Dockerfiles build on `debian:12-slim`, not on
  `base-jre`, and keep their own download.
- **`Dockerfile.native`** (this module's and the otel-collector's) reads `ducklake.patch.release` and `ducklake.extension.cache.version`
  from the pom, `curl`s the matching-arch asset into that path, then a small Java program opens its
  verification connection with `allow_unsigned_extensions=true` as a **connection property** (not a
  `SET` statement — see "Runtime enablement" above) and calls `LOAD ducklake` to confirm it loads
  before baking it into the runtime stage.
- **Jib packaging** runs the parent pom's `download-patched-ducklake-extension` execution (an
  `exec-maven-plugin` execution in `pluginManagement`, run by every module that declares the plugin:
  the compactor, the runtime and the otel-collector), bound to `generate-resources`,
  that `curl`s the asset for whichever `jib.architecture` is being built into
  `target/ducklake-extension/linux_<arch>/`, then Jib's `extraDirectories` copies that arch's
  subdirectory into the image at the same cache path (each module's jib configuration). A startup
  script's `INSTALL ducklake` finds the extension already in place and keeps it, and autoloading
  (for example on `ATTACH 'ducklake:...'`) loads it too. This download is **skipped by default**
  (`ducklake.extension.download.skip=true`) since `generate-resources` also runs for plain
  `test`/`install`/`verify` and the native profile's own `package`, none of which need this ~36MB
  asset — callers that actually build the jib image pass
  `-Dducklake.extension.download.skip=false` (see `release.yml`, `scripts/docker-publish.sh`, the
  module READMEs, `.claude/commands/publish-docker.md`). A bare `jib:dockerBuild` runs no
  lifecycle phase, so it also needs `generate-resources` before it. Without the download, jib fails
  on the missing `target/ducklake-extension/linux_<arch>` directory rather than building an image
  with the stock extension.

Both paths therefore need re-running (a normal Docker/Jib build) whenever the release tag changes
— nothing else to wire up.

## Updating the patch (e.g. a DuckDB version bump)

Whenever `duckdb.version` moves to a new DuckDB release, `DuckLakePatchVersionTest` will fail the
build until the patch is rebuilt for that version. Steps:

1. **Check whether the patch is still needed.** If everything it carries (see "What the patch
   fixes") has since merged upstream and shipped in the new DuckDB's pinned DuckLake commit, the
   patch may no longer be necessary at all — see "Retiring the patch" below instead.

2. **Find the new backport base.** Look up the DuckLake commit the new DuckDB version pins:

   ```bash
   gh api "repos/duckdb/duckdb/contents/.github/config/extensions/ducklake.cmake?ref=vX.Y.Z" \
     --jq '.content' | base64 -d
   ```

   Base the patch on DuckLake's release branch (e.g. `v1.5-variegata`) at the commit that bumps it
   to that DuckDB version, and check that its extension source equals the pinned commit (`git diff
   --stat <pinned> <base>` should only list CI files and submodule pins). Cross-check against the
   actual JDBC driver you're pinning to (not just the DuckDB tag), the same way it was verified
   above, via `pragma_version()` + `duckdb_extensions()`.

3. **Rebase the patch onto the new base**, in a checkout of `dazzleduck-web/ducklake`: cherry-pick
   every commit the current backport branch carries on top of its base (`git log --reverse
   <old-base>..origin/backport/v1.5.6-dazzleduck`), except the old `.github/duckdb-version` pin.

   ```bash
   git fetch origin
   git checkout -b backport/vX.Y.Z-dazzleduck <new-base-commit>
   git cherry-pick <commits>
   printf 'vX.Y.Z' > .github/duckdb-version   # the DuckDB tag from step 2
   git commit -am "Pin duckdb-version to vX.Y.Z"
   git push origin backport/vX.Y.Z-dazzleduck
   ```

4. **Build and publish** a new release:

   ```bash
   gh workflow run build-and-publish-extension.yml \
     --repo dazzleduck-web/ducklake \
     --ref backport/vX.Y.Z-dazzleduck \
     -f duckdb_version=vX.Y.Z \
     -f release_tag=vX.Y.Z-dazzleduck.1
   ```

   Wait for it to complete, then confirm all platform assets are attached:

   ```bash
   gh release view vX.Y.Z-dazzleduck.1 --repo dazzleduck-web/ducklake
   ```

5. **Update this repo's pins** in the parent `pom.xml`:
   - `ducklake.patch.release` → the new release tag
   - `ducklake.patch.built.for.duckdb.version` → the new `duckdb.version` (must match exactly —
     this is what `DuckLakePatchVersionTest` checks)
   - `ducklake.extension.cache.version` → the new DuckDB `library_version` string (from
     `pragma_version()`, e.g. `v2.0.0`), used for the extension cache directory name
   - `dazzleduck-sql-runtime/docker/Dockerfile.base` → `DUCKLAKE_PATCH_RELEASE`, the two DuckLake sha256
     defaults (`sha256sum` of the release's `linux_amd64` / `linux_arm64` assets) and, on a DuckDB bump,
     the two `DUCKDB_CLI_SHA256_*` defaults (of `duckdb_cli-linux-<arch>.zip`), then rebuild and
     publish `base-jre` (the runtime's `docker/README.md`, Step 1) and move the consumers to the new tag

6. **Verify**: `./mvnw test -pl dazzleduck-sql-ducklake-compactor` should pass, and a Docker/Jib
   build should complete without a 404 on the extension download.

## Retiring the patch

If `duckdb/ducklake#1453`, `#1482`, `#1484` and the rowid pruning merge upstream and a future
DuckDB release's pinned DuckLake commit already contains them, this whole mechanism can be removed:

- Both `Dockerfile.native` files (this module's and the otel-collector's): replace the
  `curl`-and-place block with a plain `INSTALL ducklake` again.
- Parent `pom.xml`: remove the `download-patched-ducklake-extension` execution and the
  `ducklake.patch.*`/`ducklake.extension.cache.version`/`ducklake.extension.download.skip`
  properties. In the compactor, runtime and otel-collector poms, remove the patched-extension
  `extraDirectories` path and the bare `exec-maven-plugin` declaration that only runs the download.
- `RawConnections.java`: remove the `allow_unsigned_extensions` connection property.
- Delete `src/main/resources/duckdb.properties` in the compactor, the runtime and the otel-collector.
- Delete `DuckLakePatchVersionTest` and `src/test/resources-filtered/`.
- Revert the `-Dducklake.extension.download.skip=false` flag (and the `generate-resources` phase
  added for it) in `release.yml`, `scripts/docker-publish.sh`, `CLAUDE.md`, the module READMEs, the
  example docker-compose comments, and `.claude/commands/publish-docker.md`.
