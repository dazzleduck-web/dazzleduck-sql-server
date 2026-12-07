# Docker Build Guide

## Images

There are two images involved:

| Image | Purpose | When to rebuild |
|-------|---------|----------------|
| `dazzleduck/base-jre:${JAVA_VERSION}-noble-duckdb-${DUCKDB_VERSION}-<patch>` | Ubuntu noble JRE + stripped DuckDB jar + pre-installed DuckDB extensions | Java, DuckDB or patched-DuckLake bump; extension list change |
| `dazzleduck/dazzleduck:latest` | Application image built by Jib | Every release |

### Why a custom base image?

Three reasons:

1. **glibc compatibility** — DuckDB's JDBC native library bundles jemalloc, which makes
   glibc-specific syscalls. Alpine (musl libc) is incompatible and causes a SIGSEGV at startup.
   The base image uses `eclipse-temurin:${JAVA_VERSION}-jre-noble` (Ubuntu 24.04, glibc).

2. **DuckDB pre-installed** — The DuckDB JDBC jar is downloaded, stripped to the target platform's
   native lib only, and placed in `/app/libs/` inside the base image. Jib then declares DuckDB as
   `provided` in the runtime module and skips bundling it, keeping the app layer small and ensuring
   DuckDB is not duplicated across releases.

3. **Extensions pre-installed** — dazzleduck's patched DuckLake (see
   `dazzleduck-sql-ducklake-compactor/DUCKLAKE_PATCH.md`) and the core/community extensions the
   images load are baked in once, here, so every image inherits the same builds and none fetches
   an extension at boot. See "Pre-installed extensions" below.

**Size comparison:**

| Configuration | App image size |
|--------------|---------------|
| Ubuntu + DuckDB in Jib layers + Hadoop included (0.0.35) | ~950 MB |
| Ubuntu noble base + DuckDB pre-installed + Hadoop excluded (current) | ~755 MB |

Hadoop (`hadoop-client-runtime` + `hadoop-client-api`, ~48 MB) is declared `provided` in the
runtime module and excluded from the image by default. To enable Delta Lake, add the Hadoop jars
to `/app/extra` at runtime. Use Hadoop **3.4.3 or later** (the parent pom's `hadoop.version`):
earlier releases call `Subject.getSubject`, which the image's Java 25 no longer supports, and every
Delta read fails with "getSubject is not supported".

---

## Step 1 — Build the base image

Only needed when upgrading Java, DuckDB, the patched DuckLake release, the pre-installed
extension list, or example data/startup scripts.

**From GitHub (recommended):** open **Actions**, choose **Base image CI**, click **Run workflow**,
pick the branch whose `pom.xml` names the release, and tick **publish**. Each architecture is built
on a runner of its own arch, checked, and pushed by digest; a last job joins them into the
multi-arch tag below. The run fails, before building, if that tag already exists. It uses the
`DOCKERHUB_USERNAME` / `DOCKERHUB_TOKEN` secrets, which need write access to `dazzleduck/base-jre`.

**From a machine:** `scripts/build-base-image.sh` (or `--load` for a local, single-arch build), or
the commands below.

> All commands run from the **repo root** (`dazzleduck-sql-server/`) — the build context
> must include the `example/` folder so Docker can `COPY` it into the image.

```bash
# Read the versions directly from pom.xml
DUCKDB_VERSION=$(./mvnw help:evaluate -Dexpression=duckdb.version -q -DforceStdout)
DUCKLAKE_PATCH_RELEASE=$(./mvnw help:evaluate -Dexpression=ducklake.patch.release -q -DforceStdout)
JAVA_VERSION=25   # must match the base-jre tag referenced by the module poms (currently 25)
TAG=${JAVA_VERSION}-noble-duckdb-${DUCKDB_VERSION}-${DUCKLAKE_PATCH_RELEASE#*-}   # e.g. 25-noble-duckdb-1.5.6.0-dazzleduck.6

# Multi-platform — push to Docker Hub (CI/CD)
docker buildx build \
  --platform linux/amd64,linux/arm64 \
  --build-arg JAVA_VERSION=$JAVA_VERSION \
  --build-arg DUCKDB_VERSION=$DUCKDB_VERSION \
  --build-arg DUCKLAKE_PATCH_RELEASE=$DUCKLAKE_PATCH_RELEASE \
  -t dazzleduck/base-jre:$TAG \
  -f dazzleduck-sql-runtime/docker/Dockerfile.base \
  . \
  --push

# Local only — amd64 (development)
docker build \
  --platform linux/amd64 \
  --build-arg JAVA_VERSION=$JAVA_VERSION \
  --build-arg DUCKDB_VERSION=$DUCKDB_VERSION \
  --build-arg DUCKLAKE_PATCH_RELEASE=$DUCKLAKE_PATCH_RELEASE \
  -t dazzleduck/base-jre:$TAG \
  -f dazzleduck-sql-runtime/docker/Dockerfile.base \
  .
```

> Run from the repo root (`dazzleduck-sql-server/`).

The tag carries the patched DuckLake release after the DuckDB version, so a new patch release is a
new tag and never changes what an existing tag pulls. `DUCKLAKE_PATCH_RELEASE` must equal the parent
pom's `ducklake.patch.release`, and the sha256 defaults in `Dockerfile.base` are of that release's
`linux_amd64` / `linux_arm64` assets — a release bump updates all three.

The Jib images use this tag through the parent pom's `base.jre.image`, which is built from
`java.runtime.version`, `duckdb.version` and `ducklake.patch.name` (the release without its
`v<duckdb>-` prefix). Publish the tag before merging a pom change that points at it, or the Jib
builds fail to pull their base.

### Pre-installed extensions

The build downloads the DuckDB CLI of the same release (sha256-checked, deleted at the end of the
same `RUN`) and uses it, in this order:

1. `INSTALL` `httpfs`, `postgres_scanner`, `nanoarrow` and `arrow` (the
   `DUCKDB_CORE_EXTENSIONS` / `DUCKDB_COMMUNITY_EXTENSIONS` build args) into
   `/opt/duckdb/extensions` with **signature checks on**: nothing unsigned is allowed while DuckDB's
   repositories are being fetched. `arrow` is a thin shim that loads `nanoarrow`; `nanoarrow` is
   listed explicitly so it is installed here, signature-checked, not by `LOAD arrow` later.
   The base carries only what DuckLake and the dazzleduck images need; an extension one consumer
   needs (analytics-search's `jev` and `cache_httpfs`, say) is installed in that consumer's image.
2. Download the patched DuckLake (sha256-checked) into the `<library_version>/<platform>` directory
   the engine itself reports through `pragma_version()` / `pragma_platform()`, so the directory
   cannot drift from the DuckDB in the image.
3. `LOAD` every one of them with `autoinstall_known_extensions=false`; unsigned is allowed for this
   step only. The build fails unless each is loaded and loaded from the baked directory, and if the
   step writes any extension file (a nested install would bypass the signature check). The
   versions it loaded are written to `/opt/duckdb/extensions/manifest.csv`, since community
   extensions are re-released for the same DuckDB version and two builds of one tag could differ.

The CLI runs on the target architecture, so under `--platform linux/amd64,linux/arm64` on one host
the foreign architecture runs under QEMU emulation. Prefer a buildx builder with one native node
per architecture, or build each arch on a host of that arch and join them with `docker buildx
imagetools create`; fall back to emulation when that is not available.

Layout in the image:

| Path | What |
|---|---|
| `/opt/duckdb/extensions/<library_version>/linux_<arch>/` | The extensions; owned by root, read-only for every other user |
| `/opt/duckdb/extensions/manifest.csv` | `extension_name,extension_version` of everything baked, as loaded at build time |
| `/root/.duckdb/extensions` | Symlink to it, for images that run as root |
| `~1000/.duckdb/extensions` | Symlink to it, for images that run as uid 1000 (noble's own uid-1000 user; created as `duckdb` if the base has none) |

For images built on it:

- Set `extension_directory=/opt/duckdb/extensions` as a **connection property**. The `~/.duckdb`
  links cover root and uid 1000 with their default `HOME`, but an image that overrides `HOME` or
  runs as another uid looks elsewhere, finds nothing, and an `INSTALL ducklake` there fetches the
  **stock** build with no error to tell it apart. The property is independent of both.
- Load with plain `LOAD <name>`: no `INSTALL`, no network. An explicit `INSTALL <name>` on a
  baked extension finds the file and keeps it, but on a missing one it downloads whatever
  `autoinstall_known_extensions` says (that setting only governs implicit loads), so drop
  `INSTALL` from startup scripts. The directory is read-only for non-root users: `LOAD` and an
  `INSTALL` of a baked extension only read it, but installing anything else at runtime fails. Bake
  extra extensions in your own image's build instead (as root, signature checks on). Read-only is
  deliberate: with `allow_unsigned_extensions=true`, `LOAD` runs whatever file is there, so a
  directory the runtime user could write would let a file-write bug swap a baked extension for
  native code.
- The read-only directory does not limit what a SQL session can do: with
  `allow_unsigned_extensions=true`, a session that can run `LOAD` can load any readable file by
  absolute path. The flight server's access modes already cover this (see `duckdb.properties` in
  `dazzleduck-sql-runtime`): `COMPLETE` clients are trusted with full SQL, while `READ_ONLY` and
  `RESTRICTED` permit only `SELECT`, which cannot `LOAD`. A process that runs untrusted SQL outside
  those modes can end the startup script with `SET enable_external_access=false`, which makes any
  later `LOAD` of a new extension fail while already-loaded ones keep working. Test it first, since
  it also blocks file and network access. `SET lock_configuration=true` alone does **not** block a
  `LOAD` by path.
- `allow_unsigned_extensions=true` as a **connection property** (the patched DuckLake is not signed
  with DuckDB Labs' key); `autoinstall_known_extensions=false` so an extension used without a
  `LOAD` fails instead of being fetched.
- An image that bakes its own `extraDirectories` entry under `/root/.duckdb/extensions/...` (the
  pre-base-jre Jib mechanism in this repo) replaces the link with a real directory and hides the
  other baked extensions; retire it when moving to this base.
- `docker inspect` shows what a tag carries: labels `io.dazzleduck.duckdb.version` and
  `io.dazzleduck.ducklake.patch.release`.

---

## Step 2 — Build the application image

Run from the repo root (`dazzleduck-sql-server/`).

The patched DuckLake extension (see `dazzleduck-sql-ducklake-compactor/DUCKLAKE_PATCH.md`) and the other DuckDB extensions the images load come from the base image (`base.jre.image` in the parent pom), so no extra flag or download step is needed.

### Build and push to Docker Hub (CI/CD)

```bash
./mvnw clean package jib:build -pl dazzleduck-sql-runtime -am -DskipTests
```

### Build to local Docker daemon only (development)

```bash
./mvnw clean package jib:dockerBuild -pl dazzleduck-sql-runtime -am -DskipTests
```

> Defaults to `amd64`, which works on Intel/AMD Linux, Windows, and Apple Silicon (via Rosetta 2).
> Override with `-Djib.architecture=arm64` only when pushing for ARM64 production servers.

### Build only the runtime module (if other modules are already built)

```bash
./mvnw jib:dockerBuild -pl dazzleduck-sql-runtime -DskipTests
```

---

## When to rebuild the base image

| Change | Rebuild base? | Rebuild app? |
|--------|-------------|-------------|
| DuckDB version bump | Yes — update `duckdb.version` in parent `pom.xml`, the `DUCKDB_CLI_SHA256_*` defaults in `Dockerfile.base` (of the new release's `duckdb_cli-linux-<arch>.zip`) and the patched DuckLake, see `DUCKLAKE_PATCH.md` | Yes |
| Patched DuckLake release bump | Yes — update `ducklake.patch.release` **and** `ducklake.patch.name` (its suffix, e.g. `dazzleduck.6`) in parent `pom.xml`, and the sha256 defaults in `Dockerfile.base`; new tag, published before the pom change merges | Yes |
| Pre-installed extension list changed | Yes — edit the `DUCKDB_CORE_EXTENSIONS` / `DUCKDB_COMMUNITY_EXTENSIONS` defaults in `Dockerfile.base` (the script passes no build arg for them), as a new tag (`TAG_REVISION=r1 scripts/build-base-image.sh` appends `-r1`), never over an existing one; then set `base.jre.tag.suffix` to `${ducklake.patch.name}-r1` in parent `pom.xml` so the Jib images use it | Yes |
| Java version bump | Yes — update `JAVA_VERSION` arg | Yes |
| `example/data` or `example/startup` changed | Yes | Yes |
| Application code changed | No | Yes |

---

## Entrypoint

The container runs `/app/entrypoint.sh` via `sh`. It supports two modes:

```bash
# Default: start the DazzleDuck runtime server
docker run dazzleduck/dazzleduck:latest

# Run a specific main class (e.g. for logger or metrics demos)
docker run dazzleduck/dazzleduck:latest io.dazzleduck.sql.SomeMainClass [args...]
```

---

## Switching target platform (amd64 vs arm64)

`Dockerfile.base` uses Docker's `TARGETARCH` build argument to automatically strip
the correct native library. No manual changes needed when using `--platform`.

To rebuild the base for ARM64 only:

```bash
DUCKDB_VERSION=$(./mvnw help:evaluate -Dexpression=duckdb.version -q -DforceStdout)
DUCKLAKE_PATCH_RELEASE=$(./mvnw help:evaluate -Dexpression=ducklake.patch.release -q -DforceStdout)
JAVA_VERSION=25
TAG=${JAVA_VERSION}-noble-duckdb-${DUCKDB_VERSION}-${DUCKLAKE_PATCH_RELEASE#*-}
docker build \
  --platform linux/arm64 \
  --build-arg JAVA_VERSION=$JAVA_VERSION \
  --build-arg DUCKDB_VERSION=$DUCKDB_VERSION \
  --build-arg DUCKLAKE_PATCH_RELEASE=$DUCKLAKE_PATCH_RELEASE \
  -t dazzleduck/base-jre:${TAG}-arm64 \
  -f dazzleduck-sql-runtime/docker/Dockerfile.base \
  .
```
