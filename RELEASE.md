# Release Process

How to cut a release of DazzleDuck SQL Server: version bump, tests, tag, Docker images,
GitHub release, and the follow-up development bump.

Releases go through pull requests against `dazzleduck-web/dazzleduck-sql-server`. Nothing is
pushed directly to `main`.

## Prerequisites

- **JDK 25**, the JVM CI and the images use. Everything below assumes:

  ```bash
  export JAVA_HOME=/Library/Java/JavaVirtualMachines/jdk-25.jdk/Contents/Home
  export MAVEN_OPTS="--add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/sun.util.calendar=ALL-UNNAMED --enable-native-access=ALL-UNNAMED --sun-misc-unsafe-memory-access=allow"
  ```

- **Docker Hub credentials that Jib can read.** The base image `dazzleduck/base-jre` is private
  and the targets push to the `dazzleduck` org, so an unauthenticated build fails when pulling the
  base image. See [Docker Hub authentication](#docker-hub-authentication).
- **Docker daemon running.** Jib pushes without it, but `docker manifest` needs it.
- **`gh` CLI**, authenticated against the upstream repository.

## Steps

### 1. Sync

```bash
git fetch upstream --tags
git checkout main
git merge --ff-only upstream/main
git push origin main
```

Confirm every pull request intended for this release is merged before continuing.

### 2. Open the release pull request

Bump every module pom from `X.Y.Z-SNAPSHOT` to `X.Y.Z`:

```bash
git checkout -b release/X.Y.Z main
./mvnw -q versions:set -DnewVersion=X.Y.Z -DgenerateBackupPoms=false
git commit -am "release: set version X.Y.Z-SNAPSHOT → X.Y.Z"
git push -u origin release/X.Y.Z
gh pr create --repo dazzleduck-web/dazzleduck-sql-server --base main --title "release: set version X.Y.Z-SNAPSHOT → X.Y.Z"
```

The bump should touch all 16 poms and nothing else. Wait for the pull request to be merged, then
sync `main` again as in step 1.

**Merging it cuts the release.** `.github/workflows/tag-release.yml` sees the non-SNAPSHOT version
on `main`, creates the annotated tag `vX.Y.Z` on the merge commit, and starts `release.yml`,
`native-binaries.yml` and `arrow2tsv.yml` on that tag. `release.yml` runs the full build and tests,
publishes the Docker images (runtime, otel-collector, compactor and their native images) and
creates the GitHub release. Maven artifacts are not published. What it does **not** do:

- the `dazzleduck/dazzleduck-sql-scrapper` image, which `release.yml` does not build (see Open items);
  publish it from the release commit with `./scripts/docker-publish.sh --module scrapper` if wanted
- attaching the binaries when the release did not exist yet when their runs finished (step 6)
- the release notes beyond GitHub's generated ones

Run step 3 locally first if you want the javadoc check before merging. If the workflow fails after
tagging, re-run it: it starts only the release workflows that have no run on the tag yet. Steps 4–5
stay as the manual path; a tag already on another commit makes `tag-release.yml` do nothing.

### 3. Run the full test suite

```bash
./mvnw clean install
```

Use `install`, not `test`. The javadoc jar is built during `install` and the javadoc plugin fails
the build on a broken `@link` reference even when compilation and tests pass — a green test run is
not sufficient evidence that the release will build.

### 4. Tag the release commit

```bash
git tag -a vX.Y.Z -m "vX.Y.Z" <merged-release-commit>
git push upstream vX.Y.Z
git push origin vX.Y.Z
```

Tags are annotated, and pushed to both the upstream repository and the fork.

### 5. Build and publish the Docker images

Run from the release commit, never from a `-SNAPSHOT` branch: Jib derives the image tag from
`project.version`, so a snapshot build would publish snapshot-tagged images and move `latest` onto
them.

```bash
./scripts/docker-publish.sh
```

The script installs all modules, builds each image for both architectures, then creates and pushes
the multi-arch manifests for `X.Y.Z` and `latest`. Useful flags:

```bash
./scripts/docker-publish.sh --local                # build to the local daemon only
./scripts/docker-publish.sh --arch arm64           # one architecture, skip manifests
./scripts/docker-publish.sh --module compactor     # one module only
./scripts/docker-publish.sh --skip-build           # manifests only, no Jib
./scripts/docker-publish.sh --no-native            # skip the GraalVM native images
./scripts/docker-publish.sh --no-emulate           # native: host arch only, skip the emulated cross-build
VERSION=X.Y.Z ./scripts/docker-publish.sh          # override the detected version
```

Images it publishes:

| Module alias | Maven module | Image | Architectures |
|---|---|---|---|
| `runtime` | `dazzleduck-sql-runtime` | `dazzleduck/dazzleduck` | amd64, arm64 |
| `otel-collector` | `dazzleduck-sql-otel-collector` | `dazzleduck/dazzleduck-otel-collector` | amd64, arm64 |
| `compactor` | `dazzleduck-sql-ducklake-compactor` | `dazzleduck/ducklake-compactor` | amd64, arm64 |
| `scrapper` | `dazzleduck-sql-scrapper` | `dazzleduck/dazzleduck-sql-scrapper` | single arch, no manifest |
| `otel-collector` (native) | `dazzleduck-sql-otel-collector` | `dazzleduck/dazzleduck-otel-collector-native` | amd64, arm64 |
| `compactor` (native) | `dazzleduck-sql-ducklake-compactor` | `dazzleduck/ducklake-compactor-native` | amd64, arm64 |

The native images build the host architecture natively (GraalVM `native-image` does not cross-compile)
and cross-build the other architecture via `docker buildx build --platform` under QEMU emulation,
which is slow (roughly 6 minutes for the compactor, 10-15 minutes for the otel-collector, on Apple
Silicon) and memory-hungry, but works within Docker Desktop's default resource limits. Verify with
`docker buildx imagetools inspect`, not `docker manifest inspect` — the emulated build is pushed via
`buildx`, which wraps it in an OCI image index that `docker manifest` does not always render fully.

Then verify each published manifest reports both platforms:

```bash
docker manifest inspect docker.io/dazzleduck/dazzleduck:X.Y.Z
```

### 6. Create the GitHub release

```bash
gh release create vX.Y.Z --repo dazzleduck-web/dazzleduck-sql-server \
  --title "vX.Y.Z" --notes-file notes.md --latest
```

Then attach the binaries. Pushing the tag starts two workflows that attach their binaries to the
release if it already exists:

- `.github/workflows/native-binaries.yml` builds `collector` and `compactor` for `macos-arm64` and
  `windows-amd64`
- `.github/workflows/arrow2tsv.yml` builds `arrow2tsv` for Linux, macOS and Windows on amd64 and
  arm64

`release.yml` creates the release itself (`--generate-notes`) and then runs
`.github/workflows/attach-release-binaries.yml`, which attaches every binary those runs had already
built; a binary job still running when the release appears attaches its own. After re-running a
failed binary job, or for a release created by hand, run **Attach release binaries** from the Actions
tab with the tag, or attach them from the runs' artifacts yourself (workflow artifacts expire):

```bash
for workflow in native-binaries.yml arrow2tsv.yml; do
  run=$(gh run list --repo dazzleduck-web/dazzleduck-sql-server --workflow "$workflow" \
    --branch vX.Y.Z -L 1 --json databaseId -q '.[0].databaseId')
  gh run download "$run" --repo dazzleduck-web/dazzleduck-sql-server -D "bins/$workflow"
done
gh release upload vX.Y.Z bins/*/*/* --repo dazzleduck-web/dazzleduck-sql-server --clobber
```

Include in the notes:

- any breaking changes first, with the migration a user has to perform
- notable features and fixes, linked by pull request number
- the image table with the published digests
- the test count the release was verified with
- a full changelog link comparing the previous tag to this one

### 7. Open the next development version pull request

```bash
git checkout -b chore/X.Y.(Z+1)-SNAPSHOT main
./mvnw -q versions:set -DnewVersion=X.Y.(Z+1)-SNAPSHOT -DgenerateBackupPoms=false
git commit -am "Prepare next development version X.Y.(Z+1)-SNAPSHOT"
```

Push and open the pull request as in step 2.

## Things that bite

**Docker Hub authentication.** Jib reads `~/.docker/config.json`. If that file sets
`"credsStore": "desktop"`, a Docker Desktop login can leave the keychain empty and Jib falls back
to anonymous, failing on the private base image. Check with:

```bash
echo "https://index.docker.io/v1/" | docker-credential-desktop get
```

It must return a JSON credential. If it does not, run `docker login docker.io -u USERNAME` with an
access token, or pass credentials explicitly through `JIB_TO_AUTH_USERNAME` / `JIB_TO_AUTH_PASSWORD`
and `JIB_FROM_AUTH_USERNAME` / `JIB_FROM_AUTH_PASSWORD`.

When publishing manually rather than through the script, build one image first to confirm
authentication before starting parallel builds — otherwise every build fails the same way at once.

**The compactor must build one architecture at a time.** It uses the maven-shade-plugin, and two
`package` runs against the same module in parallel corrupt each other's `target/` output. Different
modules may build in parallel; two architectures of the compactor may not.

**`latest-amd64` and `latest-arm64` move on every build.** All three multi-arch poms declare
`latest-${jib.architecture}` as an extra tag, so any Jib build shifts those tags even when only a
version was intended. The multi-arch `latest` manifest is separate and only moves when the manifest
step runs.

**`mvn install` runs the javadoc plugin.** Compilation and tests passing does not mean the release
builds. Always run `install` before tagging.

**Snapshot builds are not releases.** Confirm `project.version` has no `-SNAPSHOT` suffix before
publishing images.

## Open items

- The base image is referenced by tag (the parent pom's `base.jre.image`,
  `dazzleduck/base-jre:25-noble-duckdb-${duckdb.version}-${base.jre.tag.suffix}`, e.g.
  `…-1.5.6.0-dazzleduck.5`) rather than by digest, so a release is not reproducible if that tag is
  republished. `scripts/build-base-image.sh` never reuses a tag, but nothing enforces that. Every
  Jib image reads `base.jre.image`, so pinning a digest is a one-line change there
  (`dazzleduck/base-jre:<tag>@sha256:<digest>`).
- `dazzleduck/dazzleduck-sql-scrapper` is built per architecture like the other images
  (`${project.version}-${arch}`, joined into a manifest by `scripts/docker-publish.sh`), but
  `release.yml` does not publish it; whether it should be part of a release is unresolved.
- The base image `dazzleduck/base-jre` is built from `dazzleduck-sql-runtime/docker/Dockerfile.base`
  with `scripts/build-base-image.sh`, which takes the Java, DuckDB and patched-DuckLake versions from the parent pom
  so the tag always matches what the image contains.
