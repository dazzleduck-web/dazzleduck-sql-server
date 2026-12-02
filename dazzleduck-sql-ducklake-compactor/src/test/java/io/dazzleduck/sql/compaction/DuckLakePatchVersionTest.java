package io.dazzleduck.sql.compaction;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Guards against bumping the parent pom's {@code duckdb.version} without also rebuilding and
 * republishing the patched DuckLake extension this module bakes into its images (see
 * DUCKLAKE_PATCH.md) — the extension is built for one exact DuckDB build and silently fails to
 * load (or is skipped entirely by an unrelated version) against any other.
 */
class DuckLakePatchVersionTest {

    @Test
    void patchedExtensionMatchesDuckDbVersion() throws IOException {
        Properties properties = new Properties();
        try (InputStream in = getClass().getClassLoader()
                .getResourceAsStream("ducklake-patch-version.properties")) {
            assertNotNull(in, "ducklake-patch-version.properties missing from test classpath");
            properties.load(in);
        }

        String duckdbVersion = properties.getProperty("duckdb.version");
        String patchedForVersion = properties.getProperty("ducklake.patch.built.for.duckdb.version");
        String patchRelease = properties.getProperty("ducklake.patch.release");
        String cacheVersion = properties.getProperty("ducklake.extension.cache.version");
        String patchName = properties.getProperty("ducklake.patch.name");

        assertEquals(duckdbVersion, patchedForVersion, () -> """
                duckdb.version (%s) no longer matches ducklake.patch.built.for.duckdb.version (%s).

                The patched DuckLake extension published as release '%s' on dazzleduck-web/ducklake \
                was built against a specific DuckDB build and is not safe to load against a \
                different one. Before merging this duckdb.version bump:
                  1. Rebuild the patch: rebase/re-cherry-pick the backport branch in \
                     dazzleduck-web/ducklake onto the new DuckDB-pinned ducklake commit, update its \
                     .github/duckdb-version, and dispatch build-and-publish-extension.yml with a new \
                     release_tag.
                  2. Update the parent pom.xml: ducklake.patch.release, \
                     ducklake.extension.cache.version, and ducklake.patch.built.for.duckdb.version.
                See DUCKLAKE_PATCH.md for the full procedure.
                """.formatted(duckdbVersion, patchedForVersion, patchRelease));

        // DuckDB's extension cache directory is named "v<major>.<minor>.<patch>" (verified via
        // `pragma_version().library_version`), which is duckdb.version truncated to its first
        // three components. Getting this wrong doesn't fail loudly: curl still succeeds, the image
        // still builds, and the container either fails at runtime or silently falls back to
        // network-installing the stock (unpatched) extension -- exactly the failure mode this test
        // exists to catch.
        String[] parts = duckdbVersion.split("\\.");
        String expectedCacheVersion = "v" + parts[0] + "." + parts[1] + "." + parts[2];
        assertEquals(expectedCacheVersion, cacheVersion, () -> """
                ducklake.extension.cache.version (%s) does not match the value DuckDB %s actually \
                uses for its extension cache directory (%s). Update ducklake.extension.cache.version \
                in the parent pom.xml; see DUCKLAKE_PATCH.md.
                """.formatted(cacheVersion, duckdbVersion, expectedCacheVersion));

        // The jib images take the patched DuckLake from base.jre.image, whose tag ends in
        // ducklake.patch.name. If the two drift, the images silently run whatever DuckLake build
        // that other base tag carries.
        assertEquals(cacheVersion + "-" + patchName, patchRelease, () -> """
                ducklake.patch.name (%s) does not match ducklake.patch.release (%s): the release \
                must be "<ducklake.extension.cache.version>-<ducklake.patch.name>". The jib images' \
                base.jre.image tag ends in ducklake.patch.name, so update both together and publish \
                that base-jre tag with scripts/build-base-image.sh; see DUCKLAKE_PATCH.md.
                """.formatted(patchName, patchRelease));

        // base.jre.tag.suffix may add "-rN" for a base rebuilt with TAG_REVISION (same DuckLake,
        // e.g. a changed extension list), but must still name this DuckLake build.
        String tagSuffix = properties.getProperty("base.jre.tag.suffix");
        assertTrue(tagSuffix.equals(patchName) || tagSuffix.matches(Pattern.quote(patchName) + "-r[0-9]+"),
                () -> """
                base.jre.tag.suffix (%s) must be ducklake.patch.name (%s), optionally followed by \
                "-rN" for a base-jre tag published with TAG_REVISION=rN. Anything else points the \
                jib images at a base that carries a different DuckLake build.
                """.formatted(tagSuffix, patchName));
    }
}
