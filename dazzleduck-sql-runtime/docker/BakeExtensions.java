import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;

/**
 * Fills the base image's DuckDB extension directory at build time (see Dockerfile.base).
 *
 * <pre>
 *   BakeExtensions &lt;extension-dir&gt; &lt;patched-ducklake-file&gt; "&lt;core extensions&gt;" "&lt;community extensions&gt;"
 * </pre>
 *
 * The cache layout is {@code <extension-dir>/<library_version>/<platform>/<name>.duckdb_extension}.
 * Both path parts come from the running engine, so the directory can never name a DuckDB version
 * other than the one in the image. The patched DuckLake file is copied in; the other extensions
 * are INSTALLed by DuckDB itself (signed, so LOAD verifies them). Every extension is then LOADed,
 * and the build fails if any did not load from the extension directory.
 */
public final class BakeExtensions {

    public static void main(String[] args) throws Exception {
        if (args.length != 4) {
            System.err.println("usage: BakeExtensions <extension-dir> <patched-ducklake-file> \"<core>\" \"<community>\"");
            System.exit(2);
        }
        Path dir = Path.of(args[0]).toAbsolutePath();
        Path ducklake = Path.of(args[1]);
        List<String> core = names(args[2]);
        List<String> community = names(args[3]);

        Properties props = new Properties();
        // The patched DuckLake is not signed with DuckDB Labs' key. A connection property, not SET:
        // DuckDB rejects changing it once the instance is running.
        props.setProperty("allow_unsigned_extensions", "true");
        props.setProperty("extension_directory", dir.toString());
        props.setProperty("autoinstall_known_extensions", "false");
        props.setProperty("autoload_known_extensions", "false");

        try (Connection conn = DriverManager.getConnection("jdbc:duckdb:", props);
             Statement st = conn.createStatement()) {
            String version = scalar(st, "SELECT library_version FROM pragma_version()");
            String platform = scalar(st, "SELECT platform FROM pragma_platform()");
            Path target = dir.resolve(version).resolve(platform);
            Files.createDirectories(target);
            Files.copy(ducklake, target.resolve("ducklake.duckdb_extension"), StandardCopyOption.REPLACE_EXISTING);
            System.out.println("DuckDB " + version + " " + platform + " -> " + target);

            for (String name : core) {
                st.execute("INSTALL " + name);
            }
            for (String name : community) {
                st.execute("INSTALL " + name + " FROM community");
            }

            List<String> all = new ArrayList<>();
            all.add("ducklake");
            all.addAll(core);
            all.addAll(community);
            for (String name : all) {
                st.execute("LOAD " + name);
            }

            boolean ok = true;
            try (PreparedStatement ps = conn.prepareStatement(
                "SELECT loaded, install_path, extension_version FROM duckdb_extensions() WHERE extension_name = ?")) {
                for (String name : all) {
                    ps.setString(1, name);
                    try (ResultSet rs = ps.executeQuery()) {
                        if (!rs.next()) {
                            System.err.println("MISSING  " + name + ": not in duckdb_extensions()");
                            ok = false;
                            continue;
                        }
                        boolean loaded = rs.getBoolean(1);
                        String path = rs.getString(2);
                        String extVersion = rs.getString(3);
                        boolean fromDir = path != null && Path.of(path).toAbsolutePath().startsWith(target);
                        System.out.printf("%-8s %-16s %-14s %s%n", loaded && fromDir ? "OK" : "FAIL", name, extVersion, path);
                        ok &= loaded && fromDir;
                    }
                }
            }
            if (!ok) {
                System.err.println("one or more extensions did not load from " + target);
                System.exit(1);
            }
        }
    }

    /** Extension names reach INSTALL/LOAD unquoted, so only plain identifiers are accepted. */
    private static List<String> names(String list) {
        List<String> out = new ArrayList<>();
        for (String s : list.trim().split("\\s+")) {
            if (s.isEmpty()) {
                continue;
            }
            if (!s.matches("[a-z][a-z0-9_]*")) {
                throw new IllegalArgumentException("not an extension name: " + s);
            }
            out.add(s);
        }
        return out;
    }

    private static String scalar(Statement st, String sql) throws SQLException {
        try (ResultSet rs = st.executeQuery(sql)) {
            if (!rs.next()) {
                throw new IllegalStateException(sql + " returned no row");
            }
            return rs.getString(1);
        }
    }

    private BakeExtensions() {
    }
}
