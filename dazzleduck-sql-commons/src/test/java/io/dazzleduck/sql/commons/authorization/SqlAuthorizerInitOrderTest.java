package io.dazzleduck.sql.commons.authorization;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.net.MalformedURLException;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;

/**
 * The {@link SqlAuthorizer} constants and the implementations' {@code INSTANCE} fields must be set,
 * each to an authorizer of the right class, whichever class the JVM initializes first. Each case
 * loads the authorization classes afresh, so the first class touched is the one under test, not
 * whichever an earlier test happened to load.
 */
class SqlAuthorizerInitOrderTest {

    private static final String PACKAGE = "io.dazzleduck.sql.commons.authorization.";

    private static final String[][] PAIRS = {
            {"NOOP_AUTHORIZER", "NOOPAuthorizer"},
            {"RESTRICTED_DATASOURCE_AUTHORIZER", "RestrictedDatasourceOnlyAuthorizer"},
            {"SELECT_ONLY_AUTHORIZER", "SelectOnlyAuthorizer"},
            {"RESTRICT_READ_ONLY_AUTHORIZER", "RestrictedReadOnlyAuthorizer"},
    };

    @ParameterizedTest
    @ValueSource(strings = {"SqlAuthorizer", "NOOPAuthorizer", "RestrictedDatasourceOnlyAuthorizer",
            "SelectOnlyAuthorizer", "RestrictedReadOnlyAuthorizer"})
    void everyInstanceIsSetWhicheverClassInitializesFirst(String first) throws Exception {
        try (URLClassLoader loader = new FreshAuthorizationLoader()) {
            Class.forName(PACKAGE + first, true, loader);
            Class<?> sqlAuthorizer = Class.forName(PACKAGE + "SqlAuthorizer", true, loader);
            for (String[] pair : PAIRS) {
                Object constant = sqlAuthorizer.getField(pair[0]).get(null);
                Object instance = Class.forName(PACKAGE + pair[1], true, loader).getField("INSTANCE").get(null);
                assertNotNull(constant, "SqlAuthorizer." + pair[0] + " after initializing " + first + " first");
                assertNotNull(instance, pair[1] + ".INSTANCE after initializing " + first + " first");
                assertEquals(PACKAGE + pair[1], constant.getClass().getName(), "SqlAuthorizer." + pair[0]);
                assertSame(constant.getClass(), instance.getClass(), pair[1] + ".INSTANCE");
            }
        }
    }

    /** Loads this package's classes itself (child first) and delegates everything else. */
    private static final class FreshAuthorizationLoader extends URLClassLoader {
        FreshAuthorizationLoader() throws MalformedURLException {
            super(classPath(), SqlAuthorizerInitOrderTest.class.getClassLoader());
        }

        private static URL[] classPath() throws MalformedURLException {
            List<URL> urls = new ArrayList<>();
            for (String entry : System.getProperty("java.class.path").split(File.pathSeparator)) {
                urls.add(new File(entry).toURI().toURL());
            }
            return urls.toArray(URL[]::new);
        }

        @Override
        protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
            if (!name.startsWith(PACKAGE)) {
                return super.loadClass(name, resolve);
            }
            synchronized (getClassLoadingLock(name)) {
                Class<?> c = findLoadedClass(name);
                if (c == null) {
                    c = findClass(name);
                }
                if (resolve) {
                    resolveClass(c);
                }
                return c;
            }
        }
    }
}
