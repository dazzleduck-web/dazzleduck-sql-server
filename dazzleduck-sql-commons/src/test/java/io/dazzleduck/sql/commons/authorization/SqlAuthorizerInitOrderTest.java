package io.dazzleduck.sql.commons.authorization;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.lang.reflect.Method;
import java.net.MalformedURLException;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * The {@link SqlAuthorizer} constants are the implementations' {@code INSTANCE} fields, and must be
 * set whichever class the JVM initializes first, on one thread or on two at once. Each case loads
 * the authorization classes afresh, so the first class touched is the one under test, not whichever
 * an earlier test happened to load.
 */
class SqlAuthorizerInitOrderTest {

    private static final String PACKAGE = "io.dazzleduck.sql.commons.authorization.";

    private static final String[][] PAIRS = {
            {"NOOP_AUTHORIZER", "NOOPAuthorizer"},
            {"RESTRICTED_DATASOURCE_AUTHORIZER", "RestrictedDatasourceOnlyAuthorizer"},
            {"SELECT_ONLY_AUTHORIZER", "SelectOnlyAuthorizer"},
            {"RESTRICT_READ_ONLY_AUTHORIZER", "RestrictedReadOnlyAuthorizer"},
    };

    /**
     * The invariant the other cases depend on: a default method would make initializing an
     * implementation initialize the interface first, whose constants are the implementations.
     */
    @Test
    void sqlAuthorizerDeclaresNoDefaultMethods() {
        List<String> defaults = Arrays.stream(SqlAuthorizer.class.getDeclaredMethods())
                .filter(Method::isDefault).map(Method::toGenericString).toList();
        assertEquals(List.of(), defaults,
                "move these into AbstractSqlAuthorizer: a default method on SqlAuthorizer brings back the "
                        + "class-initialization cycle with its constants");
    }

    @ParameterizedTest
    @ValueSource(strings = {"SqlAuthorizer", "NOOPAuthorizer", "RestrictedDatasourceOnlyAuthorizer",
            "SelectOnlyAuthorizer", "RestrictedReadOnlyAuthorizer"})
    void everyInstanceIsSetWhicheverClassInitializesFirst(String first) throws Exception {
        try (URLClassLoader loader = new FreshAuthorizationLoader()) {
            Class.forName(PACKAGE + first, true, loader);
            assertConstantsAreTheInstances(loader, first + " first");
        }
    }

    /**
     * Two threads initialize the interface and an implementation at the same moment. With the
     * cycle, each waited on the other's class initialization forever, on the first try.
     */
    @ParameterizedTest
    @ValueSource(strings = {"NOOPAuthorizer", "RestrictedDatasourceOnlyAuthorizer", "SelectOnlyAuthorizer",
            "RestrictedReadOnlyAuthorizer"})
    void initializingTheInterfaceAndAnImplementationConcurrentlyDoesNotDeadlock(String implementation)
            throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(2, r -> {
            Thread t = new Thread(r, "init-" + implementation);
            t.setDaemon(true); // a deadlocked pair would never finish; do not keep the fork alive
            return t;
        });
        try {
            for (int attempt = 1; attempt <= 20; attempt++) {
                URLClassLoader loader = new FreshAuthorizationLoader();
                CyclicBarrier start = new CyclicBarrier(2);
                Future<?> viaInterface = pool.submit(() -> {
                    start.await();
                    return Class.forName(PACKAGE + "SqlAuthorizer", true, loader);
                });
                Future<?> viaImplementation = pool.submit(() -> {
                    start.await();
                    return Class.forName(PACKAGE + implementation, true, loader);
                });
                try {
                    viaInterface.get(10, TimeUnit.SECONDS);
                    viaImplementation.get(10, TimeUnit.SECONDS);
                } catch (TimeoutException e) {
                    fail("class initialization of SqlAuthorizer and " + implementation
                            + " deadlocked on attempt " + attempt);
                }
                assertConstantsAreTheInstances(loader, "SqlAuthorizer and " + implementation + " concurrently");
                loader.close();
            }
        } finally {
            pool.shutdownNow();
        }
    }

    private static void assertConstantsAreTheInstances(ClassLoader loader, String order) throws Exception {
        Class<?> sqlAuthorizer = Class.forName(PACKAGE + "SqlAuthorizer", true, loader);
        for (String[] pair : PAIRS) {
            Object constant = sqlAuthorizer.getField(pair[0]).get(null);
            Object instance = Class.forName(PACKAGE + pair[1], true, loader).getField("INSTANCE").get(null);
            assertNotNull(constant, "SqlAuthorizer." + pair[0] + " after initializing " + order);
            assertSame(instance, constant, "SqlAuthorizer." + pair[0] + " is " + pair[1] + ".INSTANCE");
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
