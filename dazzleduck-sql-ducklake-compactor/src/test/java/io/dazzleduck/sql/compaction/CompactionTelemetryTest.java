package io.dazzleduck.sql.compaction;

import ch.qos.logback.classic.LoggerContext;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import io.micrometer.core.instrument.logging.LoggingMeterRegistry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.logs.Severity;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.logs.data.LogRecordData;
import io.opentelemetry.sdk.logs.export.LogRecordExporter;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Exercises the log-export path without a collector: the OTLP exporter is swapped for an in-memory
 * one, and the real Logback root logger is inspected before and after to prove the appender is
 * attached only while export is on.
 */
class CompactionTelemetryTest {

    private static final String SERVICE = "compactor-under-test";

    private static Config metricsOff() {
        return ConfigFactory.parseString("""
                enabled = false
                endpoint = "http://localhost:4317"
                export_interval = 1 minute
                request_timeout = 10 seconds
                service_name = "%s"
                """.formatted(SERVICE));
    }

    private static Config logsOff() {
        return ConfigFactory.parseString("enabled = false");
    }

    private static Config logsOn(String token, String level) {
        return ConfigFactory.parseString("""
                enabled = true
                endpoint = "http://localhost:4317"
                request_timeout = 10 seconds
                token = "%s"
                level = %s
                """.formatted(token, level));
    }

    private static int rootAppenderCount() {
        Iterator<?> it = ((LoggerContext) LoggerFactory.getILoggerFactory())
                .getLogger(Logger.ROOT_LOGGER_NAME).iteratorForAppenders();
        int n = 0;
        while (it.hasNext()) {
            it.next();
            n++;
        }
        return n;
    }

    /** Three-method interface, so a hand-rolled one beats pulling in opentelemetry-sdk-testing. */
    static final class InMemoryExporter implements LogRecordExporter {
        final List<LogRecordData> records = new CopyOnWriteArrayList<>();

        /** The service's own "Exporting logs ..." line is exported too; tests look at their logger only. */
        List<LogRecordData> from(String loggerName) {
            return records.stream()
                    .filter(r -> loggerName.equals(r.getInstrumentationScopeInfo().getName()))
                    .toList();
        }

        @Override
        public CompletableResultCode export(Collection<LogRecordData> logs) {
            records.addAll(logs);
            return CompletableResultCode.ofSuccess();
        }

        @Override
        public CompletableResultCode flush() {
            return CompletableResultCode.ofSuccess();
        }

        @Override
        public CompletableResultCode shutdown() {
            return CompletableResultCode.ofSuccess();
        }
    }

    @Test
    void bothDisabledLeavesLogbackUntouched() {
        int before = rootAppenderCount();
        try (CompactionTelemetry telemetry = CompactionTelemetry.create(metricsOff(), logsOff())) {
            assertNull(telemetry.sdk());
            assertNull(telemetry.appender());
            assertInstanceOf(LoggingMeterRegistry.class, telemetry.registry());
            assertEquals(before, rootAppenderCount());
        }
    }

    private static Config metricsOn(String token, String endpoint) {
        return ConfigFactory.parseString("""
                enabled = true
                endpoint = "%s"
                token = "%s"
                """.formatted(endpoint, token)).withFallback(metricsOff());
    }

    private static void assertDegraded(CompactionTelemetry telemetry, String signal, String reason) {
        String status = telemetry.status().get(signal);
        assertNotNull(status, () -> "no status for " + signal + ": " + telemetry.status());
        assertTrue(status.startsWith("degraded: ") && status.contains(reason), status);
    }

    @Test
    void logsEnabledWithoutTokenStartsWithLogExportOff() {
        int before = rootAppenderCount();
        try (CompactionTelemetry telemetry = CompactionTelemetry.create(metricsOff(), logsOn("", "INFO"))) {
            assertDegraded(telemetry, "logs", "DD_LOGS_OTLP_TOKEN");
            assertEquals(CompactionTelemetry.DISABLED, telemetry.status().get("metrics"));
            assertNull(telemetry.appender());
            assertInstanceOf(LoggingMeterRegistry.class, telemetry.registry());
            assertEquals(before, rootAppenderCount());
        }
    }

    @Test
    void invalidLevelLeavesLogExportOffWithoutBuildingAnExporter() {
        int before = rootAppenderCount();
        for (String level : List.of("LOUD", "OFF", "ALL")) {
            try (CompactionTelemetry telemetry = CompactionTelemetry.create(
                    metricsOff(), logsOn("tok", level), c -> fail("exporter built for level " + level))) {
                assertDegraded(telemetry, "logs", "logs.level");
            }
        }
        assertEquals(before, rootAppenderCount());
    }

    @Test
    void aBrokenMetricsConfigDoesNotStopLogExport() {
        int before = rootAppenderCount();
        // No scheme: the OTLP exporter builder rejects it.
        InMemoryExporter exporter = new InMemoryExporter();
        try (CompactionTelemetry telemetry = CompactionTelemetry.create(
                metricsOn("metric-token", "collector:4317"),
                logsOn("log-token", "INFO"), c -> exporter)) {
            assertDegraded(telemetry, "metrics", "metrics.endpoint");
            assertEquals(CompactionTelemetry.EXPORTING, telemetry.status().get("logs"));
            assertEquals(before + 1, rootAppenderCount());
            // not the logging registry, whose meter dump would be exported as log lines
            assertInstanceOf(io.micrometer.core.instrument.simple.SimpleMeterRegistry.class, telemetry.registry());

            telemetry.sdk().getSdkLoggerProvider().forceFlush().join(5, TimeUnit.SECONDS);
            List<String> errors = exporter.from(CompactionTelemetry.class.getName()).stream()
                    .filter(r -> r.getSeverity() == Severity.ERROR)
                    .map(r -> r.getBodyValue().asString())
                    .toList();
            assertEquals(List.of("Metrics export is OFF: metrics.endpoint is missing or invalid"), errors);
        }
        assertEquals(before, rootAppenderCount());
    }

    @Test
    void aRejectedValueIsNeverRepeatedInTheStatus() {
        // A token pasted into the wrong variable must not reach the unauthenticated /health.
        String secret = "eyJhbGciOiJIUzI1NiJ9.c2VjcmV0";
        try (CompactionTelemetry telemetry = CompactionTelemetry.create(
                metricsOn("metric-token", secret), logsOn("log-token", secret), c -> fail("exporter built"))) {
            assertDegraded(telemetry, "metrics", "metrics.endpoint");
            assertDegraded(telemetry, "logs", "logs.level");
            assertFalse(telemetry.status().toString().contains(secret), telemetry.status().toString());
        }
        for (String key : List.of("enabled", "export_interval", "request_timeout")) {
            Config metrics = metricsOn("metric-token", "http://localhost:4317")
                    .withValue(key, com.typesafe.config.ConfigValueFactory.fromAnyRef(secret));
            try (CompactionTelemetry telemetry = CompactionTelemetry.create(metrics, logsOff())) {
                assertDegraded(telemetry, "metrics", "metrics." + key);
                assertFalse(telemetry.status().toString().contains(secret), telemetry.status().toString());
            }
        }
    }

    @Test
    void anExportIntervalOfZeroIsRejectedBeforeAnExporterIsBuilt() {
        Config metrics = metricsOn("metric-token", "http://localhost:4317")
                .withValue("export_interval", com.typesafe.config.ConfigValueFactory.fromAnyRef("0 seconds"));
        try (CompactionTelemetry telemetry = CompactionTelemetry.create(metrics, logsOff())) {
            assertDegraded(telemetry, "metrics", "metrics.export_interval");
            assertNull(telemetry.sdk());
        }
    }

    @Test
    void aBrokenLogsConfigDoesNotStopMetricExport() {
        int before = rootAppenderCount();
        try (CompactionTelemetry telemetry = CompactionTelemetry.create(
                metricsOn("metric-token", "http://localhost:4317"), logsOn("", "INFO"))) {
            assertEquals(CompactionTelemetry.EXPORTING, telemetry.status().get("metrics"));
            assertFalse(telemetry.registry() instanceof LoggingMeterRegistry);
            assertDegraded(telemetry, "logs", "DD_LOGS_OTLP_TOKEN");
            assertEquals(before, rootAppenderCount());
        }
    }

    @Test
    void blankValuesCountAsUnset() {
        // What `enabled = ${?DD_METRICS_ENABLED}` resolves to when the variable is set but empty.
        Config metrics = ConfigFactory.parseString("enabled = \"\", endpoint = \"\", service_name = \"\"");
        Config logs = ConfigFactory.parseString("enabled = \"\", level = \"\", endpoint = \"\"");
        try (CompactionTelemetry telemetry = CompactionTelemetry.create(metrics, logs)) {
            assertEquals(CompactionTelemetry.DISABLED, telemetry.status().get("metrics"));
            assertEquals(CompactionTelemetry.DISABLED, telemetry.status().get("logs"));
        }

        Config[] seen = new Config[1];
        Config logsOn = ConfigFactory.parseString("enabled = true, token = tok, level = \" \", endpoint = \"\"");
        try (CompactionTelemetry telemetry = CompactionTelemetry.create(metrics, logsOn, c -> {
            seen[0] = c;
            return new InMemoryExporter();
        })) {
            assertEquals(CompactionTelemetry.EXPORTING, telemetry.status().get("logs"));
            assertEquals("http://localhost:4317", seen[0].getString("endpoint"));
        }
    }

    @Test
    void missingOrMalformedSectionsAndValuesNeverThrow() {
        try (CompactionTelemetry telemetry = CompactionTelemetry.create(ConfigFactory.empty())) {
            assertEquals(CompactionTelemetry.DISABLED, telemetry.status().get("metrics"));
            assertEquals(CompactionTelemetry.DISABLED, telemetry.status().get("logs"));
        }
        // e.g. --conf metrics=true, meant as metrics.enabled=true: off, but not reported as a choice
        try (CompactionTelemetry telemetry = CompactionTelemetry.create(ConfigFactory.parseString("metrics = true"))) {
            assertDegraded(telemetry, "metrics", "metrics must be a block of settings");
            assertEquals(CompactionTelemetry.DISABLED, telemetry.status().get("logs"));
        }
        try (CompactionTelemetry telemetry = CompactionTelemetry.create(
                ConfigFactory.parseString("enabled = 1"), ConfigFactory.parseString("enabled = maybe"))) {
            assertDegraded(telemetry, "metrics", "enabled");
            assertDegraded(telemetry, "logs", "enabled");
        }
        try (CompactionTelemetry telemetry = CompactionTelemetry.create(
                metricsOn("metric-token", "http://localhost:4317").withValue("export_interval",
                        com.typesafe.config.ConfigValueFactory.fromAnyRef("soon")), logsOff())) {
            assertDegraded(telemetry, "metrics", "export_interval");
        }
    }

    @Test
    void endpointAndTimeoutFallBackToTheMetricsValues() {
        Config metrics = metricsOff().withValue("endpoint",
                com.typesafe.config.ConfigValueFactory.fromAnyRef("http://collector:4317"));
        Config logs = ConfigFactory.parseString("enabled = true, token = tok, level = info");
        Config[] seen = new Config[1];
        try (CompactionTelemetry ignored = CompactionTelemetry.create(metrics, logs, c -> {
            seen[0] = c;
            return new InMemoryExporter();
        })) {
            assertEquals("http://collector:4317", seen[0].getString("endpoint"));
            assertEquals(metrics.getDuration("request_timeout"), seen[0].getDuration("request_timeout"));
        }
    }

    @Test
    void slf4jLinesArriveAsLogRecordsAboveTheThreshold() {
        int before = rootAppenderCount();
        InMemoryExporter exporter = new InMemoryExporter();
        Logger log = LoggerFactory.getLogger("compaction.test");

        try (CompactionTelemetry telemetry = CompactionTelemetry.create(
                metricsOff(), logsOn("tok", "INFO"), c -> exporter)) {
            assertEquals(before + 1, rootAppenderCount());
            assertInstanceOf(LoggingMeterRegistry.class, telemetry.registry());

            log.info("hello {}", "world");
            log.debug("hidden");
            telemetry.sdk().getSdkLoggerProvider().forceFlush().join(5, TimeUnit.SECONDS);

            List<LogRecordData> mine = exporter.from("compaction.test");
            assertEquals(1, mine.size(), () -> "records: " + exporter.records);
            LogRecordData record = mine.get(0);
            assertEquals("hello world", record.getBodyValue().asString());
            assertEquals(Severity.INFO, record.getSeverity());
            assertEquals("INFO", record.getSeverityText());
            assertEquals("compaction.test", record.getInstrumentationScopeInfo().getName());
            assertEquals(SERVICE, record.getResource().getAttribute(AttributeKey.stringKey("service.name")));
            assertNotNull(record.getAttributes().get(AttributeKey.stringKey("thread.name")));
        }

        assertEquals(before, rootAppenderCount());
        log.info("after close");
        assertEquals(1, exporter.from("compaction.test").size());
    }

    @Test
    void exceptionIsCapturedAsAttributes() {
        InMemoryExporter exporter = new InMemoryExporter();
        try (CompactionTelemetry telemetry = CompactionTelemetry.create(
                metricsOff(), logsOn("tok", "WARN"), c -> exporter)) {
            LoggerFactory.getLogger("compaction.test").error("boom", new IllegalStateException("tier blew up"));
            telemetry.sdk().getSdkLoggerProvider().forceFlush().join(5, TimeUnit.SECONDS);

            List<LogRecordData> mine = exporter.from("compaction.test");
            assertEquals(1, mine.size(), () -> "records: " + exporter.records);
            LogRecordData record = mine.get(0);
            assertEquals(Severity.ERROR, record.getSeverity());
            assertEquals(IllegalStateException.class.getName(),
                    record.getAttributes().get(AttributeKey.stringKey("exception.type")));
            assertEquals("tier blew up", record.getAttributes().get(AttributeKey.stringKey("exception.message")));
            String stack = record.getAttributes().get(AttributeKey.stringKey("exception.stacktrace"));
            assertNotNull(stack);
            assertTrue(stack.contains("CompactionTelemetryTest"), stack);
        }
    }

    @Test
    void credentialsInAFailedStartupAreMaskedBeforeExport() {
        // The shape of a failed startup: ConnectionPool wraps the failing statement, DuckDB's cause
        // echoes the connection string. Both reach exception.message / exception.stacktrace.
        var cause = new java.sql.SQLException("IO Error: Unable to connect to Postgres at \"host=db user=svc"
                + " password=FAKE_PG_PASSWORD\": Connection refused");
        var failure = new RuntimeException("Failed to execute on singleton connection: ATTACH"
                + " 'ducklake:postgres:host=db user=svc password=FAKE_PG_PASSWORD' AS lake", cause);
        InMemoryExporter exporter = new InMemoryExporter();
        try (CompactionTelemetry telemetry = CompactionTelemetry.create(
                metricsOff(), logsOn("tok", "INFO"), c -> exporter)) {
            LoggerFactory.getLogger("compaction.test").error("Startup failed: {}", failure.getMessage(), failure);
            telemetry.sdk().getSdkLoggerProvider().forceFlush().join(5, TimeUnit.SECONDS);

            List<LogRecordData> mine = exporter.from("compaction.test");
            assertEquals(1, mine.size(), () -> "records: " + exporter.records);
            LogRecordData record = mine.get(0);
            assertFalse(record.getBodyValue().asString().contains("FAKE_PG_PASSWORD"), record.getBodyValue().asString());
            record.getAttributes().forEach((key, value) ->
                    assertFalse(String.valueOf(value).contains("FAKE_PG_PASSWORD"), key + " = " + value));
            // still useful: the error and its cause are there, only the credential is masked
            String stack = record.getAttributes().get(AttributeKey.stringKey("exception.stacktrace"));
            assertTrue(stack.contains("Unable to connect to Postgres") && stack.contains("password=***"), stack);
        }
    }

    @Test
    void theSameTokenForLogsAndMetricsExportsNeither() {
        int before = rootAppenderCount();
        try (CompactionTelemetry telemetry = CompactionTelemetry.create(
                metricsOn("shared-token", "http://localhost:4317"),
                logsOn("Bearer shared-token", "INFO"), c -> fail("exporter built"))) {
            assertDegraded(telemetry, "metrics", "same as metrics.token");
            assertDegraded(telemetry, "logs", "same as metrics.token");
            assertNull(telemetry.sdk());
            assertInstanceOf(LoggingMeterRegistry.class, telemetry.registry());
            assertEquals(before, rootAppenderCount());
        }
    }
}
