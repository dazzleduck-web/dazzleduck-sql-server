package io.dazzleduck.sql.compaction;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.filter.ThresholdFilter;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigException;
import com.typesafe.config.ConfigFactory;
import com.typesafe.config.ConfigValue;
import io.dazzleduck.sql.common.ConfigConstants;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.logging.LoggingMeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.opentelemetry.exporter.otlp.logs.OtlpGrpcLogRecordExporter;
import io.opentelemetry.exporter.otlp.metrics.OtlpGrpcMetricExporter;
import io.opentelemetry.instrumentation.logback.appender.v1_0.OpenTelemetryAppender;
import io.opentelemetry.instrumentation.micrometer.v1_5.OpenTelemetryMeterRegistry;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.OpenTelemetrySdkBuilder;
import io.opentelemetry.sdk.logs.SdkLoggerProvider;
import io.opentelemetry.sdk.logs.export.BatchLogRecordProcessor;
import io.opentelemetry.sdk.logs.export.LogRecordExporter;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.metrics.export.PeriodicMetricReader;
import io.opentelemetry.sdk.resources.Resource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Chooses where this service's meters and log lines go, and owns the export pipeline when they
 * leave the process.
 *
 * <p>{@link CompactionState} instruments everything with Micrometer, so the meters reach
 * OpenTelemetry through the micrometer-1.5 bridge instead of being rewritten against the OTel
 * metrics API. Log lines keep going through SLF4J/Logback; when log export is on, an
 * {@link OpenTelemetryAppender} is attached to the root logger next to the console appender.
 *
 * <p>Each signal needs its own token: the collector routes every export by the token's
 * {@code x-dd-ingestion-queue} claim regardless of signal, and log and metric queues have different
 * schemas.
 *
 * @param sdk the OpenTelemetry SDK behind {@code registry} and {@code appender}, or null when
 *            neither signal is exported
 * @param appender the appender attached to the root logger, or null when log export is disabled
 * @param status per signal ({@code metrics}, {@code logs}): {@code exporting}, {@code disabled}, or
 *               {@code degraded: <reason>} when its config was rejected. Shown on the
 *               unauthenticated {@code /health}, so a reason never contains a configured value.
 */
record CompactionTelemetry(MeterRegistry registry, OpenTelemetrySdk sdk, OpenTelemetryAppender appender,
                           Map<String, String> status)
        implements Closeable {

    private static final Logger logger = LoggerFactory.getLogger(CompactionTelemetry.class);

    private static final String BEARER_PREFIX = "Bearer ";

    private static final Set<Level> LEVELS = Set.of(Level.TRACE, Level.DEBUG, Level.INFO, Level.WARN, Level.ERROR);

    private static final String METRICS = "metrics";
    private static final String LOGS = "logs";
    static final String DISABLED = "disabled";
    static final String EXPORTING = "exporting";
    static final String DEGRADED = "degraded: ";

    // Mirror application.conf, for a key that is blank or removed by an override.
    private static final Config METRIC_DEFAULTS = ConfigFactory.parseMap(Map.of(
            ConfigConstants.ENABLED_KEY, false,
            "endpoint", "http://localhost:4317",
            "export_interval", "1 minute",
            "request_timeout", "10 seconds",
            "service_name", "ducklake-compactor"));
    private static final Config LOG_DEFAULTS = ConfigFactory.parseMap(Map.of(
            ConfigConstants.ENABLED_KEY, false,
            "level", "INFO"));

    /**
     * A rejected setting. The message names the key and never its value (a token pasted into the
     * wrong variable must not reach {@code /health} or the log table); the cause has the detail.
     */
    private static final class Misconfigured extends RuntimeException {
        Misconfigured(String message) {
            super(message);
        }

        Misconfigured(String message, Throwable cause) {
            super(message, cause);
        }
    }

    /**
     * Never throws: a signal whose config is missing or invalid is logged at ERROR and left off
     * (logs on the console only), and {@code status} says so on {@code /health}. Export is
     * optional; compaction must not stop for it.
     *
     * @param root the service config holding the {@code metrics} and {@code logs} blocks
     */
    static CompactionTelemetry create(Config root) {
        Map<String, String> status = new LinkedHashMap<>();
        return create(section(root, METRICS, status), section(root, LOGS, status),
                CompactionTelemetry::otlpLogExporter, status);
    }

    static CompactionTelemetry create(Config metrics, Config logs) {
        return create(metrics, logs, CompactionTelemetry::otlpLogExporter);
    }

    /** {@code logExporterFactory} is the only network-touching piece of the log path; tests swap it. */
    static CompactionTelemetry create(Config metrics, Config logs,
                                      Function<Config, LogRecordExporter> logExporterFactory) {
        return create(metrics, logs, logExporterFactory, new LinkedHashMap<>());
    }

    private static Config section(Config root, String name, Map<String, String> status) {
        try {
            return root.hasPath(name) ? root.getConfig(name) : ConfigFactory.empty();
        } catch (ConfigException e) {
            status.put(name, degraded(name, new Misconfigured(name + " must be a block of settings", e)));
            return ConfigFactory.empty();
        }
    }

    /** @param status signals already rejected (see {@link #section}); those stay off */
    private static CompactionTelemetry create(Config metricsConfig, Config logsConfig,
                                              Function<Config, LogRecordExporter> logExporterFactory,
                                              Map<String, String> status) {
        Config metrics = withoutBlanks(metricsConfig).withFallback(METRIC_DEFAULTS);
        // Done here rather than as HOCON substitutions in the file, so --conf overrides of the
        // metrics values flow through (the file is resolved before those are merged).
        Config logs = withoutBlanks(logsConfig)
                .withFallback(metrics.withOnlyPath("endpoint"))
                .withFallback(metrics.withOnlyPath("request_timeout"))
                .withFallback(LOG_DEFAULTS);

        // Validate both signals before building either: the same-token check needs both tokens.
        String metricToken = null;
        if (!status.containsKey(METRICS)) {
            try {
                if (read("metrics.enabled", () -> metrics.getBoolean(ConfigConstants.ENABLED_KEY))) {
                    metricToken = bearerToken(metrics, METRICS, "DD_METRICS_OTLP_TOKEN");
                } else {
                    logger.info("OTLP metric export disabled — falling back to the logging registry");
                    status.put(METRICS, DISABLED);
                }
            } catch (RuntimeException e) {
                status.put(METRICS, degraded(METRICS, e));
            }
        }
        String logToken = null;
        Level level = null;
        if (!status.containsKey(LOGS)) {
            try {
                if (read("logs.enabled", () -> logs.getBoolean(ConfigConstants.ENABLED_KEY))) {
                    level = parseLevel(read("logs.level", () -> logs.getString("level")));
                    logToken = bearerToken(logs, LOGS, "DD_LOGS_OTLP_TOKEN");
                } else {
                    logger.info("OTLP log export disabled — logs stay on the console");
                    status.put(LOGS, DISABLED);
                }
            } catch (RuntimeException e) {
                status.put(LOGS, degraded(LOGS, e));
            }
        }
        if (metricToken != null && metricToken.equals(logToken)) {
            // The collector routes by the token's queue claim, so one token for both would write log
            // rows into the metrics queue (or the reverse). Which signal it belongs to is unknown
            // here, so neither is exported.
            Misconfigured e = new Misconfigured("logs.token is the same as metrics.token:"
                    + " log and metric queues have different schemas, so logs need their own token whose"
                    + " x-dd-ingestion-queue claim names a log queue (DD_LOGS_OTLP_TOKEN)");
            status.put(METRICS, degraded(METRICS, e));
            status.put(LOGS, degraded(LOGS, e));
            metricToken = null;
            logToken = null;
        }

        String serviceName = null;
        SdkMeterProvider meterProvider = null;
        if (metricToken != null) {
            try {
                serviceName = serviceName(metrics);
                meterProvider = meterProvider(metrics, metricToken, resource(serviceName));
            } catch (RuntimeException e) {
                status.put(METRICS, degraded(METRICS, e));
            }
        }
        SdkLoggerProvider loggerProvider = null;
        if (logToken != null) {
            try {
                serviceName = serviceName(metrics);
                loggerProvider = loggerProvider(logs, resource(serviceName), logExporterFactory);
            } catch (RuntimeException e) {
                status.put(LOGS, degraded(LOGS, e));
            }
        }
        if (meterProvider == null && loggerProvider == null) {
            return new CompactionTelemetry(new LoggingMeterRegistry(), null, null, status);
        }

        OpenTelemetrySdkBuilder sdkBuilder = OpenTelemetrySdk.builder();
        if (meterProvider != null) {
            sdkBuilder.setMeterProvider(meterProvider);
        }
        if (loggerProvider != null) {
            sdkBuilder.setLoggerProvider(loggerProvider);
        }
        OpenTelemetrySdk sdk = sdkBuilder.build();

        OpenTelemetryAppender appender = null;
        if (loggerProvider != null) {
            try {
                appender = attachAppender(sdk, level);
            } catch (RuntimeException e) {
                status.put(LOGS, degraded(LOGS, e));
            }
        }

        MeterRegistry registry;
        if (meterProvider != null) {
            registry = OpenTelemetryMeterRegistry.create(sdk);
        } else if (appender != null && status.get(METRICS).startsWith(DEGRADED)) {
            // Not the logging registry: its once-a-minute dump of every meter would be exported as
            // log lines, by a metrics mistake nobody chose.
            registry = new SimpleMeterRegistry();
        } else {
            registry = new LoggingMeterRegistry();
        }

        if (meterProvider != null) {
            status.put(METRICS, EXPORTING);
            logger.info("Exporting metrics to {} every {}s as service '{}'",
                    metrics.getString("endpoint"), metrics.getDuration("export_interval").toSeconds(), serviceName);
        }
        if (appender != null) {
            status.put(LOGS, EXPORTING);
            logger.info("Exporting logs at {} and above to {} as service '{}'",
                    level, logs.getString("endpoint"), serviceName);
            // The ERROR for a rejected signal was logged before the appender existed, so it is on
            // the console only. Repeat its reason for the log table.
            status.forEach((signal, state) -> {
                if (state.startsWith(DEGRADED)) {
                    logger.error("{} export is OFF: {}", capitalize(signal), state.substring(DEGRADED.length()));
                }
            });
        }
        return new CompactionTelemetry(registry, sdk, appender, status);
    }

    /**
     * Logs the full detail, which may quote a configured value, and returns the status without it.
     * Only called while no OTLP appender is attached, so the detail stays on the console.
     */
    private static String degraded(String signal, RuntimeException e) {
        String reason = e instanceof Misconfigured ? e.getMessage() : "unexpected " + e.getClass().getSimpleName();
        Throwable detail = e instanceof Misconfigured ? e.getCause() : e;
        logger.error("{} export is misconfigured and stays OFF; the compactor continues without it: {}{}",
                capitalize(signal), reason, detail == null ? "" : " (" + detail.getMessage() + ")");
        return DEGRADED + reason;
    }

    private static <T> T read(String key, Supplier<T> value) {
        try {
            return value.get();
        } catch (Misconfigured e) {
            throw e;
        } catch (RuntimeException e) {
            throw new Misconfigured(key + " is missing or invalid", e);
        }
    }

    private static Duration duration(Config config, String signal, String key, boolean zeroAllowed) {
        return read(signal + "." + key, () -> {
            Duration duration = config.getDuration(key);
            if (duration.isNegative() || (duration.isZero() && !zeroAllowed)) {
                throw new IllegalArgumentException(duration + " is out of range");
            }
            return duration;
        });
    }

    private static String serviceName(Config metrics) {
        return read("metrics.service_name", () -> metrics.getString("service_name"));
    }

    /**
     * Drops blank string values, so a variable that is set but empty (DD_LOGS_OTLP_ENDPOINT=)
     * counts as unset and the default applies.
     */
    private static Config withoutBlanks(Config config) {
        Config result = config;
        for (Map.Entry<String, ConfigValue> entry : config.entrySet()) {
            if (entry.getValue().unwrapped() instanceof String s && s.isBlank()) {
                result = result.withoutPath(entry.getKey());
            }
        }
        return result;
    }

    private static Resource resource(String serviceName) {
        return Resource.getDefault().toBuilder().put("service.name", serviceName).build();
    }

    // Both builders read every setting before creating the exporter and shut it down if the rest
    // fails: a rejected signal no longer ends the process, so nothing else would release it.
    private static SdkMeterProvider meterProvider(Config metrics, String token, Resource resource) {
        Duration timeout = duration(metrics, METRICS, "request_timeout", true);
        Duration interval = duration(metrics, METRICS, "export_interval", false);
        OtlpGrpcMetricExporter exporter = read("metrics.endpoint", () -> OtlpGrpcMetricExporter.builder()
                .setEndpoint(metrics.getString("endpoint"))
                .setTimeout(timeout)
                .addHeader("Authorization", token)
                .build());
        try {
            return SdkMeterProvider.builder()
                    .setResource(resource)
                    .registerMetricReader(PeriodicMetricReader.builder(exporter)
                            .setInterval(interval)
                            .build())
                    .build();
        } catch (RuntimeException e) {
            exporter.shutdown();
            throw e;
        }
    }

    private static SdkLoggerProvider loggerProvider(Config logs, Resource resource,
                                                    Function<Config, LogRecordExporter> logExporterFactory) {
        Duration timeout = duration(logs, LOGS, "request_timeout", true);
        // Every exported record passes through the redactor: DuckDB errors can echo the startup
        // script's credentials (connection-string passwords, CREATE SECRET values).
        LogRecordExporter exporter = read("logs.endpoint",
                () -> new RedactingLogRecordExporter(logExporterFactory.apply(logs)));
        try {
            return SdkLoggerProvider.builder()
                    .setResource(resource)
                    .addLogRecordProcessor(BatchLogRecordProcessor.builder(exporter)
                            .setExporterTimeout(timeout)
                            .build())
                    .build();
        } catch (RuntimeException e) {
            exporter.shutdown();
            throw e;
        }
    }

    private static LogRecordExporter otlpLogExporter(Config logs) {
        return OtlpGrpcLogRecordExporter.builder()
                .setEndpoint(logs.getString("endpoint"))
                .setTimeout(logs.getDuration("request_timeout"))
                .addHeader("Authorization", bearerToken(logs, LOGS, "DD_LOGS_OTLP_TOKEN"))
                .build();
    }

    private static OpenTelemetryAppender attachAppender(OpenTelemetrySdk sdk, Level level) {
        LoggerContext context = (LoggerContext) LoggerFactory.getILoggerFactory();
        ThresholdFilter threshold = new ThresholdFilter();
        threshold.setLevel(level.toString());
        threshold.start();

        OpenTelemetryAppender appender = new OpenTelemetryAppender();
        appender.setName("otlp");
        appender.setContext(context);
        appender.addFilter(threshold);
        appender.setCaptureExperimentalAttributes(true); // thread.name tells concurrent tier threads apart
        appender.setOpenTelemetry(sdk); // before start(): nothing is ever buffered for replay
        appender.start();
        ch.qos.logback.classic.Logger root = context.getLogger(Logger.ROOT_LOGGER_NAME);
        if (level.toInt() < root.getEffectiveLevel().toInt()) {
            logger.warn("logs.level={} is below the root logger's {}: lines under {} are never produced,"
                    + " so none are exported", level, root.getEffectiveLevel(), root.getEffectiveLevel());
        }
        root.addAppender(appender);
        return appender;
    }

    /**
     * An enabled exporter with no token has every RPC rejected by the collector (INVALID_ARGUMENT —
     * it requires a signed token with an x-dd-ingestion-queue claim), so the signal is left off
     * rather than exported into a void.
     */
    private static String bearerToken(Config config, String signal, String envVar) {
        String token = read(signal + ".token", () -> config.hasPath("token") ? config.getString("token").trim() : "");
        if (token.isEmpty()) {
            throw new Misconfigured(capitalize(signal) + " export is enabled but no OTLP token is"
                    + " configured — set " + signal + ".token (" + envVar + ") to a signed token carrying an"
                    + " x-dd-ingestion-queue claim naming the " + signal + " queue, or set "
                    + signal + ".enabled=false");
        }
        // The header value is sent verbatim, so a raw token would be rejected on every export.
        return token.startsWith(BEARER_PREFIX) ? token : BEARER_PREFIX + token;
    }

    private static String capitalize(String s) {
        return Character.toUpperCase(s.charAt(0)) + s.substring(1);
    }

    private static Level parseLevel(String name) {
        // Level.toLevel also accepts OFF and ALL; OFF would be an enabled export that ships nothing.
        Level level = Level.toLevel(name.trim().toUpperCase(Locale.ROOT), null);
        if (level == null || !LEVELS.contains(level)) {
            throw new Misconfigured("logs.level must be one of TRACE, DEBUG, INFO, WARN, ERROR");
        }
        return level;
    }

    @Override
    public void close() {
        registry.close(); // stops the registry's own publishing/step thread (logging or OTel bridge)
        if (appender != null) {
            // Detach before stop, so no line lands on a stopped appender and Logback stays quiet.
            ((LoggerContext) LoggerFactory.getILoggerFactory())
                    .getLogger(Logger.ROOT_LOGGER_NAME).detachAppender(appender);
            appender.stop();
        }
        if (sdk != null) {
            sdk.close(); // flushes the last metric interval and the batched log records
        }
    }
}
