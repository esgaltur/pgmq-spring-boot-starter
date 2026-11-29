package io.github.esgaltur.pgmq;

import io.github.esgaltur.pgmq.annotation.PgmqListener;
import io.github.esgaltur.pgmq.annotation.PgmqListenerMode;
import io.github.esgaltur.pgmq.config.PgmqProperties;
import io.github.esgaltur.pgmq.config.PgmqSchemaInitializer;
import io.github.esgaltur.pgmq.core.PgmqTemplate;
import io.github.esgaltur.pgmq.listener.PgmqListenerStatus;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.logging.LoggingSystem;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Two application instances, as two pods would be, consuming the same queues of one PostgreSQL.
 * Each instance is a separate Spring context with its own pool, LISTEN connection and workers.
 */
@Testcontainers
class PgmqMultiInstanceIntegrationTest {

    private static final String DATABASE = "pgmq_multi";

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>(
            DockerImageName.parse("ghcr.io/pgmq/pg18-pgmq:v1.13.2").asCompatibleSubstituteFor("postgres"))
            .withDatabaseName(DATABASE)
            .withUsername("postgres")
            .withPassword("postgres");

    /** "queue/job id" to the instances that started processing it, in order. */
    static final Map<String, List<String>> deliveries = new ConcurrentHashMap<>();
    /** "queue/job id" to the number of handler runs that returned. */
    static final Map<String, AtomicInteger> completions = new ConcurrentHashMap<>();

    private static ConfigurableApplicationContext instanceA;
    private static ConfigurableApplicationContext instanceB;
    private static JdbcTemplate jdbc;
    private static PgmqTemplate pgmq;

    @BeforeAll
    static void startTwoInstances() {
        jdbc = new JdbcTemplate(dataSource(DATABASE));
        jdbc.execute("CREATE TABLE multi_effects (job_id TEXT NOT NULL)");

        // Started together against a database without the pgmq extension: a first deploy with two replicas.
        // Real pods have a JVM each; here both would re-initialize the one global Logback context at the same
        // moment ("Unable to find Spring Environment in logger context"), so Spring leaves logging alone.
        String loggingSystem = System.setProperty(LoggingSystem.SYSTEM_PROPERTY, LoggingSystem.NONE);
        try {
            CompletableFuture<ConfigurableApplicationContext> a = CompletableFuture.supplyAsync(() -> start("a"));
            CompletableFuture<ConfigurableApplicationContext> b = CompletableFuture.supplyAsync(() -> start("b"));
            instanceA = a.join();
            instanceB = b.join();
        } finally {
            if (loggingSystem == null) {
                System.clearProperty(LoggingSystem.SYSTEM_PROPERTY);
            } else {
                System.setProperty(LoggingSystem.SYSTEM_PROPERTY, loggingSystem);
            }
        }
        pgmq = instanceA.getBean(PgmqTemplate.class);
    }

    @AfterAll
    static void stopInstances() {
        if (instanceA != null) {
            instanceA.close();
        }
        if (instanceB != null) {
            instanceB.close();
        }
    }

    @Test
    void instancesStartingTogetherBothEnableNotifications() {
        // pgmq.enable_notify_insert is not safe to run concurrently; a losing instance fell back to polling.
        for (ConfigurableApplicationContext instance : List.of(instanceA, instanceB)) {
            PgmqListenerStatus.QueueStatus drain = instance.getBean(PgmqListenerStatus.class)
                    .snapshot().queues().get("multi_drain");
            assertEquals(PgmqListenerMode.NOTIFY, drain.effectiveMode(), drain.detail());
        }
        assertEquals(1, jdbc.queryForObject("""
                SELECT COUNT(*) FROM pg_trigger
                WHERE tgrelid = 'pgmq.q_multi_drain'::regclass
                  AND tgname = 'trigger_notify_queue_insert_listeners'
                """, Integer.class));
    }

    @Test
    void everyMessageIsProcessedExactlyOnceAndNoneIsLost() {
        int messages = 300;
        for (int index = 0; index < messages; index++) {
            pgmq.send("multi_drain", new Job("drain-" + index, 5));
        }

        await(Duration.ofSeconds(60), () -> keysOf("multi_drain").size() == messages);
        pause(Duration.ofSeconds(1)); // room for a duplicate to show up

        List<String> duplicated = keysOf("multi_drain").stream()
                .filter(key -> deliveries.get(key).size() != 1)
                .toList();
        assertTrue(duplicated.isEmpty(), "Delivered more than once: " + duplicated);
        assertEquals(0L, queueLength("multi_drain"));
        assertEquals((long) messages, archived("multi_drain"));

        Map<String, Long> perInstance = keysOf("multi_drain").stream()
                .collect(Collectors.groupingBy(key -> deliveries.get(key).get(0), Collectors.counting()));
        System.out.println("multi_drain messages per instance: " + perInstance);
    }

    @Test
    void aHandlerOutlivingItsVisibilityTimeoutRunsOnceWhenVisibilityIsExtended() {
        int messages = 4;
        for (int index = 0; index < messages; index++) {
            pgmq.send("multi_slow_extended", new Job("extended-" + index, 2_500));
        }

        await(Duration.ofSeconds(30), () -> completed("multi_slow_extended") == messages);
        pause(Duration.ofSeconds(2)); // past several vt = 1s windows

        keysOf("multi_slow_extended").forEach(key ->
                assertEquals(1, deliveries.get(key).size(), key + " deliveries: " + deliveries.get(key)));
        assertEquals(messages, keysOf("multi_slow_extended").size());
        assertEquals(0L, queueLength("multi_slow_extended"));
        assertEquals((long) messages, archived("multi_slow_extended"));
    }

    /** The hazard the option exists for; it also shows the test above is not passing by luck. */
    @Test
    void withoutExtensionAHandlerOutlivingItsVisibilityTimeoutRunsTwiceConcurrently() {
        pgmq.send("multi_slow_plain", new Job("plain", 2_500));

        await(Duration.ofSeconds(15), () -> deliveries.getOrDefault("multi_slow_plain/plain", List.of()).size() >= 2);
        List<String> instances = deliveries.get("multi_slow_plain/plain");
        assertTrue(instances.containsAll(List.of("a", "b")), "Both instances ran it: " + instances);
    }

    @Test
    void aTransactionalHandlerRunningTwiceCommitsItsDatabaseWorkOnce() {
        pgmq.send("multi_slow_transactional", new Job("transactional", 2_500));

        String key = "multi_slow_transactional/transactional";
        await(Duration.ofSeconds(15), () -> deliveries.getOrDefault(key, List.of()).size() >= 2);
        await(Duration.ofSeconds(15), () -> completions.getOrDefault(key, new AtomicInteger()).get() == deliveries.get(key).size());
        pause(Duration.ofMillis(500)); // let the losing transaction roll back

        assertEquals(1, jdbc.queryForObject(
                "SELECT COUNT(*) FROM multi_effects WHERE job_id = 'transactional'", Integer.class));
        assertEquals(0L, queueLength("multi_slow_transactional"));
    }

    @Test
    void schemaInitializationSucceedsWhenManyInstancesStartTogether() throws Exception {
        int instances = 8;
        for (int round = 0; round < 5; round++) {
            String database = "fresh_" + round;
            jdbc.execute("CREATE DATABASE " + database);
            PgmqProperties properties = new PgmqProperties();
            CountDownLatch go = new CountDownLatch(1);
            ExecutorService executor = Executors.newFixedThreadPool(instances);
            try {
                List<Future<?>> starts = new ArrayList<>();
                for (int instance = 0; instance < instances; instance++) {
                    PgmqSchemaInitializer initializer = new PgmqSchemaInitializer(dataSource(database), properties);
                    starts.add(executor.submit(() -> {
                        go.await();
                        initializer.afterPropertiesSet();
                        return null;
                    }));
                }
                go.countDown();
                for (Future<?> start : starts) {
                    start.get(); // rethrows a failed initialization
                }
            } finally {
                executor.shutdownNow();
            }
            assertEquals(1, new JdbcTemplate(dataSource(database)).queryForObject(
                    "SELECT COUNT(*) FROM pg_extension WHERE extname = 'pgmq'", Integer.class));
        }
    }

    // --- the application each instance runs ---

    public record Job(String id, long sleepMillis) {
    }

    /** Not a {@code @Component}: other tests scan this package and must not pick it up. */
    @EnableAutoConfiguration
    @Import(InstanceListeners.class)
    static class InstanceApplication {
    }

    static class InstanceListeners {

        @Value("${test.instance}")
        String instance;

        @Autowired
        JdbcTemplate jdbcTemplate;

        @PgmqListener(queue = "multi_drain", concurrency = "2")
        public void drain(Job job) {
            handle("multi_drain", job);
        }

        @PgmqListener(queue = "multi_slow_extended", mode = PgmqListenerMode.POLLING, pollInterval = 100,
                vt = 1, transactional = false, extendVisibility = true)
        public void slowExtended(Job job) {
            handle("multi_slow_extended", job);
        }

        @PgmqListener(queue = "multi_slow_plain", mode = PgmqListenerMode.POLLING, pollInterval = 100,
                vt = 1, transactional = false)
        public void slowPlain(Job job) {
            handle("multi_slow_plain", job);
        }

        @PgmqListener(queue = "multi_slow_transactional", mode = PgmqListenerMode.POLLING, pollInterval = 100,
                vt = 1)
        public void slowTransactional(Job job) {
            jdbcTemplate.update("INSERT INTO multi_effects (job_id) VALUES (?)", job.id());
            handle("multi_slow_transactional", job);
        }

        private void handle(String queue, Job job) {
            String key = queue + "/" + job.id();
            deliveries.computeIfAbsent(key, ignored -> new CopyOnWriteArrayList<>()).add(instance);
            try {
                pause(Duration.ofMillis(job.sleepMillis()));
            } finally {
                completions.computeIfAbsent(key, ignored -> new AtomicInteger()).incrementAndGet();
            }
        }
    }

    // --- helpers ---

    private static ConfigurableApplicationContext start(String instance) {
        return new SpringApplicationBuilder(InstanceApplication.class)
                .web(WebApplicationType.NONE)
                .properties(
                        "spring.main.banner-mode=off",
                        "spring.datasource.url=" + jdbcUrl(DATABASE),
                        "spring.datasource.username=" + postgres.getUsername(),
                        "spring.datasource.password=" + postgres.getPassword(),
                        "spring.pgmq.auto-create-queue=true",
                        "spring.pgmq.listener-mode=notify",
                        "spring.pgmq.notification-recovery-interval=5s",
                        "test.instance=" + instance)
                .run();
    }

    private static List<String> keysOf(String queue) {
        return deliveries.keySet().stream().filter(key -> key.startsWith(queue + "/")).toList();
    }

    private static long completed(String queue) {
        return completions.entrySet().stream()
                .filter(entry -> entry.getKey().startsWith(queue + "/"))
                .mapToInt(entry -> entry.getValue().get())
                .sum();
    }

    private static long queueLength(String queue) {
        return jdbc.queryForObject("SELECT queue_length FROM pgmq.metrics(?)", Long.class, queue);
    }

    private static long archived(String queue) {
        return jdbc.queryForObject("SELECT COUNT(*) FROM pgmq.\"a_" + queue + "\"", Long.class);
    }

    private static String jdbcUrl(String database) {
        return "jdbc:postgresql://" + postgres.getHost() + ":" + postgres.getFirstMappedPort() + "/" + database;
    }

    private static DriverManagerDataSource dataSource(String database) {
        return new DriverManagerDataSource(jdbcUrl(database), postgres.getUsername(), postgres.getPassword());
    }

    private static void await(Duration limit, BooleanSupplier condition) {
        long deadline = System.nanoTime() + limit.toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Condition not met within " + limit + "; deliveries: "
                        + Collections.unmodifiableMap(deliveries));
            }
            pause(Duration.ofMillis(50));
        }
    }

    private static void pause(Duration duration) {
        try {
            Thread.sleep(duration.toMillis());
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(exception);
        }
    }
}
