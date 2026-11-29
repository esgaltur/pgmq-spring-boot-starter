package io.github.esgaltur.pgmq.config;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;

/**
 * Creates the PGMQ extension and the starter's own tables at startup
 * ({@code spring.pgmq.initialize-schema=always}, the default).
 *
 * <p>Every statement is idempotent ({@code IF NOT EXISTS}), so the script runs as a whole and any
 * failure stops the application with an explanation. It used to continue on errors, which let an
 * application start without PGMQ and fail later, at its first queue operation.</p>
 *
 * <p>{@code IF NOT EXISTS} is not safe against a concurrent creator: two sessions creating the same
 * object at once can fail on a unique index of the system catalogs. That happens when several
 * replicas start together against a new database. The script therefore runs in one transaction
 * holding the advisory lock {@value #SCHEMA_LOCK_KEY}, so replicas initialize one after another and
 * the later ones find everything in place.</p>
 */
@Slf4j
@RequiredArgsConstructor
public class PgmqSchemaInitializer implements InitializingBean {

    /** Transaction-scoped advisory lock key serializing schema initialization across instances. */
    static final long SCHEMA_LOCK_KEY = 7_163_256_946_581_337_001L;

    private final DataSource dataSource;
    private final PgmqProperties properties;

    @Override
    public void afterPropertiesSet() {
        if (properties.getInitializeSchema() == PgmqProperties.SchemaInitializationMode.NEVER) {
            log.info("PGMQ schema initialization is disabled (spring.pgmq.initialize-schema=never).");
            return;
        }

        log.info("Initializing PGMQ schema from schema-pgmq.sql...");
        try {
            initializeSchema();
        } catch (SQLException | RuntimeException e) {
            throw new IllegalStateException("""
                    PGMQ schema initialization failed. The pgmq extension must be available to this \
                    PostgreSQL server (its files installed, see https://github.com/pgmq/pgmq) and the \
                    connecting role must be allowed to create it. Alternatively set \
                    spring.pgmq.initialize-schema=never and create the extension and the starter's \
                    tables in your own migrations (see schema-pgmq.sql).""", e);
        }
        log.info("PGMQ schema initialization complete.");
    }

    private void initializeSchema() throws SQLException {
        try (Connection connection = dataSource.getConnection()) {
            boolean autoCommit = connection.getAutoCommit();
            connection.setAutoCommit(false);
            try {
                try (Statement statement = connection.createStatement()) {
                    // Released by the commit or rollback below, so it never stays on a pooled connection.
                    statement.execute("SELECT pg_advisory_xact_lock(" + SCHEMA_LOCK_KEY + ")");
                }
                new ResourceDatabasePopulator(new ClassPathResource("schema-pgmq.sql")).populate(connection);
                connection.commit();
            } catch (SQLException | RuntimeException e) {
                try {
                    connection.rollback();
                } catch (SQLException rollbackFailure) {
                    e.addSuppressed(rollbackFailure);
                }
                throw e;
            } finally {
                connection.setAutoCommit(autoCommit);
            }
        }
    }
}
