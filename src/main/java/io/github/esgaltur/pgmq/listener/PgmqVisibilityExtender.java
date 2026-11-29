package io.github.esgaltur.pgmq.listener;

import io.github.esgaltur.pgmq.core.PgmqTemplate;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;

import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.concurrent.ScheduledFuture;

/**
 * Keeps messages that are still being processed invisible, for listeners with
 * {@code extendVisibility = true}. Without it a handler outliving its visibility timeout lets
 * another worker or instance read and process the same message concurrently.
 */
@Slf4j
final class PgmqVisibilityExtender implements AutoCloseable {

    /** Messages a worker currently holds. Release each one before changing its visibility yourself. */
    interface Lease extends AutoCloseable {

        Lease NONE = new Lease() {
            @Override
            public void release(long messageId) {
            }

            @Override
            public void close() {
            }
        };

        /**
         * Stops extending one message. When this returns, no extension of it is running or will
         * run, so a following backoff {@code set_vt} cannot be overwritten.
         */
        void release(long messageId);

        @Override
        void close();
    }

    private static final long MINIMUM_INTERVAL_MILLIS = 250L;

    private final PgmqTemplate pgmqTemplate;
    private final ThreadPoolTaskScheduler scheduler = new ThreadPoolTaskScheduler();

    PgmqVisibilityExtender(PgmqTemplate pgmqTemplate) {
        this.pgmqTemplate = pgmqTemplate;
        scheduler.setPoolSize(2);
        scheduler.setThreadNamePrefix("pgmq-vt-extender-");
        scheduler.setDaemon(true);
        scheduler.initialize();
    }

    /** Starts extending the given messages by {@code vtSeconds} every {@code vtSeconds / 2}. */
    Lease extend(String queue, int vtSeconds, Collection<Long> messageIds) {
        if (messageIds.isEmpty()) {
            return Lease.NONE;
        }
        Duration interval = interval(vtSeconds);
        ActiveLease lease = new ActiveLease(queue, vtSeconds, messageIds);
        lease.future = scheduler.scheduleWithFixedDelay(lease::extendAll, Instant.now().plus(interval), interval);
        return lease;
    }

    static Duration interval(int vtSeconds) {
        return Duration.ofMillis(Math.max(MINIMUM_INTERVAL_MILLIS, vtSeconds * 1000L / 2));
    }

    @Override
    public void close() {
        scheduler.shutdown();
    }

    private final class ActiveLease implements Lease {

        private final String queue;
        private final int vtSeconds;
        private final Set<Long> messageIds;
        private volatile ScheduledFuture<?> future;
        private boolean closed;

        ActiveLease(String queue, int vtSeconds, Collection<Long> messageIds) {
            this.queue = queue;
            this.vtSeconds = vtSeconds;
            this.messageIds = new LinkedHashSet<>(messageIds);
        }

        synchronized void extendAll() {
            Iterator<Long> iterator = messageIds.iterator();
            while (!closed && iterator.hasNext()) {
                long messageId = iterator.next();
                try {
                    if (!pgmqTemplate.extendVisibility(queue, messageId, vtSeconds)) {
                        // Finalized meanwhile (or deleted by someone else): nothing left to protect.
                        iterator.remove();
                    } else {
                        log.trace("Extended visibility of message {} on queue {} by {}s.",
                                messageId, queue, vtSeconds);
                    }
                } catch (RuntimeException exception) {
                    log.warn("Could not extend the visibility of message {} on queue {}: {}",
                            messageId, queue, exception.getMessage());
                    log.debug("PGMQ visibility extension failure.", exception);
                }
            }
        }

        @Override
        public synchronized void release(long messageId) {
            messageIds.remove(messageId);
        }

        @Override
        public void close() {
            synchronized (this) {
                closed = true;
                messageIds.clear();
            }
            ScheduledFuture<?> scheduled = future;
            if (scheduled != null) {
                scheduled.cancel(false);
            }
        }
    }
}
