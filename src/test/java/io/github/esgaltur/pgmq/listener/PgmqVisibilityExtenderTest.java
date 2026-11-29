package io.github.esgaltur.pgmq.listener;

import io.github.esgaltur.pgmq.core.PgmqTemplate;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.after;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class PgmqVisibilityExtenderTest {

    private PgmqTemplate pgmqTemplate;
    private PgmqVisibilityExtender extender;

    @BeforeEach
    void setUp() {
        pgmqTemplate = mock(PgmqTemplate.class);
        when(pgmqTemplate.extendVisibility(anyString(), anyLong(), anyInt())).thenReturn(true);
        extender = new PgmqVisibilityExtender(pgmqTemplate);
    }

    @AfterEach
    void tearDown() {
        extender.close();
    }

    @Test
    void extendsEveryHeldMessageByItsVisibilityTimeoutUntilClosed() {
        PgmqVisibilityExtender.Lease lease = extender.extend("jobs", 1, List.of(1L, 2L));

        verify(pgmqTemplate, timeout(3_000).atLeast(2)).extendVisibility("jobs", 1L, 1);
        verify(pgmqTemplate, timeout(3_000).atLeast(2)).extendVisibility("jobs", 2L, 1);

        lease.close();
        // close() waits for a running extension, so nothing may follow it.
        clearInvocations(pgmqTemplate);
        verify(pgmqTemplate, after(1_200).never()).extendVisibility(anyString(), anyLong(), anyInt());
    }

    @Test
    void aReleasedMessageIsNoLongerExtended() {
        PgmqVisibilityExtender.Lease lease = extender.extend("jobs", 1, List.of(1L, 2L));
        lease.release(1L);

        verify(pgmqTemplate, timeout(3_000).atLeast(2)).extendVisibility("jobs", 2L, 1);
        verify(pgmqTemplate, never()).extendVisibility("jobs", 1L, 1);
        lease.close();
    }

    @Test
    void aMessageThatIsGoneStopsBeingExtended() {
        when(pgmqTemplate.extendVisibility("jobs", 1L, 1)).thenReturn(false);
        PgmqVisibilityExtender.Lease lease = extender.extend("jobs", 1, List.of(1L, 2L));

        verify(pgmqTemplate, timeout(3_000).atLeast(3)).extendVisibility("jobs", 2L, 1);
        verify(pgmqTemplate, times(1)).extendVisibility("jobs", 1L, 1);
        lease.close();
    }

    @Test
    void aFailedExtensionIsRetriedOnTheNextTick() {
        when(pgmqTemplate.extendVisibility("jobs", 1L, 1))
                .thenThrow(new IllegalStateException("connection refused"))
                .thenReturn(true);
        PgmqVisibilityExtender.Lease lease = extender.extend("jobs", 1, List.of(1L));

        verify(pgmqTemplate, timeout(3_000).atLeast(2)).extendVisibility("jobs", 1L, 1);
        lease.close();
    }

    @Test
    void extendsAtHalfTheVisibilityTimeoutWithAFloor() {
        assertEquals(Duration.ofSeconds(15), PgmqVisibilityExtender.interval(30));
        assertEquals(Duration.ofMillis(500), PgmqVisibilityExtender.interval(1));
        assertSame(PgmqVisibilityExtender.Lease.NONE, extender.extend("jobs", 30, List.of()));
    }
}
