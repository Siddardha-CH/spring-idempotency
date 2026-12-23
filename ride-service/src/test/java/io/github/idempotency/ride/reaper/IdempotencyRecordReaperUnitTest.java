
package io.github.idempotency.ride.reaper;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.Duration;
import java.util.Map;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.slf4j.LoggerFactory.getLogger;

@ExtendWith(MockitoExtension.class)
class IdempotencyRecordReaperUnitTest {

    private static final int BATCH_SIZE = 500;

    @Mock
    private IdempotencyRecordRepository repository;

    private IdempotencyRecordReaper tested;

    private final Logger reaperLog = (Logger) getLogger(IdempotencyRecordReaper.class);
    private final ListAppender<ILoggingEvent> logged = new ListAppender<>();
    private Level originalLevel;

    @BeforeEach
    void captureLog() {
        originalLevel = reaperLog.getLevel();
        reaperLog.setLevel(Level.DEBUG);
        logged.start();
        reaperLog.addAppender(logged);
    }

    @AfterEach
    void releaseLog() {
        reaperLog.detachAppender(logged);
        reaperLog.setLevel(originalLevel);
    }

    private static Map<String, Object> keyValues(ILoggingEvent event) {
        return event.getKeyValuePairs().stream().collect(Collectors.toMap(pair -> pair.key, pair -> pair.value));
    }

    @BeforeEach
    void setUp() {
        ReaperProperties properties = new ReaperProperties(
                Duration.ofMinutes(1),
                Duration.ofMinutes(5),
                BATCH_SIZE
        );

        tested = new IdempotencyRecordReaper(repository, properties);
    }

    @Test
    @DisplayName("UT reap() when nothing has expired should make one pass and delete nothing")
    void reap_whenNothingHasExpired_shouldMakeOnePassAndDeleteNothing() {
        // given
        when(repository.deleteExpired(BATCH_SIZE)).thenReturn(0);

        // when
        int deleted = tested.reap();

        // then
        assertThat(deleted).isZero();
        verify(repository, times(1)).deleteExpired(BATCH_SIZE);
    }

    @Test
    @DisplayName("UT reap() when full batches come back should keep deleting until a batch comes back short")
    void reap_whenFullBatchesComeBack_shouldKeepDeletingUntilBatchComesBackShort() {
        // given
        when(repository.deleteExpired(BATCH_SIZE))
                .thenReturn(BATCH_SIZE, BATCH_SIZE, 7);

        // when
        int deleted = tested.reap();

        // then
        assertThat(deleted).isEqualTo(2 * BATCH_SIZE + 7);
        verify(repository, times(3)).deleteExpired(BATCH_SIZE);
    }

    @Test
    @DisplayName("UT reap() when the last full batch emptied the table should stop after one empty pass")
    void reap_whenLastFullBatchEmptiedTable_shouldStopAfterOneEmptyPass() {
        // given
        when(repository.deleteExpired(BATCH_SIZE))
                .thenReturn(BATCH_SIZE, 0);

        // when
        int deleted = tested.reap();

        // then
        assertThat(deleted).isEqualTo(BATCH_SIZE);
        verify(repository, times(2)).deleteExpired(BATCH_SIZE);
    }

    @Test
    @DisplayName("UT reap() when both sweeps return full batches should run each until short and return the sum")
    void reap_whenBothSweepsReturnFullBatches_shouldRunEachUntilShortAndReturnSum() {
        // given
        when(repository.deleteExpired(BATCH_SIZE))
                .thenReturn(BATCH_SIZE, 7);
        when(repository.deleteStuckInProcess(IdempotencyRecordReaper.STUCK_AFTER, BATCH_SIZE))
                .thenReturn(BATCH_SIZE, BATCH_SIZE, 3);

        // when
        int deleted = tested.reap();

        // then
        assertThat(deleted).isEqualTo(BATCH_SIZE + 7 + 2 * BATCH_SIZE + 3);
        verify(repository, times(2)).deleteExpired(BATCH_SIZE);
        verify(repository, times(3)).deleteStuckInProcess(IdempotencyRecordReaper.STUCK_AFTER, BATCH_SIZE);
    }

    @Test
    @DisplayName("UT reap() when only records left in process are found should delete them in one short pass")
    void reap_whenOnlyRecordsLeftInProcessFound_shouldDeleteThemInOneShortPass() {
        // given
        when(repository.deleteExpired(BATCH_SIZE)).thenReturn(0);
        when(repository.deleteStuckInProcess(IdempotencyRecordReaper.STUCK_AFTER, BATCH_SIZE)).thenReturn(4);

        // when
        int deleted = tested.reap();

        // then
        assertThat(deleted).isEqualTo(4);
        verify(repository, times(1)).deleteExpired(BATCH_SIZE);
        verify(repository, times(1)).deleteStuckInProcess(IdempotencyRecordReaper.STUCK_AFTER, BATCH_SIZE);
    }

    @Test
    @DisplayName("UT reap() when records were deleted should log one INFO summary with both counts and the duration")
    void reap_whenRecordsWereDeleted_shouldLogOneInfoSummary() {
        // given
        when(repository.deleteExpired(BATCH_SIZE)).thenReturn(BATCH_SIZE, 7);
        when(repository.deleteStuckInProcess(IdempotencyRecordReaper.STUCK_AFTER, BATCH_SIZE)).thenReturn(3);

        // when
        tested.reap();

        // then
        assertThat(logged.list).singleElement().satisfies(event -> {
            assertThat(event.getLevel()).isEqualTo(Level.INFO);
            assertThat(event.getFormattedMessage())
                    .startsWith("Reaper deleted " + (BATCH_SIZE + 7) + " expired and 3 stuck idempotency records in ");
            assertThat(keyValues(event))
                    .containsEntry("expiredDeleted", BATCH_SIZE + 7)
                    .containsEntry("stuckDeleted", 3)
                    .containsKey("durationMs");
        });
    }

    @Test
    @DisplayName("UT reap() when nothing was deleted should log the summary at DEBUG only")
    void reap_whenNothingWasDeleted_shouldLogTheSummaryAtDebugOnly() {
        // given
        when(repository.deleteExpired(BATCH_SIZE)).thenReturn(0);

        // when
        tested.reap();

        // then
        assertThat(logged.list).singleElement().satisfies(event -> {
            assertThat(event.getLevel()).isEqualTo(Level.DEBUG);
            assertThat(keyValues(event))
                    .containsEntry("expiredDeleted", 0)
                    .containsEntry("stuckDeleted", 0);
        });
    }

    @Test
    @DisplayName("UT constructor when repository is null should throw NullPointerException")
    void constructor_whenRepositoryIsNull_shouldThrowNullPointerException() {
        // when / then
        assertThatThrownBy(() ->
                new IdempotencyRecordReaper(null,
                        new ReaperProperties(
                                Duration.ofMinutes(1),
                                Duration.ofMinutes(5),
                                BATCH_SIZE
                        )))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("repository cannot be null");
    }

    @Test
    @DisplayName("UT constructor when properties is null should throw NullPointerException")
    void constructor_whenPropertiesIsNull_shouldThrowNullPointerException() {
        // when / then
        assertThatThrownBy(() -> new IdempotencyRecordReaper(repository, null))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("properties cannot be null");
    }
}
