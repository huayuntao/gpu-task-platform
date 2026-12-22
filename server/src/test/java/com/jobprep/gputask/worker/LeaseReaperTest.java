package com.jobprep.gputask.worker;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;

import com.jobprep.gputask.common.TaskSettings;
import com.jobprep.gputask.task.TaskMapper;
import com.jobprep.gputask.task.TaskMapper.Expired;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.transaction.support.TransactionTemplate;

/** 平台重启或数据库故障后，要先等一个租约，不能马上收回任务。 */
class LeaseReaperTest {

    private final TaskMapper tasks = mock(TaskMapper.class);

    private final TransactionTemplate tx = mock(TransactionTemplate.class);

    private final LeaseReaper reaper = new LeaseReaper(tasks, null, null, new TaskSettings(30, 3, 1800, 30, "fair", List.of(), true, 60, 60, 300), tx);

    private void tickAt(int second) {
        reaper.clock = Clock.fixed(Instant.EPOCH.plus(Duration.ofSeconds(second)), ZoneOffset.UTC);
        reaper.tick();
    }

    @Test
    void waitsOneLeaseAfterStartAndAfterDatabaseFailure() {
        when(tasks.findExpired()).thenReturn(List.of(new Expired(1L, 1)));
        tickAt(0);
        tickAt(25);
        when(tasks.findExpired()).thenThrow(new DataAccessResourceFailureException("数据库断开"));
        tickAt(29);
        org.mockito.Mockito.reset(tasks);
        when(tasks.findExpired()).thenReturn(List.of(new Expired(1L, 1)));
        tickAt(31);
        tickAt(60);
        verify(tx, never()).executeWithoutResult(any());
        tickAt(61);
        verify(tx).executeWithoutResult(any());
    }
}
