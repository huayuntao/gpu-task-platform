package com.jobprep.gputask.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import com.jobprep.gputask.auth.AuthMapper;
import com.jobprep.gputask.auth.Caller;
import com.jobprep.gputask.common.TaskSettings;
import com.jobprep.gputask.task.TaskMapper;
import com.jobprep.gputask.task.TaskMapper.Candidate;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/** 很多执行机同时来领时，同一份平台里怎么排队。领得对不对在 TaskFlowTest 里用真数据库测。 */
class ClaimQueueTest {

    private final TaskMapper tasks = mock(TaskMapper.class);

    private final AuthMapper users = mock(AuthMapper.class);

    private final WorkerService service = new WorkerService(tasks, null, users, null, null, null, null, null, null,
            new TaskSettings(30, 3, 0, 30, "fair", List.of(), true, 60, 60, 300),
            new TransactionTemplate(mock(PlatformTransactionManager.class)));

    private final CountDownLatch entered = new CountDownLatch(1);

    private final CountDownLatch release = new CountDownLatch(1);

    private Object block() throws InterruptedException {
        entered.countDown();
        release.await(20, TimeUnit.SECONDS);
        return null;
    }

    private void claim(long machine) {
        service.claim(new Caller(machine, "m" + machine, false, 8), 8, 0);
    }

    @Test
    void whileOneRequestIsClaimingForAUserOthersGoToTheNextUser() throws Exception {
        when(tasks.fairCandidates(anyInt(), anyInt(), anyLong(), anyInt()))
                .thenReturn(List.of(new Candidate(11L, 1L, 1), new Candidate(22L, 2L, 1)));
        when(users.tryLockMaxGpu(1L)).thenAnswer(i -> block());
        when(users.lockMaxGpu(anyLong())).thenReturn(0);
        when(users.tryLockMaxGpu(2L)).thenReturn(null);
        CompletableFuture<Void> first = CompletableFuture.runAsync(() -> claim(1));
        assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();

        claim(2);

        verify(users).tryLockMaxGpu(1L);            // 只有第一个请求去锁过
        verify(users).tryLockMaxGpu(2L);
        release.countDown();
        first.get(5, TimeUnit.SECONDS);
    }

    @Test
    void afterOneClaimEndsTheUserCanBeTriedAgain() {
        when(tasks.fairCandidates(anyInt(), anyInt(), anyLong(), anyInt())).thenReturn(List.of(new Candidate(11L, 1L, 1)));
        when(users.lockMaxGpu(anyLong())).thenReturn(0);

        claim(1);
        claim(2);

        verify(users, times(2)).tryLockMaxGpu(1L);
    }

    @Test
    void whenTheDatabaseIsSlowLaterRequestsGiveUpInsteadOfBorrowing() throws Exception {
        when(tasks.fairCandidates(anyInt(), anyInt(), anyLong(), anyInt())).thenAnswer(i -> {
            block();
            return List.of();
        });
        CompletableFuture<Void> first = CompletableFuture.runAsync(() -> claim(1));
        assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();

        long begin = System.nanoTime();
        claim(2);

        assertThat(TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - begin)).isBetween(2L, WorkerService.QUEUE_SECONDS + 2L);
        verify(tasks, never()).borrowCandidates(anyInt(), anyLong(), anyInt());     // 还不知道限额内有没有任务
        release.countDown();
        first.get(5, TimeUnit.SECONDS);
    }
}
