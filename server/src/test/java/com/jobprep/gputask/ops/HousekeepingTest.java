package com.jobprep.gputask.ops;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.LocalDateTime;

import com.jobprep.gputask.common.JobLock;
import com.jobprep.gputask.ops.OpsMapper.Sample;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

/** 每份平台都能报自己的监控指标，但往库里只记一行。 */
class HousekeepingTest {

    @Test
    void everyPlatformReportsMetricsButOnlyOneSavesTheSample() {
        OpsMapper ops = mock(OpsMapper.class);
        JobLock lock = mock(JobLock.class);
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        Housekeeping job = new Housekeeping(ops, null, null, lock, registry);
        assertThat(registry.get("tasks.waiting").gauge().value()).isNaN();              // 还没查过，不能报成 0

        when(ops.current()).thenReturn(new Sample(LocalDateTime.now(), 7, 2, 65, 0, 0, 3, 4));
        job.sample();                                                                   // 另一份拿到了锁
        assertThat(registry.get("tasks.waiting").gauge().value()).isEqualTo(7);
        assertThat(registry.get("tasks.oldest.wait.seconds").gauge().value()).isEqualTo(65);
        assertThat(registry.get("outbox.pending").gauge().value()).isEqualTo(4);
        verify(ops, never()).saveSample(any());

        when(lock.tryLock(eq("sample"), any(), any())).thenReturn("令牌");
        job.sample();
        verify(ops, times(1)).saveSample(any());
    }
}
