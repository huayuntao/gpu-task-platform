package com.jobprep.gputask.analysis;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.function.Consumer;

import com.jobprep.gputask.common.TaskSettings;
import com.jobprep.gputask.event.ConsumedMapper;
import com.jobprep.gputask.event.Outbox;
import com.jobprep.gputask.event.TaskEvent;
import com.jobprep.gputask.task.Attempt;
import com.jobprep.gputask.task.AttemptMapper;
import com.jobprep.gputask.task.TaskMapper;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;

/** 规则认不出、要问大模型的，转到单独的队列，不在这个队列的消费线程里等；任务编号放进日志，处理完清掉。 */
class FailureAnalyzerTest {

    private final AttemptMapper attempts = mock(AttemptMapper.class);
    private final ConsumedMapper consumed = mock(ConsumedMapper.class);
    private final Outbox outbox = mock(Outbox.class);
    private final LlmAdvisor llm = mock(LlmAdvisor.class);
    private final TransactionTemplate tx = mock(TransactionTemplate.class);
    private final FailureAnalyzer analyzer = new FailureAnalyzer(attempts, mock(TaskMapper.class), consumed, outbox, llm,
            new TaskSettings(30, 3, 0, 30, "fair", List.of(), true, 60, 60, 300), tx);

    private static Attempt failed(String log) {
        return new Attempt(1L, 1, 1L, "w1", null, null, 1, log, null, null, null, null, null, null);
    }

    @Test
    @SuppressWarnings("unchecked")
    void onlyUnknownFailuresWaitForTheModelAndTheyWaitInTheirOwnQueue() {
        doAnswer(i -> {
            ((Consumer<TransactionStatus>) i.getArgument(0)).accept(null);
            return null;
        }).when(tx).executeWithoutResult(any());
        when(consumed.firstTime(any(), anyLong())).thenReturn(1);
        when(llm.enabled()).thenReturn(true);
        when(attempts.find(1L, 1)).thenReturn(failed("something strange"));
        when(attempts.find(2L, 1)).thenReturn(failed("RuntimeError: CUDA out of memory"));
        when(llm.ask(any(), any())).thenAnswer(i -> {
            assertThat(MDC.get("task")).isEqualTo("任务1-1");                    // 日志带着任务编号
            return new Diagnosis("OTHER", "第 3 列的格式不对", "LLM", false);
        });

        analyzer.onFailed(new TaskEvent(1L, 1), "11");
        verify(llm, never()).ask(any(), any());                                 // 不在这里等大模型
        verify(outbox).add(eq("task.llm"), any());
        analyzer.onFailed(new TaskEvent(2L, 1), "12");
        verify(attempts).saveReason(eq(2L), eq(1), eq("GPU_OOM"), any(), eq("RULE"));
        analyzer.onUnknown(new TaskEvent(1L, 1), "13");
        verify(attempts).saveReason(1L, 1, "OTHER", "第 3 列的格式不对", "LLM");
        verify(consumed).firstTime("llm", 13L);
        assertThat(MDC.get("task")).isNull();                                   // 线程会被下一条消息复用，处理完清掉了
    }
}
