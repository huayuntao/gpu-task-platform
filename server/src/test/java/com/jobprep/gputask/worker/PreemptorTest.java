package com.jobprep.gputask.worker;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;

import com.jobprep.gputask.task.TaskMapper.Borrowed;
import com.jobprep.gputask.task.TaskMapper.Free;
import org.junit.jupiter.api.Test;

/** 选哪些任务收回：不用数据库。Borrowed 的参数依次是任务、第几次、提交人、卡数、机器、提交人限额、提交人在用。 */
class PreemptorTest {

    @Test
    void takesOnlyWhatIsOverTheLimitAndPrefersTheMachineThatNeedsFewest() {
        List<Borrowed> borrowed = List.of(
                new Borrowed(11L, 1, 7L, 1, 1L, 1, 3),      // 用户 7 限额 1、在用 3：超出 2 张
                new Borrowed(12L, 1, 7L, 1, 1L, 1, 3),
                new Borrowed(13L, 1, 7L, 1, 1L, 1, 3),
                new Borrowed(21L, 1, 8L, 2, 2L, 0, 2));     // 用户 8 限额 0，2 张都是借的
        // 机器 1 空 0 张，最多收 2 张（第三个在限额内）；机器 2 空 1 张，收一个 2 张的就有 3 张
        assertThat(Preemptor.choose(3, List.of(new Free(1L, 0), new Free(2L, 1)), borrowed)).extracting(Borrowed::id).containsExactly(21L);
        assertThat(Preemptor.choose(2, List.of(new Free(1L, 0), new Free(2L, 0)), borrowed)).extracting(Borrowed::id).containsExactly(11L, 12L);
        assertThat(Preemptor.choose(3, List.of(new Free(1L, 0)), borrowed)).isEmpty();      // 收了也不够，就不收
        assertThat(Preemptor.choose(1, List.of(new Free(1L, 0), new Free(2L, 1)), borrowed)).isEmpty();   // 已经有机器空着
    }
}
