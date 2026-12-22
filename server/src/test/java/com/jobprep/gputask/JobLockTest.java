package com.jobprep.gputask;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.Objects;

import com.jobprep.gputask.common.JobLock;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

/** 定时任务的锁：同时抢只有一个拿到；只能删自己的；过期后别人能拿。 */
class JobLockTest extends DbTest {

    @Autowired JobLock lock;

    @Test
    void onlyOneOfManyGetsItAndOnlyTheOwnerCanReleaseIt() throws Exception {
        String name = "test-" + System.nanoTime();
        List<String> tokens = together(8, () -> lock.tryLock(name, Duration.ofSeconds(5), null));
        assertThat(tokens.stream().filter(Objects::nonNull)).hasSize(1);
        String mine = tokens.stream().filter(Objects::nonNull).findFirst().orElseThrow();
        lock.unlock(name, "别人的令牌");
        assertThat(lock.tryLock(name, Duration.ofSeconds(5), null)).isNull();      // 还在
        lock.unlock(name, mine);
        assertThat(lock.tryLock(name, Duration.ofSeconds(5), null)).isNotNull();   // 删掉了，别人能拿
    }

    @Test
    void anExpiredLockCanBeTakenAndTheOldOwnerCannotDeleteTheNewOne() throws Exception {
        String name = "test-" + System.nanoTime();
        String old = lock.tryLock(name, Duration.ofMillis(200), null);
        Thread.sleep(300);                                                          // 拿着锁的那份卡住了，锁过期
        String fresh = lock.tryLock(name, Duration.ofSeconds(5), null);
        assertThat(fresh).isNotNull();
        lock.unlock(name, old);                                                     // 卡住的那份醒来，释放“自己的”锁
        assertThat(lock.tryLock(name, Duration.ofSeconds(5), null)).isNull();      // 新的锁还在
    }
}
