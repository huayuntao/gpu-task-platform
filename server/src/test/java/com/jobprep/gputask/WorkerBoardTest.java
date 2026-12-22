package com.jobprep.gputask;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.jobprep.gputask.worker.WorkerBoard;
import com.jobprep.gputask.worker.WorkerMapper;
import com.jobprep.gputask.worker.WorkerMapper.WorkerView;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;

/** 执行机列表的缓存：有效期内不查库；过期时只有一个请求查库，其他的先用旧的；管理员改了就删；Redis 坏了直接查库。 */
class WorkerBoardTest extends DbTest {

    private static final String KEY = "gputask:cache:workers";

    @Autowired WorkerMapper mapper;
    @Autowired StringRedisTemplate redis;
    @Autowired ObjectMapper om;

    @BeforeEach
    void empty() {
        redis.delete(List.of(KEY, KEY + ":lock"));
    }

    @Test
    void changesShowUpAfterTheCacheExpiresOrIsEvicted() {
        WorkerBoard board = new WorkerBoard(mapper, redis, om, 60_000);
        assertThat(board.list().get(0).gpuUsed()).isZero();
        submit("n1");
        workers.claim(w1, 4, 0);
        assertThat(board.list().get(0).gpuUsed()).isZero();             // 还在有效期内，用的是缓存
        board.changed();
        assertThat(board.list().get(0).gpuUsed()).isEqualTo(1);
    }

    @Test
    void whenItExpiresOnlyOneRequestQueriesTheDatabase() throws Exception {
        WorkerMapper slow = mock(WorkerMapper.class);
        WorkerView view = new WorkerView(1L, "w1", 4, 0, true, true, null);
        when(slow.list()).thenAnswer(i -> {
            Thread.sleep(300);
            return List.of(view);
        });
        WorkerBoard board = new WorkerBoard(slow, redis, om, 2000);
        redis.opsForValue().set(KEY, om.writeValueAsString(java.util.Map.of("at", System.currentTimeMillis() - 5000, "data", List.of(view))));
        List<List<WorkerView>> got = together(8, board::list);
        assertThat(got).allSatisfy(l -> assertThat(l).containsExactly(view));
        verify(slow, times(1)).list();                                  // 另外 7 个先用旧的
    }

    @Test
    void withoutRedisItQueriesTheDatabase() {
        LettuceConnectionFactory broken = new LettuceConnectionFactory(new RedisStandaloneConfiguration("127.0.0.1", 1));
        broken.afterPropertiesSet();
        broken.start();
        try {
            WorkerBoard board = new WorkerBoard(mapper, new StringRedisTemplate(broken), om, 2000);
            assertThat(board.list()).extracting(WorkerView::name).containsExactly("w1", "w2");
        }
        finally {
            broken.destroy();
        }
    }
}
