package com.jobprep.gputask;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import com.jobprep.gputask.auth.AuthMapper;
import com.jobprep.gputask.auth.Caller;
import com.jobprep.gputask.auth.Tokens;
import com.jobprep.gputask.script.ScriptMapper;
import com.jobprep.gputask.task.Task;
import com.jobprep.gputask.task.TaskService;
import com.jobprep.gputask.task.TaskService.SubmitRequest;
import com.jobprep.gputask.worker.WorkerService;
import com.jobprep.gputask.worker.WorkerService.FinishRequest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;

/** 连真实的 MySQL、RabbitMQ、Redis 测试（库名必须以 _test 结尾），因为要验证的正是索引、行锁、事务和消息。 */
@SpringBootTest(properties = {"gputask.submit-per-minute=100000", "gputask.reserve-after-seconds=1800",
        "gputask.preempt-interval-ms=3600000"})     // 收卡由测试自己调用，后台不定时跑
abstract class DbTest {

    @Autowired JdbcTemplate jdbc;
    @Autowired AuthMapper auth;
    @Autowired ScriptMapper scripts;
    @Autowired TaskService tasks;
    @Autowired WorkerService workers;

    Caller alice;
    Caller bob;
    Caller admin;
    Caller w1;
    Caller w2;
    long script;

    @BeforeEach
    void clean() {
        assertThat(jdbc.queryForObject("SELECT DATABASE()", String.class)).endsWith("_test");
        // 用 DELETE 而不是 TRUNCATE：编号继续往上涨，上个测试还没处理完的消息就不会撞上新任务
        for (String table : List.of("label_result", "label_clip", "label_job", "notification", "task_point", "task_attempt", "task", "search", "task_batch", "outbox", "change_log", "dataset_version", "pipeline_run", "pipeline", "code_version", "script", "worker", "app_user")) {
            jdbc.execute("DELETE FROM " + table);
        }
        auth.saveUser("alice", "MEMBER", Tokens.sha256("a"), 2);
        auth.saveUser("bob", "MEMBER", Tokens.sha256("b"), 1);
        auth.saveUser("admin", "ADMIN", Tokens.sha256("c"), 4);
        auth.saveWorker("w1", Tokens.sha256("w1"), 4);
        auth.saveWorker("w2", Tokens.sha256("w2"), 4);
        scripts.register("train", "", "[\"python\", \"train.py\", \"--epochs\", \"{epochs}\", \"--mode\", \"{mode}\"]", """
                {"epochs": {"type": "int", "min": 1, "max": 50, "default": 5},
                 "mode": {"type": "enum", "values": ["normal", "oom"], "default": "normal"}}""", "{\"psnr\": \"max\", \"ms\": \"min\"}", "[\"cost\", \"{epochs}\"]", true, 1800);
        alice = auth.findUser(Tokens.sha256("a"));
        bob = auth.findUser(Tokens.sha256("b"));
        admin = auth.findUser(Tokens.sha256("c"));
        w1 = auth.findWorker(Tokens.sha256("w1"));
        w2 = auth.findWorker(Tokens.sha256("w2"));
        script = scripts.listEnabled().get(0).id();
    }

    void quota(Caller user, int maxGpu) {
        jdbc.update("UPDATE app_user SET max_gpu = ? WHERE id = ?", maxGpu, user.id());
    }

    SubmitRequest request(String no, Map<String, Object> params, int gpu, int priority) {
        return new SubmitRequest(no, script, params, gpu, priority);
    }

    Task submit(String no) {
        return submit(alice, no, 1);
    }

    Task submit(Caller user, String no, int gpu) {
        return tasks.submit(user, request(no, Map.of(), gpu, 0));
    }

    void finish(Caller worker, long id, int attempt, int exitCode, String log) {
        workers.finish(worker.id(), new FinishRequest(id, attempt, exitCode, log, null, null, null, null));
    }

    String status(long id) {
        return jdbc.queryForObject("SELECT status FROM task WHERE id = ?", String.class, id);
    }

    int count(String sql, Object... args) {
        return jdbc.queryForObject("SELECT COUNT(*) FROM " + sql, Integer.class, args);
    }

    /**
     * 等消息全部处理完。只等“发出去了”不够：紧接着检查“没有多余的通知”，可能是在处理之前查的，程序有错也会通过。
     * 每个测试结束也要等：任务被下一个测试删掉以后，没处理完的消息会报错、反复重试，把后面的消息堵住。
     */
    @AfterEach
    void messagesHandled() {
        await().atMost(Duration.ofSeconds(10)).until(() -> count("""
                outbox o LEFT JOIN consumed_message c
                  ON c.message_id = o.id AND c.consumer = CASE o.topic WHEN 'task.failed' THEN 'analysis' WHEN 'task.llm' THEN 'llm' ELSE 'notify' END
                WHERE o.sent_at IS NULL
                   OR (c.message_id IS NULL AND o.topic IN ('task.success', 'task.failed', 'task.analyzed', 'task.llm'))""") == 0);
    }

    /** 每个动作一个线程，同时起跑。 */
    static <T> List<T> together(List<Callable<T>> actions) throws Exception {
        CyclicBarrier start = new CyclicBarrier(actions.size());
        try (ExecutorService pool = Executors.newFixedThreadPool(actions.size())) {
            List<Future<T>> futures = new ArrayList<>();
            for (Callable<T> action : actions) {
                futures.add(pool.submit(() -> {
                    start.await();
                    return action.call();
                }));
            }
            List<T> out = new ArrayList<>();
            for (Future<T> f : futures) {
                out.add(f.get());
            }
            return out;
        }
    }

    static <T> List<T> together(int n, Callable<T> action) throws Exception {
        return together(Collections.nCopies(n, action));
    }
}
