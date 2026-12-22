package com.jobprep.gputask.predict;

import java.net.http.HttpClient;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import com.jobprep.gputask.auth.AuthMapper;
import com.jobprep.gputask.auth.Tokens;
import com.jobprep.gputask.common.JobLock;
import com.jobprep.gputask.predict.ReplicaMapper.Slot;
import com.jobprep.gputask.script.Script;
import com.jobprep.gputask.script.ScriptMapper;
import com.jobprep.gputask.task.TaskMapper;
import com.jobprep.gputask.task.TaskService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * 按忙闲决定开几份推理服务。每一份都是平台上的一个普通任务，和训练用同一套排队、续租、收卡：
 * 没人标的时候一份也不开，卡都给训练；有人开始标就开一份，优先级最高，卡被借走了就收回来；忙了再加，闲了退掉。
 *
 * 加要快、减要慢：每次算出“现在要几份”，记下来保留 5 分钟，按这 5 分钟里最大的来（和 K8s 自动扩容的做法一样）。
 * 否则负载一上一下，就会反复加载模型，还反复打断训练。
 */
@Component
public class Autoscaler {

    private static final Logger log = LoggerFactory.getLogger(Autoscaler.class);

    static final String NAME = "推理服务";

    private static final Duration KEEP = Duration.ofMinutes(5);

    /** 平均排队超过这么久就加一份。排队最多约 0.7 秒，到一大半就该加了。 */
    static final double BUSY_MS = 400;

    /** 平均排队低于这么久，说明显卡大半时间闲着，少一份也应付得来。 */
    static final double IDLE_MS = 20;

    private final PredictSettings settings;

    private final Predictor predictor;

    private final PredictMetrics metrics;

    private final ReplicaMapper replicas;

    private final TaskMapper tasks;

    private final ScriptMapper scripts;

    private final AuthMapper auth;

    private final StringRedisTemplate redis;

    private final JobLock lock;

    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofMillis(500)).build();

    private long waits;

    private double waitMs;

    private double refused;

    public Autoscaler(PredictSettings settings, Predictor predictor, PredictMetrics metrics, ReplicaMapper replicas, TaskMapper tasks,
            ScriptMapper scripts, AuthMapper auth, StringRedisTemplate redis, JobLock lock) {
        this.settings = settings;
        this.predictor = predictor;
        this.metrics = metrics;
        this.replicas = replicas;
        this.tasks = tasks;
        this.scripts = scripts;
        this.auth = auth;
        this.redis = redis;
        this.lock = lock;
    }

    /** 哪几份现在能用。每份平台都要知道，所以各查各的。 */
    @Scheduled(fixedDelayString = "${gputask.predict.refresh-ms:1000}")
    public void refresh() {
        Script script = script();
        if (script == null) {
            return;
        }
        try {
            List<String> using = predictor.using();
            predictor.use(replicas.slots(script.id()).stream().filter(s -> s.active() && s.status().equals("RUNNING"))
                    .map(s -> "http://127.0.0.1:" + s.port())
                    .filter(url -> using.contains(url) || Replica.healthy(http, url)).toList());
        }
        catch (RuntimeException e) {
            log.warn("查询推理服务失败，先用原来的：{}", e.toString());
        }
    }

    /** 每份平台都算一次自己觉得要几份，再由其中一份去加减。 */
    @Scheduled(fixedDelayString = "${gputask.predict.scale-interval-ms:5000}")
    public void tick() {
        Script script = script();
        if (script == null) {
            return;
        }
        try {
            remember(want(replicas.labeling(), recentWaitMs(), recentRefused(), predictor.using().size(), settings.maxReplicas()));
            String token = lock.tryLock("autoscale", Duration.ofSeconds(30), null);
            if (token != null) {
                try {
                    scale(script.id(), wanted());
                }
                finally {
                    lock.unlock("autoscale", token);
                }
            }
        }
        catch (RuntimeException e) {        // Redis 连不上时不加也不减，保持原样
            log.warn("推理服务加减失败，下次再试：{}", e.toString());
        }
    }

    /** 现在要几份。labeling：有人正在标；ready：现在能用几份。 */
    static int want(boolean labeling, double waitMs, double refused, int ready, int max) {
        if (refused > 0 || waitMs > BUSY_MS) {
            return Math.min(ready + 1, max);
        }
        return Math.max(labeling ? 1 : 0, waitMs > IDLE_MS ? ready : 0);
    }

    /** 每个数一个键，5 分钟后自己消失。不存成一个数，是因为“5 分钟内最大的”没法从一个数里算出来。 */
    private void remember(int want) {
        if (want > 0) {
            redis.opsForValue().set(key(want), "1", KEEP);
        }
    }

    private int wanted() {
        return IntStream.rangeClosed(1, settings.maxReplicas()).filter(n -> Boolean.TRUE.equals(redis.hasKey(key(n)))).max().orElse(0);
    }

    static String key(int n) {
        return "gputask:replicas:" + n;
    }

    /**
     * 两份平台万一同时在加也没关系：提交编号里是“这个端口上次的任务编号”，两边算出来一样，唯一索引只让一个插进去。
     */
    public void scale(long scriptId, int want) {
        List<Slot> slots = replicas.slots(scriptId);
        long active = slots.stream().filter(Slot::active).count();
        for (int port = settings.firstPort(); port < settings.firstPort() + settings.maxReplicas() && active < want; port++) {
            int p = port;
            Slot last = slots.stream().filter(s -> s.port() == p).findFirst().orElse(null);
            if (last != null && (last.active() || last.failed() || last.status().equals("RUNNING"))) {
                continue;           // 在用；或者刚失败过，一分钟内不再试，免得一直失败一直开；或者正在停，端口还没让出来
            }
            submit(scriptId, port, last == null ? 0 : last.taskId());
            active++;
        }
        List<Slot> using = slots.stream().filter(Slot::active).toList();
        for (int i = using.size() - 1; i >= want; i--) {            // 从最晚开的开始退
            long id = using.get(i).taskId();
            if (tasks.cancelWaiting(id) == 1 || tasks.requestCancel(id) == 1) {
                log.info("推理服务减一份：任务 {}", id);
            }
        }
    }

    private void submit(long scriptId, int port, long last) {
        try {
            tasks.insert(owner(), "port-" + port + "-after-" + last, scriptId, "{\"port\": " + port + "}", 1, TaskService.MAX_PRIORITY);
            log.info("推理服务加一份：端口 {}", port);
        }
        catch (DuplicateKeyException e) {
            log.info("端口 {} 的推理服务，别的平台已经提交了", port);
        }
    }

    /** 推理服务记在一个专门的账号上，限额就是最多几份，所以它占的卡都在限额内，不会被收回。没人用这个账号登录。 */
    private long owner() {
        Long id = replicas.userId(NAME);
        if (id == null) {
            auth.saveUser(NAME, "MEMBER", Tokens.sha256(UUID.randomUUID().toString()), settings.maxReplicas());
            id = replicas.userId(NAME);
        }
        return id;
    }

    private Script script() {
        return settings.maxReplicas() == 0 ? null : scripts.findByName(NAME);
    }

    /** 从上次到现在，平均排队多久。 */
    private double recentWaitMs() {
        long count = metrics.wait.count();
        double total = metrics.wait.totalTime(TimeUnit.MILLISECONDS);
        double average = count == waits ? 0 : (total - waitMs) / (count - waits);
        waits = count;
        waitMs = total;
        return average;
    }

    private double recentRefused() {
        double now = metrics.refused.count();
        double recent = now - refused;
        refused = now;
        return recent;
    }
}
