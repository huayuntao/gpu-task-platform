package com.jobprep.gputask.predict;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.jobprep.gputask.common.ApiException;
import com.jobprep.gputask.predict.Replica.Image;
import jakarta.annotation.PreDestroy;
import org.springframework.stereotype.Component;

/** 标注时点一下目标，由模型画框。选一份推理服务，限制每个人同时点几下，等太久就放弃。排队和合批在 {@link Replica}。 */
@Component
public class Predictor {

    private final PredictSettings settings;

    private final ObjectMapper om;

    private final PredictMetrics metrics;

    /** 每次换成一个新的列表，不在原来的上面改：选的时候不用加锁。 */
    private volatile List<Replica> replicas = List.of();

    /** 每个人有几个点击还没算完。算完就减，减到 0 就删掉，所以不会越积越多。 */
    private final ConcurrentHashMap<Long, Integer> inFlight = new ConcurrentHashMap<>();

    public Predictor(PredictSettings settings, ObjectMapper om, PredictMetrics metrics) {
        this.settings = settings;
        this.om = om;
        this.metrics = metrics;
        metrics.waitingImages(() -> replicas.stream().mapToInt(Replica::waitingImages).sum());
        use(settings.urls());
    }

    /** 换成这几份推理服务。已经在用的留着，不在里面的停掉。 */
    public synchronized void use(List<String> urls) {
        List<Replica> old = replicas;
        List<Replica> now = new ArrayList<>(old.stream().filter(r -> urls.contains(r.url)).toList());
        List<String> have = now.stream().map(r -> r.url).toList();
        urls.stream().filter(u -> !have.contains(u)).forEach(u -> now.add(new Replica(u, settings, om, metrics)));
        replicas = List.copyOf(now);
        old.stream().filter(r -> !now.contains(r)).forEach(Replica::close);       // 先换掉列表再停，不会再有新的点击进去
    }

    public List<String> using() {
        return replicas.stream().map(r -> r.url).toList();
    }

    /** 不占用处理请求的线程：马上返回，框算好以后再回答页面。没有找到目标时，结果是 null。 */
    public CompletableFuture<int[]> click(long userId, long jobId, int no, int x, int y) {
        long begin = System.nanoTime();
        try {
            return send(userId, new Image(jobId, no), x, y).whenComplete((b, e) -> metrics.answered(e, System.nanoTime() - begin));
        }
        catch (ApiException e) {
            metrics.answered(e, System.nanoTime() - begin);
            throw e;
        }
    }

    private CompletableFuture<int[]> send(long userId, Image image, int x, int y) {
        Replica replica = choose(image);
        if (inFlight.merge(userId, 1, Integer::sum) > settings.perUser()) {
            finished(userId);
            throw ApiException.tooMany("上一次点击还没算完");
        }
        CompletableFuture<int[]> box;
        try {
            box = replica.submit(image, x, y);
        }
        catch (RuntimeException e) {
            finished(userId);
            throw e;
        }
        return box.orTimeout(settings.timeoutMs(), TimeUnit.MILLISECONDS).whenComplete((b, e) -> finished(userId)).exceptionally(e -> {
            Throwable cause = e instanceof CompletionException && e.getCause() != null ? e.getCause() : e;
            throw cause instanceof TimeoutException ? ApiException.unavailable("模型太忙，这次没有算完，可以再点一次") : new CompletionException(cause);
        });
    }

    /** 标注员看到了第 no 张，后面几张先算好特征。超出这一段的不用算。 */
    public void ahead(long jobId, int no, int toNo) {
        List<Replica> now = replicas;
        for (int i = no; i < Math.min(toNo, no + settings.ahead()) && !now.isEmpty(); i++) {
            Image image = new Image(jobId, i);
            choose(now, r -> r.url, image).ahead(image);
        }
    }

    private void finished(long userId) {
        inFlight.computeIfPresent(userId, (u, n) -> n == 1 ? null : n - 1);
    }

    /**
     * 同一张图固定去同一份，它的特征缓存才用得上。
     * 给每一份算一个分数，选最高的：加一份或少一份时，只有该归它的那些图换地方，其他图的缓存还能用。
     * 直接用“编号 % 份数”的话，份数一变，几乎所有图都要重新算。
     */
    static <T> T choose(List<T> replicas, Function<T, String> url, Image image) {
        return replicas.stream().max(Comparator.comparingInt(r -> mix(mix(url.apply(r).hashCode()) ^ image.hashCode())))
                .orElseThrow(() -> ApiException.unavailable("模型服务没有开，或者正在启动，可以先手动改框"));
    }

    private Replica choose(Image image) {
        return choose(replicas, r -> r.url, image);
    }

    /** 把相近的数打散。 */
    static int mix(int h) {
        h = (h ^ (h >>> 16)) * 0x85ebca6b;
        h = (h ^ (h >>> 13)) * 0xc2b2ae35;
        return h ^ (h >>> 16);
    }

    @PreDestroy
    void close() {
        use(List.of());
    }
}
