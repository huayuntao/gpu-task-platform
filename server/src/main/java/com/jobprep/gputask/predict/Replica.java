package com.jobprep.gputask.predict;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse.BodyHandlers;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.jobprep.gputask.common.ApiException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 一份推理服务，和排队等它算的点击。
 *
 * 一次点击分两步：算图片特征（77 毫秒，合批不省时间）、画框（几毫秒，合批省一半）。所以排成两队：
 *   ready    特征已经有了，只差画框 → 攒到一起画
 *   missing  还没有特征 → 一张一张算；几个人点同一张图，只算一次
 *   ahead    还没人点、但很快会看到的图 → 空闲时才算
 *
 * 只有一个线程和推理服务打交道，一次只发一个请求：显卡同时只能算一件事，多发了也是在那边排队，还没法再调整先后。
 * 提交的线程和这个线程共用上面几个集合，都要先拿到 lock。
 */
class Replica implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(Replica.class);

    private static final int FAILURES = 3;

    private static final Duration PAUSE = Duration.ofSeconds(5);

    record Image(long jobId, int no) {
        String key() {
            return jobId + "/" + no;
        }
    }

    record Click(Image image, int x, int y, CompletableFuture<int[]> box) {
    }

    /** 等着算特征的一张图：从什么时候开始等，谁在等。 */
    private record Waiting(long since, List<Click> clicks) {
        Waiting() {
            this(System.nanoTime(), new ArrayList<>());
        }
    }

    final String url;

    private final PredictSettings settings;

    private final ObjectMapper om;

    private final PredictMetrics metrics;

    private final HttpClient http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).connectTimeout(Duration.ofSeconds(1)).build();

    private final ReentrantLock lock = new ReentrantLock();

    private final Condition work = lock.newCondition();

    private final ArrayDeque<Click> ready = new ArrayDeque<>();

    private final LinkedHashMap<Image, Waiting> missing = new LinkedHashMap<>();

    private final LinkedHashSet<Image> ahead = new LinkedHashSet<>();

    /** 估计推理服务里有哪些图的特征。只是估计：它可能重启过，另一份平台也在用它；它回答 miss 时再算一次就行。 */
    private final Map<Image, Boolean> known;

    /** 刚画完一批框，下一次轮到算特征。没有这个的话，画框的一直来，算特征的就永远轮不到。 */
    private boolean justDrew;

    private int failures;

    private long pausedUntil = System.nanoTime();

    private volatile boolean closed;

    private final Thread thread;

    Replica(String url, PredictSettings settings, ObjectMapper om, PredictMetrics metrics) {
        this.url = url;
        this.metrics = metrics;
        this.settings = settings;
        this.om = om;
        this.known = new LinkedHashMap<>(16, 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<Image, Boolean> eldest) {
                return size() > settings.cache();
            }
        };
        this.thread = new Thread(this::run, "predict-" + url);
        this.thread.setDaemon(true);
        this.thread.start();
    }

    // ---------- 提交，在处理请求的线程里 ----------

    /** 马上返回，框算好以后放进 future。排不下、或者推理服务不可用，直接抛出异常。 */
    CompletableFuture<int[]> submit(Image image, int x, int y) {
        Click click = new Click(image, x, y, new CompletableFuture<>());
        lock.lock();
        try {
            if (paused()) {
                throw unavailable();
            }
            if (known.containsKey(image)) {
                if (ready.size() >= settings.maxClicks()) {
                    throw busy();
                }
                ready.add(click);
            }
            else {
                if (!missing.containsKey(image) && missing.size() >= settings.maxImages()) {
                    throw busy();
                }
                missing.computeIfAbsent(image, i -> new Waiting()).clicks().add(click);
                ahead.remove(image);
            }
            work.signal();
        }
        finally {
            lock.unlock();
        }
        return click.box();
    }

    /** 很快会看到的图。只留最近的一些：以前的多半已经翻过去了。 */
    void ahead(Image image) {
        lock.lock();
        try {
            if (paused() || known.containsKey(image) || missing.containsKey(image) || !ahead.add(image)) {
                return;
            }
            if (ahead.size() > settings.maxImages() * 4) {
                ahead.remove(ahead.iterator().next());
            }
            work.signal();
        }
        finally {
            lock.unlock();
        }
    }

    // ---------- 处理，在自己的线程里 ----------

    private void run() {
        while (!closed) {
            try {
                next().run();
            }
            catch (InterruptedException e) {
                return;
            }
            catch (RuntimeException e) {
                log.error("预标注的处理线程出错，继续处理下一个", e);
            }
        }
    }

    /** 下一件该做的事，没有就等着。 */
    private Runnable next() throws InterruptedException {
        lock.lockInterruptibly();
        try {
            while (true) {
                ready.removeIf(c -> c.box().isDone());              // 等的人已经超时了，不用再算
                missing.values().forEach(w -> w.clicks().removeIf(c -> c.box().isDone()));
                missing.values().removeIf(w -> w.clicks().isEmpty());
                if (!ready.isEmpty() && (missing.isEmpty() || !justDrew)) {
                    List<Click> batch = new ArrayList<>();
                    while (batch.size() < settings.maxBatch() && !ready.isEmpty()) {
                        batch.add(ready.poll());
                    }
                    justDrew = true;
                    return () -> draw(batch);
                }
                justDrew = false;
                if (!missing.isEmpty()) {
                    var first = missing.entrySet().iterator().next();
                    Image image = first.getKey();
                    metrics.waited(System.nanoTime() - first.getValue().since());
                    return () -> encode(image);
                }
                if (!ahead.isEmpty() && !paused()) {
                    Image image = ahead.iterator().next();
                    ahead.remove(image);
                    return () -> encode(image);
                }
                work.await();
            }
        }
        finally {
            lock.unlock();
        }
    }

    private void encode(Image image) {
        JsonNode answer = call("/encode", om.createObjectNode().set("images", om.createArrayNode().add(image.key())));
        lock.lock();
        try {
            Waiting waiting = missing.remove(image);                // 算的期间又点了的，也在里面
            if (answer != null) {
                known.put(image, true);
            }
            if (waiting != null) {
                if (answer != null) {
                    ready.addAll(waiting.clicks());
                }
                else {
                    waiting.clicks().forEach(c -> c.box().completeExceptionally(unavailable()));
                }
            }
        }
        finally {
            lock.unlock();
        }
    }

    private void draw(List<Click> batch) {
        ArrayNode items = om.createArrayNode();
        batch.forEach(c -> items.addArray().add(c.image().key()).add(c.x()).add(c.y()));
        metrics.batch(batch.size());
        JsonNode answer = call("/decode", om.createObjectNode().set("items", items));
        for (int i = 0; i < batch.size(); i++) {
            Click c = batch.get(i);
            JsonNode box = answer == null ? null : answer.path("boxes").path(i);
            if (box == null) {
                c.box().completeExceptionally(unavailable());
            }
            else if (box.isTextual()) {
                again(c);
            }
            else {
                c.box().complete(box.isArray() ? om.convertValue(box, int[].class) : null);
            }
        }
    }

    /** 特征已经被扔掉了，或者推理服务重启过，重新算。 */
    private void again(Click c) {
        lock.lock();
        try {
            known.remove(c.image());
            missing.computeIfAbsent(c.image(), i -> new Waiting()).clicks().add(c);
        }
        finally {
            lock.unlock();
        }
    }

    /**
     * 失败返回 null。连续失败 3 次就停 5 秒：这段时间的点击马上失败，页面提示手动改，不用每个都等到超时。
     * 5 秒后放一个过去试试，成功就恢复，失败就再停 5 秒。
     */
    private JsonNode call(String path, JsonNode body) {
        long begin = System.nanoTime();
        try {
            HttpRequest req = HttpRequest.newBuilder(URI.create(url + path)).timeout(Duration.ofMillis(settings.timeoutMs()))
                    .header("Content-Type", "application/json").POST(BodyPublishers.ofString(body.toString())).build();
            var res = http.send(req, BodyHandlers.ofString());
            if (res.statusCode() != 200) {
                throw new IOException(res.statusCode() + " " + res.body());
            }
            JsonNode answer = om.readTree(res.body());
            failures = 0;
            metrics.called(path, System.nanoTime() - begin);
            return answer;
        }
        catch (IOException e) {
            failures++;
            log.warn("推理服务 {} 第 {} 次失败：{}", url, failures, e.toString());
            if (failures >= FAILURES) {
                pause();
            }
            return null;
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        }
    }

    /** 能不能用。平台自己开的那几份，加载模型要十几秒，能回答了才开始用。 */
    static boolean healthy(HttpClient http, String url) {
        try {
            var req = HttpRequest.newBuilder(URI.create(url + "/health")).timeout(Duration.ofMillis(500)).build();
            return http.send(req, BodyHandlers.discarding()).statusCode() == 200;
        }
        catch (IOException e) {
            return false;
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    int waitingImages() {
        lock.lock();
        try {
            return missing.size();
        }
        finally {
            lock.unlock();
        }
    }

    private void pause() {
        lock.lock();
        try {
            pausedUntil = System.nanoTime() + PAUSE.toNanos();
            missing.values().forEach(w -> w.clicks().forEach(c -> c.box().completeExceptionally(unavailable())));
            ready.forEach(c -> c.box().completeExceptionally(unavailable()));
            missing.clear();
            ready.clear();
            ahead.clear();
            known.clear();          // 多半是重启了，特征都没了
        }
        finally {
            lock.unlock();
        }
    }

    private boolean paused() {
        return System.nanoTime() - pausedUntil < 0;
    }

    private ApiException busy() {
        metrics.refused.increment();
        return ApiException.tooMany("模型正忙，过一两秒再点");
    }

    static ApiException unavailable() {
        return ApiException.unavailable("模型暂时不可用，可以先手动改框");
    }

    /** 不再用这一份了，还在排队的马上失败，页面可以重试。 */
    @Override
    public void close() {
        closed = true;
        thread.interrupt();
        pause();
    }
}
