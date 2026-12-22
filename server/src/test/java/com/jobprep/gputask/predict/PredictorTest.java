package com.jobprep.gputask.predict;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.stream.IntStream;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.jobprep.gputask.common.ApiException;
import com.jobprep.gputask.predict.Replica.Image;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;

/** 点一下画框：排队、合批、去重、超时、熔断。推理服务是假的，每一步多慢由测试决定。 */
class PredictorTest {

    final FakeModel model = new FakeModel();

    final PredictMetrics metrics = new PredictMetrics(new SimpleMeterRegistry());

    final List<AutoCloseable> opened = new ArrayList<>(List.of(model));

    @AfterEach
    void close() throws Exception {
        for (AutoCloseable c : opened.reversed()) {
            c.close();
        }
    }

    /** 默认：一次最多画 4 个，最多 3 张图、6 个点击排队，每人 2 个。 */
    Predictor predictor(int timeoutMs, int ahead) {
        Predictor p = new Predictor(new PredictSettings(List.of(model.url()), timeoutMs, 4, 3, 6, 2, 100, ahead, 0, 0), new ObjectMapper(), metrics);
        opened.add(p::close);
        return p;
    }

    static HttpStatus refused(CompletableFuture<int[]> box) {
        try {
            box.join();
            return HttpStatus.OK;
        }
        catch (java.util.concurrent.CompletionException e) {
            return ((ApiException) e.getCause()).status();
        }
    }

    static HttpStatus refused(java.util.concurrent.Callable<CompletableFuture<int[]>> click) {
        try {
            click.call();
            return HttpStatus.OK;
        }
        catch (ApiException e) {
            return e.status();
        }
        catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    @Test
    void peopleClickingTheSameImageComputeItsFeaturesOnce() {
        model.encodeMs = 200;
        Predictor p = predictor(3000, 0);
        List<CompletableFuture<int[]>> boxes = IntStream.range(1, 7).mapToObj(u -> p.click(u, 7, 3, u, 5)).toList();
        for (int u = 1; u < 7; u++) {
            assertThat(boxes.get(u - 1).join()).containsExactly(u, 5, u + 1, 6);     // 每个人拿到的是自己点的那个
        }
        assertThat(model.encoded).containsExactly("7/3");
        assertThat(model.batches).containsExactly(4, 2);                            // 攒在一起画，一次最多 4 个
        assertThat(p.click(1, 7, 3, 0, 5).join()).isNull();                          // 没有目标
        assertThat(model.encoded).hasSize(1);                                        // 特征还在，不用再算
    }

    @Test
    void tooManyWaitingIsRefusedAtOnce() {
        model.encodeMs = 300;
        Predictor p = predictor(3000, 0);
        List<CompletableFuture<int[]>> first = IntStream.range(0, 3).mapToObj(i -> p.click(i, 1, i, 5, 5)).toList();
        assertThat(refused(() -> p.click(9, 1, 8, 5, 5))).isEqualTo(HttpStatus.TOO_MANY_REQUESTS);          // 第 4 张图排不下
        CompletableFuture<int[]> same = p.click(9, 1, 2, 5, 5);                      // 同一张图不多占位置
        assertThat(refused(() -> p.click(0, 1, 1, 5, 5))).isEqualTo(HttpStatus.OK);
        assertThat(refused(() -> p.click(0, 1, 2, 5, 5))).isEqualTo(HttpStatus.TOO_MANY_REQUESTS);          // 一个人同时第 3 个
        assertThat(metrics.refused.count()).isEqualTo(1);                            // 他点太快不算忙不过来，不会因此多开一份
        first.forEach(CompletableFuture::join);
        same.join();
        await().atMost(Duration.ofSeconds(2)).until(() -> refused(() -> p.click(0, 1, 1, 5, 5)) == HttpStatus.OK);      // 算完了就能再点
    }

    @Test
    void refusedClicksDoNotUseUpThePersonsQuota() {
        model.encodeMs = 300;
        Predictor p = predictor(3000, 0);
        List<CompletableFuture<int[]>> first = IntStream.range(0, 3).mapToObj(i -> p.click(i, 1, i, 5, 5)).toList();
        for (int i = 0; i < 5; i++) {
            assertThat(refused(() -> p.click(9, 1, 8, 5, 5))).isEqualTo(HttpStatus.TOO_MANY_REQUESTS);
        }
        first.forEach(CompletableFuture::join);
        assertThat(p.click(9, 1, 8, 5, 5).join()).containsExactly(5, 5, 6, 6);
    }

    @Test
    void clicksNobodyWaitsForAreNotComputed() {
        model.encodeMs = 400;
        Predictor p = predictor(600, 0);
        List<CompletableFuture<int[]>> boxes = IntStream.range(0, 3).mapToObj(i -> p.click(i, 1, i, 5, 5)).toList();
        assertThat(boxes.get(0).join()).isNotNull();
        assertThat(refused(boxes.get(2))).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);        // 等了 600 毫秒还没轮到
        model.encodeMs = 0;
        assertThat(p.click(5, 1, 9, 5, 5).join()).isNotNull();
        assertThat(model.encoded).contains("1/0", "1/9").doesNotContain("1/2");             // 第 3 张没有再算
    }

    @Test
    void drawingDoesNotStarveImagesWaitingForFeatures() {
        Predictor p = predictor(3000, 0);
        p.click(1, 1, 0, 5, 5).join();
        model.calls.clear();
        model.batches.clear();
        model.decodeMs = 50;
        List<CompletableFuture<int[]>> boxes = new ArrayList<>();
        for (int u = 1; u <= 3; u++) {
            boxes.add(p.click(u, 1, 0, 5, 5));
            boxes.add(p.click(u, 1, 0, 6, 6));
        }
        CompletableFuture<int[]> other = p.click(8, 1, 1, 5, 5);
        boxes.forEach(CompletableFuture::join);
        other.join();
        int drawnBefore = model.batches.subList(0, model.calls.indexOf("encode")).stream().mapToInt(n -> n).sum();
        assertThat(drawnBefore).isBetween(1, 4);                                     // 画完一批就轮到算特征，不用等 6 个都画完
    }

    @Test
    void nextImagesAreComputedOnlyWhenNobodyIsWaiting() {
        model.encodeMs = 100;
        Predictor p = predictor(3000, 3);
        CompletableFuture<int[]> now = p.click(1, 1, 0, 5, 5);
        p.ahead(1, 1, 3);                                                            // 这一段只到第 2 张
        CompletableFuture<int[]> other = p.click(2, 1, 9, 5, 5);
        now.join();
        other.join();
        assertThat(model.encoded).startsWith("1/0", "1/9");                          // 有人等的先算
        await().atMost(Duration.ofSeconds(2)).until(() -> model.encoded.size() == 4);
        assertThat(model.encoded).containsExactly("1/0", "1/9", "1/1", "1/2");
        assertThat(p.click(1, 1, 2, 5, 5).join()).isNotNull();
        assertThat(model.encoded).hasSize(4);                                        // 提前算过，点的时候只用画框
    }

    @Test
    void lostFeaturesAreComputedAgain() {
        Predictor p = predictor(3000, 0);
        p.click(1, 1, 0, 5, 5).join();
        model.features.clear();                                                      // 推理服务重启过
        assertThat(p.click(1, 1, 0, 6, 6).join()).containsExactly(6, 6, 7, 7);
        assertThat(model.encoded).containsExactly("1/0", "1/0");
    }

    @Test
    void brokenModelFailsFastThenRecovers() {
        model.broken = true;
        Predictor p = predictor(3000, 0);
        for (int i = 0; i < 3; i++) {
            assertThat(refused(p.click(1, 1, 0, 5, 5))).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        }
        int before = model.calls.size();
        await().atMost(Duration.ofSeconds(1)).until(() -> refused(() -> p.click(1, 1, 0, 5, 5)) == HttpStatus.SERVICE_UNAVAILABLE);
        assertThat(model.calls).hasSize(before);                                     // 停用期间不再去问
        model.broken = false;
        await().atMost(Duration.ofSeconds(8)).pollInterval(Duration.ofMillis(200)).until(() -> refused(() -> p.click(1, 1, 0, 5, 5)) == HttpStatus.OK);
        assertThat(p.click(1, 1, 0, 5, 5).join()).isNotNull();
    }

    @Test
    void withoutAModelPeopleAreToldToDrawByHand() {
        Predictor p = new Predictor(new PredictSettings(List.of(), 3000, 4, 3, 6, 2, 100, 3, 0, 0), new ObjectMapper(), metrics);
        assertThatThrownBy(() -> p.click(1, 1, 0, 5, 5)).hasMessageContaining("手动改框");
        p.use(List.of(model.url()));                                                 // 开好了，马上能用
        assertThat(p.click(1, 1, 0, 5, 5).join()).isNotNull();
        model.encodeMs = 300;
        CompletableFuture<int[]> waiting = p.click(1, 1, 1, 5, 5);
        p.use(List.of());                                                            // 退掉时还在等的，马上告诉他
        assertThat(refused(waiting)).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        p.ahead(1, 0, 5);
    }

    @Test
    void addingAReplicaMovesOnlyItsShareOfImages() {
        List<String> four = List.of("http://127.0.0.1:8090", "http://127.0.0.1:8091", "http://127.0.0.1:8092", "http://127.0.0.1:8093");
        int moved = 0;
        Map<String, Integer> load = new HashMap<>();
        for (long job = 1; job <= 10; job++) {
            for (int no = 0; no < 1000; no++) {
                Image image = new Image(job, no);
                String before = Predictor.choose(four.subList(0, 3), u -> u, image);
                String after = Predictor.choose(four, u -> u, image);
                load.merge(after, 1, Integer::sum);
                if (!before.equals(after)) {
                    moved++;
                    assertThat(after).isEqualTo(four.get(3));                        // 换地方的，都是换到新加的那一份
                }
            }
        }
        assertThat(moved).isBetween(2300, 2700);                                     // 理想是四分之一；用取余会动四分之三
        assertThat(load.values()).allSatisfy(n -> assertThat(n).isBetween(2300, 2700));
    }
}
