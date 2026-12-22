package com.jobprep.gputask.predict;

import java.time.Duration;
import java.util.concurrent.CompletionException;
import java.util.function.Supplier;

import com.jobprep.gputask.common.ApiException;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

/**
 * 预标注服务的指标。看“慢在哪”：总时间长、排队也长，是忙不过来；总时间长、排队短，是模型那边慢。
 * 加减推理服务也看这里的排队时间和拒绝次数，见 {@link Autoscaler}。
 */
@Component
public class PredictMetrics {

    private final MeterRegistry registry;

    /** 一张图等了多久才开始算特征。只看这一步：它占了大部分显卡时间，画框很快。 */
    final Timer wait;

    /** 排队满了才算。一个人连点太快被拒绝的不算：那不是忙不过来，不该为他多开一份。 */
    final Counter refused;

    private final DistributionSummary batch;

    public PredictMetrics(MeterRegistry registry) {
        this.registry = registry;
        this.wait = Timer.builder("predict.wait").description("图片排队等着算特征的时间").register(registry);
        this.refused = Counter.builder("predict.refused").description("排不下、直接拒绝的点击").register(registry);
        this.batch = DistributionSummary.builder("predict.batch").description("一次一起画几个框").register(registry);
    }

    public void waited(long nanos) {
        wait.record(Duration.ofNanos(nanos));
    }

    void batch(int size) {
        batch.record(size);
    }

    /** 推理服务算一次用了多久。step 是 encode 算特征，或者 decode 画框。 */
    void called(String path, long nanos) {
        registry.timer("predict.model", "step", path.substring(1)).record(Duration.ofNanos(nanos));
    }

    /** 一次点击从收到到有结果。result：ok、忙（429）、不可用或超时（503）、别的。 */
    void answered(Throwable error, long nanos) {
        Throwable e = error instanceof CompletionException && error.getCause() != null ? error.getCause() : error;
        String result = e == null ? "ok" : e instanceof ApiException a ? String.valueOf(a.status().value()) : "error";
        registry.timer("predict.click", "result", result).record(Duration.ofNanos(nanos));
    }

    void waitingImages(Supplier<Number> count) {
        Gauge.builder("predict.waiting.images", count).description("现在有几张图在排队").register(registry);
    }
}
