package com.jobprep.gputask.label;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import com.jobprep.gputask.auth.AuthConfig;
import com.jobprep.gputask.auth.Caller;
import com.jobprep.gputask.common.ApiException;
import com.jobprep.gputask.label.LabelMapper.Clip;
import com.jobprep.gputask.label.LabelMapper.Job;
import com.jobprep.gputask.label.LabelMapper.JobView;
import com.jobprep.gputask.label.LabelService.ClipDetail;
import com.jobprep.gputask.label.LabelService.JobRequest;
import com.jobprep.gputask.label.LabelService.ReviewRequest;
import com.jobprep.gputask.label.LabelService.SaveRequest;
import com.jobprep.gputask.predict.Predictor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.FileSystemResource;
import org.springframework.core.io.Resource;
import org.springframework.http.CacheControl;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/label")
public class LabelController {

    private final LabelService service;

    private final Predictor predictor;

    /** 数据目录。平台和执行机要能看到同一个目录：同一台机器，或者共享磁盘。 */
    private final Path data;

    public LabelController(LabelService service, Predictor predictor, @Value("${gputask.data-dir}") Path data) {
        this.service = service;
        this.predictor = predictor;
        this.data = data;
    }

    record ClickRequest(int no, int x, int y) {
    }

    @GetMapping("/jobs")
    List<JobView> jobs() {
        return service.list();
    }

    @PostMapping("/jobs")
    Job create(@RequestAttribute(AuthConfig.CALLER) Caller caller, @RequestBody JobRequest req) {
        return service.create(caller, req);
    }

    @PostMapping("/jobs/{id}/cancel")
    void cancel(@RequestAttribute(AuthConfig.CALLER) Caller caller, @PathVariable long id) {
        service.cancel(caller, id);
    }

    /** 领到返回 200，没有可领的返回 204。 */
    @PostMapping("/jobs/{id}/claim")
    ResponseEntity<ClipDetail> claim(@RequestAttribute(AuthConfig.CALLER) Caller caller, @PathVariable long id,
            @RequestParam(defaultValue = "false") boolean review) {
        return opened(service.claim(caller, id, review));
    }

    @GetMapping("/mine")
    ResponseEntity<ClipDetail> mine(@RequestAttribute(AuthConfig.CALLER) Caller caller) {
        return opened(service.mine(caller));
    }

    @PostMapping("/clips/{id}/save")
    Map<String, Integer> save(@RequestAttribute(AuthConfig.CALLER) Caller caller, @PathVariable long id, @RequestBody SaveRequest req) {
        return Map.of("version", service.save(caller, id, req, false));
    }

    @PostMapping("/clips/{id}/submit")
    void submit(@RequestAttribute(AuthConfig.CALLER) Caller caller, @PathVariable long id, @RequestBody SaveRequest req) {
        service.save(caller, id, req, true);
    }

    /** 点一下第 no 张图里的目标，由模型画框。返回的是 CompletableFuture：等显卡的时候不占用 Tomcat 的线程。 */
    @PostMapping("/clips/{id}/predict")
    CompletableFuture<Map<String, int[]>> predict(@RequestAttribute(AuthConfig.CALLER) Caller caller, @PathVariable long id,
            @RequestBody ClickRequest req) {
        Clip clip = service.labeling(caller, id, req.no());
        CompletableFuture<int[]> box = predictor.click(caller.id(), clip.jobId(), req.no(), req.x(), req.y());
        predictor.ahead(clip.jobId(), req.no() + 1, clip.toNo());
        return box.thenApply(b -> Collections.singletonMap("box", b));      // 没有目标时 b 是 null，Map.of 不收 null
    }

    @PostMapping("/clips/{id}/accept")
    void accept(@RequestAttribute(AuthConfig.CALLER) Caller caller, @PathVariable long id, @RequestBody ReviewRequest req) {
        service.accept(caller, id, req.version());
    }

    @PostMapping("/clips/{id}/reject")
    void reject(@RequestAttribute(AuthConfig.CALLER) Caller caller, @PathVariable long id, @RequestBody ReviewRequest req) {
        service.reject(caller, id, req);
    }

    /** 这一段的第 no 张图（整个数据里的编号）。路径只由数字拼成，不会读到别的地方。预标注时已经转成了 JPEG，不会再变。 */
    @GetMapping("/clips/{id}/images/{no}")
    ResponseEntity<Resource> image(@PathVariable long id, @PathVariable int no) {
        Clip clip = service.clip(id);
        Path file = data.resolve("labels/%d/preview/%06d.jpg".formatted(clip.jobId(), no));
        if (no < clip.fromNo() || no >= clip.toNo() || !Files.isRegularFile(file)) {
            throw ApiException.notFound("没有这张图");
        }
        return ResponseEntity.ok().contentType(MediaType.IMAGE_JPEG).cacheControl(CacheControl.maxAge(Duration.ofDays(1)).cachePrivate())
                .body(new FileSystemResource(file));
    }

    /** 打开一段来标时，先把前几张图的特征算好。 */
    private ResponseEntity<ClipDetail> opened(ClipDetail c) {
        if (c == null) {
            return ResponseEntity.noContent().build();
        }
        if (c.clip().status().equals(LabelService.LABELING)) {
            predictor.ahead(c.clip().jobId(), c.clip().fromNo(), c.clip().toNo());
        }
        return ResponseEntity.ok(c);
    }
}
