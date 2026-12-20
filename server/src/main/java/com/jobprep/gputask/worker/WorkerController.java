package com.jobprep.gputask.worker;

import java.util.List;

import com.jobprep.gputask.auth.AuthConfig;
import com.jobprep.gputask.auth.Caller;
import com.jobprep.gputask.common.ApiException;
import com.jobprep.gputask.worker.WorkerService.RenewResult;
import com.jobprep.gputask.worker.WorkerService.RunningTask;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** 给执行机用的接口。 */
@RestController
@RequestMapping("/worker")
public class WorkerController {

    private final WorkerService service;

    private final WorkerMapper workers;

    public WorkerController(WorkerService service, WorkerMapper workers) {
        this.service = service;
        this.workers = workers;
    }

    /** freeCpu：还能接几个不用显卡的任务。 */
    record ClaimRequest(int freeGpu, int freeCpu) {
    }

    record RenewRequest(List<RunningTask> tasks) {
    }

    /** 领到任务返回 200，没有任务返回 204。 */
    @PostMapping("/claim")
    ResponseEntity<WorkerService.ClaimedTask> claim(@RequestAttribute(AuthConfig.CALLER) Caller worker,
            @RequestBody ClaimRequest req) {
        if (req.freeGpu() < 0 || req.freeGpu() > worker.maxGpu()) {
            throw ApiException.badRequest("空闲显卡数不正确，这台机器登记了 " + worker.maxGpu() + " 张");
        }
        workers.touch(worker.id());
        WorkerService.ClaimedTask task = workers.enabled(worker.id()) ? service.claim(worker, req.freeGpu(), req.freeCpu()) : null;
        return task == null ? ResponseEntity.noContent().build() : ResponseEntity.ok(task);
    }

    /** 每 5 秒一次，一次报告这台机器上所有正在跑的任务。 */
    @PostMapping("/renew")
    List<RenewResult> renew(@RequestAttribute(AuthConfig.CALLER) Caller worker, @RequestBody RenewRequest req) {
        return req.tasks().stream().map(t -> service.renew(worker.id(), t)).toList();
    }

    @PostMapping("/finish")
    void finish(@RequestAttribute(AuthConfig.CALLER) Caller worker, @RequestBody WorkerService.FinishRequest req) {
        service.finish(worker.id(), req);
        service.saveSteps(req.taskId(), req.attempt(), req.steps());     // 最后几轮的指标。单独存，存不进去也不影响结果
    }
}
