package com.jobprep.gputask.pipeline;

import java.util.List;

import com.fasterxml.jackson.databind.JsonNode;
import com.jobprep.gputask.auth.AuthConfig;
import com.jobprep.gputask.auth.Caller;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api")
public class PipelineController {

    private final PipelineService service;

    private final DatasetMapper datasets;

    public PipelineController(PipelineService service, DatasetMapper datasets) {
        this.service = service;
        this.datasets = datasets;
    }

    @GetMapping("/pipelines")
    List<PipelineService.Form> pipelines() {
        return service.forms();
    }

    /** 数据版本大家都能看、都能用来训练。 */
    @GetMapping("/datasets")
    List<DatasetMapper.Dataset> datasets() {
        return datasets.list();
    }

    @PostMapping("/runs")
    PipelineMapper.Run start(@RequestAttribute(AuthConfig.CALLER) Caller caller, @RequestBody PipelineService.StartRequest req) {
        return service.start(caller, req);
    }

    @GetMapping("/runs")
    List<PipelineMapper.Run> list(@RequestAttribute(AuthConfig.CALLER) Caller caller) {
        return service.list(caller);
    }

    @GetMapping("/runs/{id}")
    PipelineService.RunDetail detail(@RequestAttribute(AuthConfig.CALLER) Caller caller, @PathVariable long id) {
        return service.detail(caller, id);
    }

    @GetMapping("/runs/{id}/steps/{step}/report")
    JsonNode report(@RequestAttribute(AuthConfig.CALLER) Caller caller, @PathVariable long id, @PathVariable int step) {
        return service.report(caller, id, step);
    }

    @PostMapping("/runs/{id}/confirm")
    void confirm(@RequestAttribute(AuthConfig.CALLER) Caller caller, @PathVariable long id,
            @RequestBody PipelineService.ConfirmRequest req) {
        service.confirm(caller, id, req);
    }

    @PostMapping("/runs/{id}/cancel")
    void cancel(@RequestAttribute(AuthConfig.CALLER) Caller caller, @PathVariable long id) {
        service.cancel(caller, id);
    }
}
