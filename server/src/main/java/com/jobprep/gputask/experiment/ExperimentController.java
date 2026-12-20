package com.jobprep.gputask.experiment;

import com.jobprep.gputask.auth.AuthConfig;
import com.jobprep.gputask.auth.Caller;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/experiments")
public class ExperimentController {

    private final ExperimentService service;

    public ExperimentController(ExperimentService service) {
        this.service = service;
    }

    @GetMapping("/{taskId}")
    ExperimentService.Trace trace(@RequestAttribute(AuthConfig.CALLER) Caller caller, @PathVariable long taskId) {
        return service.trace(caller, taskId);
    }

    @GetMapping("/compare")
    ExperimentService.Comparison compare(@RequestAttribute(AuthConfig.CALLER) Caller caller, @RequestParam long a,
            @RequestParam long b) {
        return service.compare(caller, a, b);
    }
}
