package com.jobprep.gputask.batch;

import java.util.List;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.jobprep.gputask.auth.AuthConfig;
import com.jobprep.gputask.auth.Caller;
import com.jobprep.gputask.search.SearchService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/batches")
public class BatchController {

    private final BatchService batches;

    private final SearchService searches;

    public BatchController(BatchService batches, SearchService searches) {
        this.batches = batches;
        this.searches = searches;
    }

    @PostMapping("/search")
    Batch search(@RequestAttribute(AuthConfig.CALLER) Caller caller, @RequestBody SearchService.SubmitRequest req)
            throws JsonProcessingException {
        return searches.submit(caller, req);
    }

    @PostMapping
    Batch submit(@RequestAttribute(AuthConfig.CALLER) Caller caller, @RequestBody BatchService.SubmitRequest req) {
        return batches.submit(caller, req);
    }

    @GetMapping
    List<Batch> list(@RequestAttribute(AuthConfig.CALLER) Caller caller) {
        return batches.list(caller);
    }

    @GetMapping("/{id}")
    BatchService.BatchDetail detail(@RequestAttribute(AuthConfig.CALLER) Caller caller, @PathVariable long id) {
        return batches.detail(caller, id);
    }

    @PostMapping("/{id}/cancel")
    void cancel(@RequestAttribute(AuthConfig.CALLER) Caller caller, @PathVariable long id) {
        batches.cancel(caller, id);
    }

    @PostMapping("/{id}/retry-failed")
    void retryFailed(@RequestAttribute(AuthConfig.CALLER) Caller caller, @PathVariable long id) {
        batches.retryFailed(caller, id);
    }
}
