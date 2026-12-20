package com.jobprep.gputask.search;

import java.util.Map;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.jobprep.gputask.auth.Caller;
import com.jobprep.gputask.batch.Batch;
import com.jobprep.gputask.batch.BatchService;
import com.jobprep.gputask.common.ApiException;
import com.jobprep.gputask.script.Script;
import com.jobprep.gputask.script.ScriptParams;
import com.jobprep.gputask.task.TaskService;
import org.springframework.stereotype.Service;

/** 提交一次自动搜索。查看、取消、排名都和普通批次共用。 */
@Service
public class SearchService {

    private static final int MAX_TRIALS = 100;

    private final SearchMapper searches;

    private final BatchService batches;

    private final TaskService tasks;

    private final ScriptParams scriptParams;

    private final ObjectMapper om;

    public SearchService(SearchMapper searches, BatchService batches, TaskService tasks, ScriptParams scriptParams,
            ObjectMapper om) {
        this.searches = searches;
        this.batches = batches;
        this.tasks = tasks;
        this.scriptParams = scriptParams;
        this.om = om;
    }

    /** params 是基准参数，space 是要搜索的参数和范围，其余见 {@link SearchConfig}。 */
    public record SubmitRequest(String submitNo, long scriptId, Map<String, Object> params, int gpuNeed,
            Map<String, Object> space, String metric, int trials, int parallel, Double minRatio, Double maxRatio,
            Integer pruneTrials, Integer pruneSteps) {
    }

    public Batch submit(Caller caller, SubmitRequest req) throws JsonProcessingException {
        Script script = tasks.checkSubmit(caller, req.submitNo(), req.scriptId(), req.gpuNeed());
        String baseline = scriptParams.check(script, req.params());
        JsonNode space = scriptParams.space(script, baseline, req.space());
        JsonNode goal = script.metrics() == null ? null : om.readTree(script.metrics()).get(String.valueOf(req.metric()));
        check(goal != null, "脚本没有登记指标 " + req.metric());
        check(req.trials() >= 2 && req.trials() <= MAX_TRIALS, "一次搜索跑 2 到 " + MAX_TRIALS + " 组");
        check(req.parallel() >= 1 && (long) req.parallel() * req.gpuNeed() <= caller.maxGpu(),
                "你最多能用 " + caller.maxGpu() + " 张卡，同时跑的组数要在这个范围里");
        boolean limited = req.minRatio() != null || req.maxRatio() != null;
        check(!limited || script.estimate() != null, "这个脚本没有登记估算资源的命令，不能限制资源");
        check((req.minRatio() == null || req.minRatio() <= 1) && (req.maxRatio() == null || req.maxRatio() >= 1),
                "基准本身要在资源范围里：下限不能大于 1 倍，上限不能小于 1 倍");
        check(req.pruneTrials() == null ? req.pruneSteps() == null
                : req.pruneTrials() >= 1 && req.pruneSteps() != null && req.pruneSteps() >= 1, "提前停止的设置不正确");
        SearchConfig config = new SearchConfig(om.readTree(baseline), space, req.metric(), goal.asText(), req.trials(),
                req.parallel(), req.minRatio(), req.maxRatio(), req.pruneTrials(), req.pruneSteps());
        return batches.create(caller, req.submitNo(), script, om.writeValueAsString(config), req.gpuNeed(), id -> {
            searches.insert(id, req.trials());
            searches.addTrial(id, 0, baseline, null);       // 第一组是基准，不用推荐，提交时就排上队
        });
    }

    private static void check(boolean ok, String message) {
        if (!ok) {
            throw ApiException.badRequest(message);
        }
    }
}
