package com.jobprep.gputask.batch;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.LongConsumer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.jobprep.gputask.auth.Caller;
import com.jobprep.gputask.batch.Ranking.Ranks;
import com.jobprep.gputask.common.ApiException;
import com.jobprep.gputask.script.Script;
import com.jobprep.gputask.script.ScriptParams;
import com.jobprep.gputask.search.SearchConfig;
import com.jobprep.gputask.search.SearchMapper;
import com.jobprep.gputask.search.SearchMapper.Search;
import com.jobprep.gputask.task.PointMapper;
import com.jobprep.gputask.task.Task;
import com.jobprep.gputask.task.TaskService;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

/** 一次提交一批任务：同一个脚本，试多组参数，最后放在一起比较。 */
@Service
public class BatchService {

    private static final int PAGE_SIZE = 20;

    private final BatchMapper batches;

    private final TaskService tasks;

    private final ScriptParams scriptParams;

    private final SearchMapper searches;

    private final PointMapper points;

    private final ObjectMapper om;

    private final TransactionTemplate tx;

    public BatchService(BatchMapper batches, TaskService tasks, ScriptParams scriptParams, SearchMapper searches,
            PointMapper points, ObjectMapper om, TransactionTemplate tx) {
        this.batches = batches;
        this.searches = searches;
        this.points = points;
        this.tasks = tasks;
        this.scriptParams = scriptParams;
        this.om = om;
        this.tx = tx;
    }

    public record SubmitRequest(String submitNo, long scriptId, Map<String, Object> params, int gpuNeed) {
    }

    /** 一个任务的参数、结果和名次。没成功、或指标不全的没有名次。curve 是搜索时每一轮的指标：[轮次, 数值]。 */
    public record Result(long taskId, String params, String status, int attempt, String failReason,
            Map<String, Double> metrics, Ranks ranks, String note, List<double[]> curve) {
    }

    /** search 只在自动搜索时有。 */
    public record BatchDetail(Batch batch, List<Result> results, Search search) {
    }

    /** 参数值写成数组，就表示每个都要试，几个数组之间取所有组合。整批要么都提交成功，要么都不提交。 */
    public Batch submit(Caller caller, SubmitRequest req) {
        Script script = tasks.checkSubmit(caller, req.submitNo(), req.scriptId(), req.gpuNeed());
        List<String> combinations = scriptParams.expand(script, req.params());
        return create(caller, req.submitNo(), script, json(req.params()), req.gpuNeed(),
                id -> batches.insertTasks(id, caller.id(), script.id(), combinations, req.gpuNeed()));
    }

    /** 批次和它的任务在一个事务里写入。重复提交返回原来那一批。 */
    public Batch create(Caller caller, String submitNo, Script script, String params, int gpuNeed, LongConsumer addTasks) {
        try {
            tx.executeWithoutResult(s -> {
                batches.insert(caller.id(), submitNo, script.id(), params, gpuNeed);
                addTasks.accept(batches.findId(caller.id(), submitNo));
            });
        }
        catch (DuplicateKeyException e) {
            Batch old = find(caller, submitNo);
            if (!old.scriptId().equals(script.id()) || old.gpuNeed() != gpuNeed || !scriptParams.same(old.params(), params)) {
                throw ApiException.conflict("这个提交编号已经用过，内容却不一样");
            }
            return old;
        }
        return find(caller, submitNo);
    }

    private Batch find(Caller caller, String submitNo) {
        Long id = batches.findId(caller.id(), submitNo);
        if (id == null) {
            throw ApiException.conflict("提交编号和别的任务重复了，请换一个");
        }
        return batches.find(id);
    }

    public List<Batch> list(Caller caller) {
        return batches.list(caller.admin() ? null : caller.id(), PAGE_SIZE);
    }

    /** 跑完一个就能看到一个的结果和名次，不用等整批结束。 */
    public BatchDetail detail(Caller caller, long id) {
        Batch batch = mine(caller, id);
        List<BatchMapper.Row> rows = batches.rows(id);
        Map<Long, Map<String, Double>> metrics = new HashMap<>();
        for (BatchMapper.Row r : rows) {
            if (r.status().equals(Task.SUCCESS) && r.metrics() != null) {
                metrics.put(r.taskId(), read(r.metrics(), new TypeReference<>() { }));
            }
        }
        Map<String, String> directions =
                batch.scriptMetrics() == null ? Map.of() : read(batch.scriptMetrics(), new TypeReference<>() { });
        Map<Long, Ranks> ranks = Ranking.of(metrics, directions);
        Search search = searches.find(id);
        Map<Long, List<double[]>> curves = search == null ? Map.of() : curves(id, search);
        return new BatchDetail(batch, rows.stream().map(r -> new Result(r.taskId(), r.params(), r.status(), r.attempt(),
                r.failReason(), metrics.get(r.taskId()), ranks.get(r.taskId()), r.note(), curves.get(r.taskId()))).toList(),
                search);
    }

    private Map<Long, List<double[]>> curves(long id, Search search) {
        String metric = read(search.config(), new TypeReference<SearchConfig>() { }).metric();
        Map<Long, List<double[]>> out = new HashMap<>();
        for (PointMapper.Point p : points.ofBatch(id)) {
            Double value = read(p.metrics(), new TypeReference<Map<String, Double>>() { }).get(metric);
            if (value != null) {
                out.computeIfAbsent(p.taskId(), k -> new ArrayList<>()).add(new double[] {p.step(), value});
            }
        }
        return out;
    }

    /**
     * 搜索要先标成已取消，再取消任务，两步在一个事务里。
     * 这样正在加新任务的那一方，要么先加完、跟着一起被取消，要么看到已取消、不再加。
     */
    public void cancel(Caller caller, long id) {
        mine(caller, id);
        tx.executeWithoutResult(s -> {
            if (searches.end(id, Task.CANCELLED) + batches.cancel(id) == 0) {
                throw ApiException.conflict("这一批已经全部结束");
            }
        });
    }

    /** 只重跑失败的，成功的结果保留。 */
    public void retryFailed(Caller caller, long id) {
        mine(caller, id);
        tx.executeWithoutResult(s -> {
            if (batches.retryFailed(id) == 0) {
                throw ApiException.conflict("这一批没有失败的任务");
            }
            batches.nextRound(id);
        });
    }

    private Batch mine(Caller caller, long id) {
        Batch b = batches.find(id);
        if (b == null || (!caller.admin() && b.userId() != caller.id())) {
            throw ApiException.notFound("这一批不存在");
        }
        return b;
    }

    private String json(Object value) {
        try {
            return om.writeValueAsString(value == null ? Map.of() : value);
        }
        catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }

    private <T> T read(String json, TypeReference<T> type) {
        try {
            return om.readValue(json, type);
        }
        catch (JsonProcessingException e) {
            throw new IllegalStateException("数据库里的 JSON 格式不正确", e);
        }
    }
}
