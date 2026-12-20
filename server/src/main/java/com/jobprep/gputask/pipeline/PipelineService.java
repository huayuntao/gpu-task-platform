package com.jobprep.gputask.pipeline;

import java.time.LocalDateTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.jobprep.gputask.auth.Caller;
import com.jobprep.gputask.common.ApiException;
import com.jobprep.gputask.event.MqConfig;
import com.jobprep.gputask.event.TaskEvent;
import com.jobprep.gputask.notice.NoticeMapper;
import com.jobprep.gputask.pipeline.DatasetMapper.Dataset;
import com.jobprep.gputask.pipeline.PipelineMapper.Pipeline;
import com.jobprep.gputask.pipeline.PipelineMapper.Run;
import com.jobprep.gputask.pipeline.PipelineMapper.StepTask;
import com.jobprep.gputask.script.Script;
import com.jobprep.gputask.script.ScriptMapper;
import com.jobprep.gputask.script.ScriptParams;
import com.jobprep.gputask.task.SubmitLimiter;
import com.jobprep.gputask.task.Task;
import com.jobprep.gputask.task.TaskMapper;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * 数据处理流水线：一步做完自动开始下一步；有的步骤做完要等人确认；最后一步做完就发布成数据版本。
 * 每一步都是普通任务，排队、租约、失败重跑都沿用原来的。某一步失败了，流水线就停在那里，把那个任务重跑成功，会接着往下走。
 */
@Service
public class PipelineService {

    static final String RUNNING = "RUNNING";

    static final String CONFIRMING = "CONFIRMING";

    static final String DONE = "DONE";

    private final PipelineMapper runs;

    private final DatasetMapper datasets;

    private final ScriptMapper scripts;

    private final ScriptParams scriptParams;

    private final TaskMapper tasks;

    private final NoticeMapper notices;

    private final SubmitLimiter limiter;

    private final ObjectMapper om;

    private final TransactionTemplate tx;

    public PipelineService(PipelineMapper runs, DatasetMapper datasets, ScriptMapper scripts, ScriptParams scriptParams,
            TaskMapper tasks, NoticeMapper notices, SubmitLimiter limiter, ObjectMapper om, TransactionTemplate tx) {
        this.runs = runs;
        this.datasets = datasets;
        this.scripts = scripts;
        this.scriptParams = scriptParams;
        this.tasks = tasks;
        this.notices = notices;
        this.limiter = limiter;
        this.om = om;
        this.tx = tx;
    }

    /** 一步：用哪个脚本、什么参数、做完要不要等人确认。 */
    public record Step(String name, long scriptId, boolean confirm, JsonNode params) {
    }

    /** params 按脚本名给出每一步的参数，没给的用默认值。 */
    public record StartRequest(String submitNo, long pipelineId, String name, String source, Map<String, Map<String, Object>> params) {
    }

    /** remove 是要去掉的文件。 */
    public record ConfirmRequest(int step, List<String> remove) {
    }

    public record Form(long id, String name, List<Script> steps) {
    }

    public record RunDetail(Run run, List<StepTask> tasks, Dataset dataset) {
    }

    /** 能用的流水线，带上每一步的参数定义，页面用来生成表单。 */
    public List<Form> forms() {
        return runs.pipelines().stream().map(p -> new Form(p.id(), p.name(), scriptsOf(p))).toList();
    }

    private List<Script> scriptsOf(Pipeline p) {
        List<Script> out = new ArrayList<>();
        for (JsonNode s : parse(p.steps())) {
            Script script = scripts.findByName(s.get("script").asText());
            if (script == null) {
                throw ApiException.conflict("流水线里的脚本没有登记：" + s.get("script").asText());
            }
            out.add(script);
        }
        return out;
    }

    // ---------- 人的操作 ----------

    public Run start(Caller caller, StartRequest req) {
        if (req.submitNo() == null || !req.submitNo().matches("[\\w-]{1,64}")) {
            throw ApiException.badRequest("提交编号不正确");
        }
        if (!limiter.allow(caller.id())) {
            throw ApiException.tooMany("提交太频繁，请一分钟后再试");
        }
        Pipeline p = runs.pipeline(req.pipelineId());
        if (p == null) {
            throw ApiException.badRequest("没有这条流水线");
        }
        // 只能是一个目录名，不能带斜杠或点：否则能让脚本去读别的地方
        if (req.source() == null || !req.source().matches("[A-Za-z0-9_-]{1,100}")) {
            throw ApiException.badRequest("原始数据填 data/raw 下面的目录名，只能有字母、数字、下划线和短横线");
        }
        if (req.name() == null || !req.name().matches("[\\w\\u4e00-\\u9fa5-]{1,50}")) {
            throw ApiException.badRequest("数据名不能为空，不能有空格和符号");
        }
        JsonNode defs = parse(p.steps());
        List<Script> list = scriptsOf(p);
        List<Step> steps = new ArrayList<>();
        for (int i = 0; i < list.size(); i++) {
            Script s = list.get(i);
            Map<String, Object> given = req.params() == null ? null : req.params().get(s.name());
            steps.add(new Step(s.name(), s.id(), defs.get(i).path("confirm").asBoolean(), parse(scriptParams.check(s, given))));
        }
        String json = json(steps);
        try {
            return tx.execute(s -> {
                runs.insert(caller.id(), req.submitNo(), req.name(), req.source(), json);
                Run run = runs.findBySubmitNo(caller.id(), req.submitNo());
                addTask(run, 1, List.of());
                return run;
            });
        }
        catch (DuplicateKeyException e) {
            // 要在上面的事务结束以后再查：同一个事务里看到的是旧数据，查不到别人刚插入的那条
            Run old = runs.findBySubmitNo(caller.id(), req.submitNo());
            if (!old.name().equals(req.name()) || !old.source().equals(req.source()) || !scriptParams.same(old.steps(), json)) {
                throw ApiException.conflict("这个提交编号已经用过，内容却不一样");
            }
            return old;
        }
    }

    /** 几个人同时确认，或者连点两次，只有一次有效。 */
    @Transactional
    public void confirm(Caller caller, long id, ConfirmRequest req) {
        Run run = mine(caller, id);
        if (run.step() != req.step() || !run.status().equals(CONFIRMING)) {
            throw notConfirming();
        }
        Set<String> remove = new LinkedHashSet<>(req.remove() == null ? List.of() : req.remove());
        Set<String> unknown = new LinkedHashSet<>(remove);
        for (JsonNode item : items(id, req.step())) {
            unknown.remove(item.get("id").asText());
            if (item.path("required").asBoolean() && !remove.contains(item.get("id").asText())) {
                throw ApiException.badRequest(item.get("id").asText() + " 必须去掉：" + item.path("text").asText());
            }
        }
        if (!unknown.isEmpty()) {
            throw ApiException.badRequest("清单里没有：" + unknown.iterator().next());
        }
        // 上面看到的可能马上就过时，真正挡住第二次确认的是这里的条件更新
        if (runs.move(id, req.step(), CONFIRMING, RUNNING, 1) == 0) {
            throw notConfirming();
        }
        ObjectNode decision = om.createObjectNode();
        decision.putObject(String.valueOf(req.step())).put("by", caller.name())
                .put("at", LocalDateTime.now().truncatedTo(ChronoUnit.SECONDS).toString()).set("remove", om.valueToTree(remove));
        runs.decide(id, decision.toString());
        addTask(run, req.step() + 1, remove);
    }

    @Transactional
    public void cancel(Caller caller, long id) {
        mine(caller, id);
        if (runs.cancel(id) == 0) {
            throw ApiException.conflict("已经结束，不能取消");
        }
        runs.cancelTasks(id);
    }

    public List<Run> list(Caller caller) {
        return runs.list(caller.admin() ? null : caller.id());
    }

    public RunDetail detail(Caller caller, long id) {
        return new RunDetail(mine(caller, id), runs.stepTasks(id), datasets.findByRun(id));
    }

    public JsonNode report(Caller caller, long id, int step) {
        mine(caller, id);
        String report = runs.report(id, step);
        return report == null ? om.createObjectNode() : parse(report);
    }

    // ---------- 自动往前走 ----------

    /**
     * 任务成功的消息可能重复送达。这里不用另外记“处理过没有”：状态的更新带着第几步的条件，第二次会影响 0 行，什么都不做。
     */
    @Transactional
    @RabbitListener(queues = MqConfig.PIPELINE)
    public void onSuccess(TaskEvent e) {
        Task t = tasks.findById(e.taskId());
        if (t == null || t.runId() == null) {
            return;
        }
        Run run = runs.find(t.runId());
        List<Step> steps = stepsOf(run);
        int step = t.runStep();
        if (step == steps.size()) {
            if (runs.move(run.id(), step, RUNNING, DONE, 0) == 1) {
                publish(run, step, t);
            }
        }
        else if (steps.get(step - 1).confirm()) {
            if (runs.move(run.id(), step, RUNNING, CONFIRMING, 0) == 1) {
                notices.insertForRun(run.userId(), t.id(), run.id(),
                        "数据“" + run.name() + "”的“" + steps.get(step - 1).name() + "”做完了，等你确认");
            }
        }
        else if (runs.move(run.id(), step, RUNNING, RUNNING, 1) == 1) {
            addTask(run, step + 1, List.of());
        }
    }

    /** 上一步的输出在 runs/编号/第几步，脚本自己按这个约定去找；remove 是刚才确认要去掉的文件。 */
    private void addTask(Run run, int step, Iterable<String> remove) {
        Step s = stepsOf(run).get(step - 1);
        ObjectNode input = om.createObjectNode().put("source", run.source()).put("run", run.id()).put("step", step);
        remove.forEach(input.putArray("remove")::add);
        runs.addTask(run, step, s.scriptId(), s.params().toString(), input.toString());
    }

    private void publish(Run run, int step, Task t) {
        JsonNode report = parse(runs.report(run.id(), step));
        datasets.publish(run.name(), run.id(), "runs/" + run.id() + "/" + step, report.get("counts").toString(),
                report.get("digest").asText());
        Dataset d = datasets.findByRun(run.id());
        notices.insertForRun(run.userId(), t.id(), run.id(), "数据“" + d.name() + " v" + d.version() + "”已发布，共 "
                + report.get("counts").path("total").asInt() + " 个文件");
    }

    private static ApiException notConfirming() {
        return ApiException.conflict("这一步已经确认过，或者还没轮到");
    }

    private JsonNode items(long id, int step) {
        String report = runs.report(id, step);
        if (report == null) {
            throw ApiException.conflict("这一步没有清单，不能确认");
        }
        return parse(report).path("items");
    }

    private Run mine(Caller caller, long id) {
        Run r = runs.find(id);
        if (r == null || (!caller.admin() && r.userId() != caller.id())) {
            throw ApiException.notFound("没有这次数据处理");
        }
        return r;
    }

    private List<Step> stepsOf(Run run) {
        try {
            return om.readValue(run.steps(), new TypeReference<>() { });
        }
        catch (JsonProcessingException e) {
            throw new IllegalStateException("数据库里的 JSON 格式不正确", e);
        }
    }

    private JsonNode parse(String json) {
        try {
            return om.readTree(json);
        }
        catch (JsonProcessingException e) {
            throw new IllegalStateException("数据库里的 JSON 格式不正确", e);
        }
    }

    private String json(Object value) {
        try {
            return om.writeValueAsString(value);
        }
        catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }
}
