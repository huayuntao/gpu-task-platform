package com.jobprep.gputask.experiment;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.stream.Collectors;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.jobprep.gputask.auth.Caller;
import com.jobprep.gputask.label.LabelMapper;
import com.jobprep.gputask.label.LabelMapper.Job;
import com.jobprep.gputask.pipeline.DatasetMapper;
import com.jobprep.gputask.pipeline.DatasetMapper.Dataset;
import com.jobprep.gputask.pipeline.PipelineMapper;
import com.jobprep.gputask.pipeline.PipelineMapper.Run;
import com.jobprep.gputask.pipeline.PipelineMapper.StepTask;
import com.jobprep.gputask.script.ScriptMapper;
import com.jobprep.gputask.task.Attempt;
import com.jobprep.gputask.task.Task;
import com.jobprep.gputask.task.TaskService;
import org.springframework.stereotype.Service;

/**
 * 实验记录。不另外存一份：参数、数据版本、命令、代码、指标本来就在各自的表里，这里只是查出来放在一起。
 * 能回答两个问题：两次实验哪里不一样；一个结果是用哪版数据训练的，那版数据又是怎么做出来的。
 */
@Service
public class ExperimentService {

    /** 数据是怎么做出来的：每一步的参数、用的代码、谁确认时去掉了哪些文件。 */
    public record Step(String name, JsonNode params, Long taskId, String codeHash, JsonNode decision) {
    }

    /** param 是脚本里的参数名，比如训练数据和评测数据是两个参数。 */
    public record Data(String param, Dataset version, String source, List<Step> steps) {
    }

    public record Experiment(Task task, Attempt result, List<Data> data) {
    }

    /** part 是哪一部分，比如“参数”“数据 夜间道路：多帧降噪”。没有的一边是空。 */
    public record Change(String part, String name, String a, String b) {
    }

    public record CodeChange(String part, String file, List<String> lines) {
    }

    public record Diff(List<Change> changes, List<CodeChange> code) {
    }

    public record Comparison(Experiment a, Experiment b, Diff diff) {
    }

    /** 和同名数据的上一个版本比，改了什么。第一个版本没有上一版，diff 为空。 */
    public record DataChange(String param, Dataset version, Dataset previous, Diff diff) {
    }

    public record Trace(Experiment experiment, List<DataChange> dataChanges) {
    }

    private final TaskService tasks;

    private final ScriptMapper scripts;

    private final DatasetMapper datasets;

    private final PipelineMapper runs;

    private final LabelMapper labels;

    private final CodeStore codes;

    private final ObjectMapper om;

    public ExperimentService(TaskService tasks, ScriptMapper scripts, DatasetMapper datasets, PipelineMapper runs,
            LabelMapper labels, CodeStore codes, ObjectMapper om) {
        this.tasks = tasks;
        this.scripts = scripts;
        this.datasets = datasets;
        this.runs = runs;
        this.labels = labels;
        this.codes = codes;
        this.om = om;
    }

    /** 从一个结果倒着查：用了哪版数据，那版数据和上一版比改了什么。 */
    public Trace trace(Caller caller, long taskId) {
        Experiment e = find(caller, taskId);
        return new Trace(e, e.data().stream().map(d -> {
            Dataset previous = datasets.findVersion(d.version().name(), d.version().version() - 1);
            Diff diff = new Diff(new ArrayList<>(), new ArrayList<>());
            if (previous != null) {
                compareData(load(d.param(), previous), d, diff);
            }
            return new DataChange(d.param(), d.version(), previous, diff);
        }).toList());
    }

    public Comparison compare(Caller caller, long taskA, long taskB) {
        Experiment a = find(caller, taskA);
        Experiment b = find(caller, taskB);
        Diff diff = new Diff(new ArrayList<>(), new ArrayList<>());
        add(diff, "脚本", "名字", a.task().scriptName(), b.task().scriptName());
        compareFields(diff, "参数", parse(a.task().params()), parse(b.task().params()));
        for (Data d : a.data()) {
            b.data().stream().filter(x -> x.param().equals(d.param()) && !x.version().id().equals(d.version().id()))
                    .forEach(x -> compareData(d, x, diff));
        }
        compareCode(diff, "训练", hash(a), hash(b));
        return new Comparison(a, b, diff);
    }

    /** 只能看自己的任务；数据版本是大家共用的，怎么做出来的都能看。 */
    private Experiment find(Caller caller, long taskId) {
        TaskService.TaskDetail d = tasks.detail(caller, taskId);
        JsonNode params = parse(d.task().params());
        List<Data> data = new ArrayList<>();
        parse(scripts.findById(d.task().scriptId()).params()).fields().forEachRemaining(def -> {
            if (def.getValue().path("type").asText().equals("dataset") && params.has(def.getKey())) {
                data.add(load(def.getKey(), datasets.findByLabel(params.get(def.getKey()).asText())));
            }
        });
        return new Experiment(d.task(), d.attempts().isEmpty() ? null : d.attempts().get(0), data);
    }

    private Data load(String param, Dataset version) {
        if (version.labelJobId() != null) {         // 标注得到的：先是原来那个版本的每一步，最后加上标注
            Data from = load(param, datasets.find(version.parentId()));
            Job job = labels.job(version.labelJobId());
            List<Step> steps = new ArrayList<>(from.steps());
            steps.add(new Step("标注", om.createObjectNode().put("标注编号", job.id()).put("图", job.images()).put("每段", job.clipSize())
                    .put("预标注", job.model()), null, null, null));
            return new Data(param, version, from.source(), steps);
        }
        Run run = runs.find(version.runId());
        JsonNode steps = parse(run.steps());
        JsonNode decisions = parse(run.decisions());
        Map<Integer, StepTask> done = runs.stepTasks(run.id()).stream().collect(Collectors.toMap(StepTask::step, Function.identity()));
        List<Step> out = new ArrayList<>();
        for (int i = 1; i <= steps.size(); i++) {
            JsonNode s = steps.get(i - 1);
            StepTask t = done.get(i);
            out.add(new Step(s.get("name").asText(), s.get("params"), t == null ? null : t.taskId(), t == null ? null : t.codeHash(),
                    decisions.get(String.valueOf(i))));
        }
        return new Data(param, version, run.source(), out);
    }

    private void compareData(Data a, Data b, Diff diff) {
        String part = "数据 " + b.version().name();
        add(diff, part, "原始数据", a.source(), b.source());
        Map<String, Step> before = a.steps().stream().collect(Collectors.toMap(Step::name, Function.identity(), (x, y) -> x));
        for (Step s : b.steps()) {
            Step old = before.remove(s.name());
            String where = part + "：" + s.name();
            if (old == null) {
                diff.changes().add(new Change(where, "步骤", null, "新增"));
                continue;
            }
            compareFields(diff, where, old.params(), s.params());
            Set<String> removed = removed(old);
            Set<String> removedNow = removed(s);
            if (!removed.equals(removedNow)) {
                diff.changes().add(new Change(where, "确认时去掉的文件", names(removed, removedNow), names(removedNow, removed)));
            }
            compareCode(diff, where, old.codeHash(), s.codeHash());
        }
        before.keySet().forEach(name -> diff.changes().add(new Change(part + "：" + name, "步骤", "有", null)));
        compareFields(diff, part + "：数量", parse(a.version().counts()), parse(b.version().counts()));
    }

    private static Set<String> removed(Step s) {
        Set<String> out = new TreeSet<>();
        if (s.decision() != null) {
            s.decision().path("remove").forEach(x -> out.add(x.asText()));
        }
        return out;
    }

    /** “12 个，其中 2 个另一边没有：a.npy、b.npy” */
    private static String names(Collection<String> mine, Collection<String> other) {
        List<String> only = mine.stream().filter(x -> !other.contains(x)).toList();
        return mine.size() + " 个" + (only.isEmpty() ? "" : "，其中 " + only.size() + " 个另一边没有："
                + String.join("、", only.subList(0, Math.min(3, only.size()))) + (only.size() > 3 ? " 等" : ""));
    }

    private void compareFields(Diff diff, String part, JsonNode a, JsonNode b) {
        Set<String> names = new LinkedHashSet<>();
        b.fieldNames().forEachRemaining(names::add);
        a.fieldNames().forEachRemaining(names::add);
        names.forEach(n -> add(diff, part, n, text(a.get(n)), text(b.get(n))));
    }

    private static String text(JsonNode v) {
        return v == null ? null : v.isNumber() ? String.valueOf(v.asDouble()).replaceFirst("\\.0$", "") : v.asText();
    }

    private static void add(Diff diff, String part, String name, String a, String b) {
        if (!Objects.equals(a, b)) {
            diff.changes().add(new Change(part, name, a, b));
        }
    }

    private void compareCode(Diff diff, String part, String a, String b) {
        if (Objects.equals(a, b)) {
            return;
        }
        if (a == null || b == null) {
            diff.changes().add(new Change(part, "代码", a == null ? "没有记录" : "有记录", b == null ? "没有记录" : "有记录"));
            return;
        }
        Map<String, String> before = codes.read(a);
        Map<String, String> after = codes.read(b);
        Set<String> files = new TreeSet<>(before.keySet());
        files.addAll(after.keySet());
        for (String file : files) {
            String x = before.getOrDefault(file, "");
            String y = after.getOrDefault(file, "");
            if (!x.equals(y)) {
                diff.code().add(new CodeChange(part, file, LineDiff.of(x, y)));
            }
        }
    }

    private static String hash(Experiment e) {
        return e.result() == null ? null : e.result().codeHash();
    }

    private JsonNode parse(String json) {
        try {
            return om.readTree(json);
        }
        catch (JsonProcessingException e) {
            throw new IllegalStateException("数据库里的 JSON 格式不正确", e);
        }
    }
}
