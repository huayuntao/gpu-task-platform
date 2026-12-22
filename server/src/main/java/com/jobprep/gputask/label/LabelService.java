package com.jobprep.gputask.label;

import java.util.List;
import java.util.stream.IntStream;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.jobprep.gputask.auth.Caller;
import com.jobprep.gputask.common.ApiException;
import com.jobprep.gputask.event.MqConfig;
import com.jobprep.gputask.event.TaskEvent;
import com.jobprep.gputask.label.LabelMapper.Clip;
import com.jobprep.gputask.label.LabelMapper.Job;
import com.jobprep.gputask.label.LabelMapper.JobView;
import com.jobprep.gputask.label.LabelMapper.ModelResult;
import com.jobprep.gputask.label.LabelMapper.TaskRef;
import com.jobprep.gputask.pipeline.DatasetMapper;
import com.jobprep.gputask.pipeline.DatasetMapper.Dataset;
import com.jobprep.gputask.script.Script;
import com.jobprep.gputask.script.ScriptMapper;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * 标注：模型先画框（预标注）→ 一个人领一段、改框、提交 → 另一个人审核 → 全部通过后导出成新的数据版本。
 * 预标注和导出是普通任务，排队、断线恢复、重跑都沿用原来的。
 *
 * 一次领取或保存只动一两行，全部用“读已提交”：每条语句都看得到最新的，也不会锁住没选中的行。
 */
@Service
@Transactional(isolation = Isolation.READ_COMMITTED)
public class LabelService {

    static final String WAITING = "WAITING";

    static final String LABELING = "LABELING";

    static final String SUBMITTED = "SUBMITTED";

    static final String REVIEWING = "REVIEWING";

    static final String ACCEPTED = "ACCEPTED";

    static final int PRELABEL = 1;

    static final int EXPORT = 2;

    /** 领了以后多久没保存就收回。 */
    static final int HOLD_MINUTES = 30;

    /** 退回以后，多久之内只让原来的人改。 */
    static final int PREFER_HOURS = 24;

    /** 所有的框要放进一个任务的输入里，太多就不合适了。 */
    private static final int MAX_IMAGES = 20_000;

    private final LabelMapper labels;

    private final DatasetMapper datasets;

    private final ScriptMapper scripts;

    private final ObjectMapper om;

    private final boolean skipLocked;

    public LabelService(LabelMapper labels, DatasetMapper datasets, ScriptMapper scripts, ObjectMapper om,
            @Value("${gputask.label-claim:skip-locked}") String claim) {
        this.labels = labels;
        this.datasets = datasets;
        this.scripts = scripts;
        this.om = om;
        this.skipLocked = claim.equals("skip-locked");
    }

    /** dataset 写成“夜间道路 v1”，name 是标完以后发布的数据名。 */
    public record JobRequest(String submitNo, String name, String dataset, int clipSize) {
    }

    /** boxes 是现在的框，modelBoxes 是模型画的，用来看人改了哪些。 */
    public record ClipDetail(Clip clip, int width, int height, JsonNode boxes, JsonNode modelBoxes) {
    }

    /** version 是页面上看到的版本。 */
    public record SaveRequest(int version, JsonNode boxes) {
    }

    public record ReviewRequest(int version, String note) {
    }

    // ---------- 创建和取消 ----------

    public Job create(Caller caller, JobRequest req) {
        if (req.submitNo() == null || !req.submitNo().matches("[\\w-]{1,64}")) {
            throw ApiException.badRequest("提交编号不正确");
        }
        if (req.name() == null || !req.name().matches("[\\w\\u4e00-\\u9fa5-]{1,50}")) {
            throw ApiException.badRequest("数据名不能为空，不能有空格和符号");
        }
        if (req.clipSize() < 1 || req.clipSize() > 200) {
            throw ApiException.badRequest("每段 1～200 张");
        }
        Dataset d = req.dataset() == null ? null : datasets.findByLabel(req.dataset());
        if (d == null) {
            throw ApiException.badRequest("没有这个数据版本");
        }
        int images = parse(d.counts()).path("total").asInt();
        if (images < 1 || images > MAX_IMAGES) {
            throw ApiException.badRequest("这个数据版本有 " + images + " 张图，一次最多标 " + MAX_IMAGES + " 张");
        }
        List<Integer> starts = IntStream.iterate(0, i -> i < images, i -> i + req.clipSize()).boxed().toList();
        try {
            labels.insertJob(caller.id(), req.submitNo(), req.name(), d.id(), images, req.clipSize(), starts.size());
        }
        catch (DuplicateKeyException e) {
            return labels.findBySubmitNo(caller.id(), req.submitNo());      // 重复点击，返回第一次创建的
        }
        Job job = labels.findBySubmitNo(caller.id(), req.submitNo());
        labels.insertClips(job.id(), starts, req.clipSize(), images);
        addTask(job, PRELABEL, "预标注", input(job, d));
        return job;
    }

    /** 先改段、再改整体，和“通过一段”的顺序一样，不会互相等成死锁。 */
    public void cancel(Caller caller, long id) {
        Job job = job(id);
        if (!caller.admin() && !job.userId().equals(caller.id())) {
            throw ApiException.forbidden("只有创建的人和管理员能取消");
        }
        labels.cancelClips(id);
        if (labels.cancelJob(id) == 0) {
            throw ApiException.conflict("已经全部通过或结束，不能取消");
        }
        labels.cancelTasks(id);
    }

    @Transactional(readOnly = true)
    public List<JobView> list() {
        return labels.jobs();
    }

    // ---------- 领取 ----------

    /** 领一段来标，或者领一段来审核。没有可领的返回 null。手里已经有一段时，返回的就是那一段：重复点击、刷新页面都没关系。 */
    public ClipDetail claim(Caller caller, long jobId, boolean review) {
        Clip mine = labels.heldBy(caller.id());
        if (mine != null) {
            return detail(mine);
        }
        if (!job(jobId).status().equals(LABELING)) {
            throw ApiException.conflict("现在不能领：预标注还没做完，或者已经结束");
        }
        String from = review ? SUBMITTED : WAITING;
        String to = review ? REVIEWING : LABELING;
        try {
            if (!review) {
                Long returned = labels.returnedTo(jobId, caller.id());
                if (returned != null && labels.hold(returned, from, to, caller.id(), HOLD_MINUTES) == 1) {
                    return detail(labels.clip(returned));
                }
            }
            while (true) {
                Long id = skipLocked ? labels.lockFirst(jobId, from, caller.id()) : labels.first(jobId, from, caller.id());
                if (id == null) {
                    return null;
                }
                if (labels.hold(id, from, to, caller.id(), HOLD_MINUTES) == 1) {
                    return detail(labels.clip(id));
                }
            }
        }
        catch (DuplicateKeyException e) {
            return detail(labels.heldBy(caller.id()));      // 同一个人同时点了两次，另一次先领到了
        }
    }

    /** 我手里的那一段，没有就是 null。 */
    public ClipDetail mine(Caller caller) {
        Clip clip = labels.heldBy(caller.id());
        return clip == null ? null : detail(clip);
    }

    private ClipDetail detail(Clip clip) {
        Job job = labels.job(clip.jobId());
        return new ClipDetail(clip, job.width(), job.height(), parse(labels.latestBoxes(clip.id())), parse(labels.modelBoxes(clip.id())));
    }

    /** 过了时间没保存的放回去，别人可以领。逐个更新：一条语句更新一大片，会和正在保存的人互相等成死锁。 */
    @Transactional(propagation = Propagation.NOT_SUPPORTED)
    @Scheduled(fixedDelayString = "${gputask.label-release-ms:30000}")
    public void releaseExpired() {
        labels.expired().forEach(labels::release);
    }

    // ---------- 标注和审核 ----------

    /** 保存草稿，或者提交审核。返回新的版本号。 */
    public int save(Caller caller, long id, SaveRequest req, boolean submit) {
        Clip clip = clip(id);
        checkBoxes(req.boxes(), clip, labels.job(clip.jobId()));
        int changed = submit ? labels.submit(id, caller.id(), req.version()) : labels.save(id, caller.id(), req.version(), HOLD_MINUTES);
        if (changed == 0) {
            if (alreadySaved(caller, labels.clip(id), req)) {
                return req.version() + 1;
            }
            throw notYours();
        }
        labels.saveBoxes(id, caller.id(), req.boxes().toString());
        return req.version() + 1;
    }

    /** 上一次其实存好了，只是回答没收到，页面又发了一次。 */
    private boolean alreadySaved(Caller caller, Clip now, SaveRequest req) {
        boolean mine = caller.id() == orZero(now.holderId()) || (now.status().equals(SUBMITTED) && caller.id() == orZero(now.labelerId()));
        return mine && now.version() == req.version() + 1 && parse(labels.latestBoxes(now.id())).equals(req.boxes());
    }

    public void accept(Caller caller, long id, int version) {
        if (labels.accept(id, caller.id(), version) == 0) {
            Clip now = clip(id);
            if (now.status().equals(ACCEPTED) && caller.id() == orZero(now.reviewerId())) {
                return;                 // 重发的
            }
            throw notYours();
        }
        long jobId = clip(id).jobId();
        labels.countAccepted(jobId);
        if (labels.publishing(jobId) == 1) {
            export(labels.job(jobId));
        }
    }

    public void reject(Caller caller, long id, ReviewRequest req) {
        String note = req.note() == null ? "" : req.note().strip();
        if (note.isEmpty() || note.length() > 200) {
            throw ApiException.badRequest("写清楚哪里不对，200 字以内");
        }
        if (labels.reject(id, caller.id(), req.version(), note, PREFER_HOURS) == 0) {
            throw notYours();
        }
    }

    private static ApiException notYours() {
        return ApiException.conflict("这一段已经不在你手里，或者在别的页面上改过了，请刷新");
    }

    private static void checkBoxes(JsonNode boxes, Clip clip, Job job) {
        if (boxes == null || !boxes.isArray() || boxes.size() != clip.toNo() - clip.fromNo()) {
            throw ApiException.badRequest("要给这一段的每张图一个框，没有目标的填 null");
        }
        for (JsonNode b : boxes) {
            boolean ok = b.isNull() || (b.isArray() && b.size() == 4 && b.get(0).isInt() && b.get(1).isInt() && b.get(2).isInt() && b.get(3).isInt()
                    && 0 <= b.get(0).asInt() && b.get(0).asInt() < b.get(2).asInt() && b.get(2).asInt() <= job.width()
                    && 0 <= b.get(1).asInt() && b.get(1).asInt() < b.get(3).asInt() && b.get(3).asInt() <= job.height());
            if (!ok) {
                throw ApiException.badRequest("框是 [左, 上, 右, 下] 四个整数，要在图里面：" + b);
            }
        }
    }

    // ---------- 预标注和导出 ----------

    /** 消息可能重复送达：状态的更新带着条件，第二次影响 0 行，什么都不做。 */
    @RabbitListener(queues = MqConfig.LABEL)
    public void onSuccess(TaskEvent e) {
        TaskRef ref = labels.taskRef(e.taskId());
        if (ref == null) {
            return;
        }
        Job job = labels.job(ref.jobId());
        JsonNode report = parse(labels.report(e.taskId(), e.attempt()));
        if (ref.step() == PRELABEL) {
            if (labels.ready(job.id(), report.path("width").asInt(), report.path("height").asInt(), report.path("model").asText()) == 1) {
                saveModelBoxes(job, report.path("boxes"));
            }
        }
        else if (labels.done(job.id()) == 1) {
            datasets.publishLabels(job.name(), job.id(), job.datasetId(), "labels/" + job.id() + "/data", report.get("counts").toString(),
                    report.get("digest").asText());
        }
    }

    private void saveModelBoxes(Job job, JsonNode boxes) {
        if (boxes.size() != job.images()) {
            throw new IllegalStateException("预标注给了 " + boxes.size() + " 个框，应该是 " + job.images() + " 个");
        }
        labels.saveModelBoxes(labels.clips(job.id()).stream().map(c -> {
            ArrayNode part = om.createArrayNode();
            for (int i = c.fromNo(); i < c.toNo(); i++) {
                part.add(boxes.get(i));
            }
            return new ModelResult(c.id(), part.toString());
        }).toList());
    }

    private void export(Job job) {
        ObjectNode input = input(job, datasets.find(job.datasetId()));
        ArrayNode all = input.putArray("boxes");
        labels.acceptedBoxes(job.id()).forEach(part -> parse(part).forEach(all::add));
        if (all.size() != job.images()) {
            throw new IllegalStateException("标注 " + job.id() + " 只有 " + all.size() + " 张图有结果，应该是 " + job.images());
        }
        addTask(job, EXPORT, "导出标注", input);
    }

    private ObjectNode input(Job job, Dataset d) {
        return om.createObjectNode().put("job", job.id()).put("dataset", d.path()).put("digest", d.digest());
    }

    private void addTask(Job job, int step, String scriptName, ObjectNode input) {
        Script script = scripts.findByName(scriptName);
        if (script == null) {
            throw ApiException.conflict("脚本没有登记：" + scriptName);
        }
        labels.addTask(job, step, script.id(), input.toString());
    }

    // ---------- 工具 ----------

    private Job job(long id) {
        Job job = labels.job(id);
        if (job == null) {
            throw ApiException.notFound("没有这次标注");
        }
        return job;
    }

    /** 他正在标这一段，而且第 no 张图在里面，才能点模型。 */
    @Transactional(readOnly = true)
    public Clip labeling(Caller caller, long id, int no) {
        Clip clip = clip(id);
        if (caller.id() != orZero(clip.holderId()) || !clip.status().equals(LABELING)) {
            throw notYours();
        }
        if (no < clip.fromNo() || no >= clip.toNo()) {
            throw ApiException.badRequest("这张图不在这一段里");
        }
        return clip;
    }

    /** 大家一起标，所以登录了都能看。 */
    public Clip clip(long id) {
        Clip clip = labels.clip(id);
        if (clip == null) {
            throw ApiException.notFound("没有这一段");
        }
        return clip;
    }

    private static long orZero(Long id) {
        return id == null ? 0 : id;
    }

    private JsonNode parse(String json) {
        try {
            return json == null ? null : om.readTree(json);
        }
        catch (JsonProcessingException e) {
            throw new IllegalStateException("数据库里的 JSON 格式不正确", e);
        }
    }
}
