package com.jobprep.gputask.ops;

import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.jobprep.gputask.auth.AuthConfig;
import com.jobprep.gputask.auth.Caller;
import com.jobprep.gputask.common.ApiException;
import com.jobprep.gputask.event.DeadLetters;
import com.jobprep.gputask.event.MqConfig;
import com.jobprep.gputask.script.Script;
import com.jobprep.gputask.script.ScriptMapper;
import com.jobprep.gputask.worker.WorkerBoard;
import com.jobprep.gputask.worker.WorkerMapper;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.QueueInformation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** 管理员的操作。每次修改都和变更记录在同一个事务里，出问题时能查到是谁、什么时候改的。 */
@RestController
@RequestMapping("/api/admin")
public class AdminController {

    private static final int MAX_GPU = 64;

    private final OpsMapper ops;

    private final ScriptMapper scripts;

    private final WorkerMapper workers;

    private final AmqpAdmin mq;

    private final DeadLetters dead;

    private final ObjectMapper om;

    private final WorkerBoard board;

    public AdminController(OpsMapper ops, ScriptMapper scripts, WorkerMapper workers, AmqpAdmin mq,
            DeadLetters dead, ObjectMapper om, WorkerBoard board) {
        this.ops = ops;
        this.scripts = scripts;
        this.workers = workers;
        this.mq = mq;
        this.dead = dead;
        this.om = om;
        this.board = board;
    }

    record MaxGpu(int value) {
    }

    record Enabled(boolean value) {
    }

    record Command(List<String> value) {
    }

    @GetMapping("/users")
    List<OpsMapper.UserView> users() {
        return ops.users();
    }

    @GetMapping("/changes")
    List<OpsMapper.Change> changes(@RequestParam(defaultValue = "20") int limit) {
        return ops.changes(Math.min(limit, 100));
    }

    @GetMapping("/metrics")
    List<OpsMapper.Sample> metrics(@RequestParam(defaultValue = "30") int minutes) {
        return ops.samples(Math.min(minutes, 24 * 60));
    }

    /** 每个队列积压多少条、有几个消费者。 */
    @GetMapping("/queues")
    Map<String, Object> queues() {
        Map<String, Object> out = new TreeMap<>();
        for (String name : List.of(MqConfig.ANALYSIS, MqConfig.NOTIFY, MqConfig.PIPELINE, MqConfig.DEAD)) {
            QueueInformation q = mq.getQueueInfo(name);
            out.put(name, q == null ? "不存在" : Map.of("messages", q.getMessageCount(), "consumers", q.getConsumerCount()));
        }
        return out;
    }

    /** 把处理失败的消息发回原来的队列。没有放进事务：消息发出去以后不能回滚。 */
    @PostMapping("/queues/dead/resend")
    public Map<String, Integer> resendDead(@RequestAttribute(AuthConfig.CALLER) Caller admin) {
        int sent = dead.resend();
        if (sent > 0) {
            ops.logChange(admin.name(), "处理失败的消息", sent + " 条", "重新投递");
        }
        return Map.of("sent", sent);
    }

    @Transactional
    @PostMapping("/users/{id}/max-gpu")
    public void setMaxGpu(@RequestAttribute(AuthConfig.CALLER) Caller admin, @PathVariable long id, @RequestBody MaxGpu req) {
        if (req.value() < 0 || req.value() > MAX_GPU) {
            throw ApiException.badRequest("显卡限额范围是 0 到 " + MAX_GPU);
        }
        OpsMapper.UserView user = ops.users().stream().filter(u -> u.id() == id).findFirst()
                .orElseThrow(() -> ApiException.notFound("用户不存在"));
        ops.setMaxGpu(id, req.value());
        ops.logChange(admin.name(), "用户 " + user.name() + " 的显卡限额", String.valueOf(user.maxGpu()), String.valueOf(req.value()));
    }

    @Transactional
    @PostMapping("/workers/{id}/enabled")
    public void setEnabled(@RequestAttribute(AuthConfig.CALLER) Caller admin, @PathVariable long id, @RequestBody Enabled req) {
        WorkerMapper.WorkerView w = workers.list().stream().filter(x -> x.id() == id).findFirst()
                .orElseThrow(() -> ApiException.notFound("执行机不存在"));
        ops.setWorkerEnabled(id, req.value());
        ops.logChange(admin.name(), "执行机 " + w.name(), w.enabled() ? "启用" : "停用", req.value() ? "启用" : "停用");
        board.changed();
    }

    @Transactional
    @PostMapping("/scripts/{id}/command")
    public void setCommand(@RequestAttribute(AuthConfig.CALLER) Caller admin, @PathVariable long id, @RequestBody Command req)
            throws JsonProcessingException {
        Script s = scripts.findById(id);
        if (s == null) {
            throw ApiException.notFound("脚本不存在");
        }
        if (req.value() == null || req.value().isEmpty()) {
            throw ApiException.badRequest("命令不能为空");
        }
        String command = om.writeValueAsString(req.value());
        scripts.updateCommand(id, command);
        ops.logChange(admin.name(), "脚本 " + s.name() + " 的命令", s.command(), command);
    }
}
