package com.jobprep.gputask.task;

import java.util.List;

import com.jobprep.gputask.auth.AuthConfig;
import com.jobprep.gputask.auth.Caller;
import com.jobprep.gputask.notice.NoticeMapper;
import com.jobprep.gputask.script.Script;
import com.jobprep.gputask.script.ScriptMapper;
import com.jobprep.gputask.worker.WorkerBoard;
import com.jobprep.gputask.worker.WorkerMapper;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** 给页面用的接口。 */
@RestController
@RequestMapping("/api")
public class TaskController {

    private final TaskService tasks;

    private final ScriptMapper scripts;

    private final WorkerBoard workers;

    private final NoticeMapper notices;

    public TaskController(TaskService tasks, ScriptMapper scripts, WorkerBoard workers, NoticeMapper notices) {
        this.tasks = tasks;
        this.scripts = scripts;
        this.workers = workers;
        this.notices = notices;
    }

    @GetMapping("/me")
    Caller me(@RequestAttribute(AuthConfig.CALLER) Caller caller) {
        return caller;
    }

    @GetMapping("/scripts")
    List<Script> scripts() {
        return scripts.listEnabled();
    }

    @GetMapping("/workers")
    List<WorkerMapper.WorkerView> workers() {
        return workers.list();
    }

    @GetMapping("/notices")
    List<NoticeMapper.Notice> notices(@RequestAttribute(AuthConfig.CALLER) Caller caller) {
        return notices.unread(caller.id());
    }

    @PostMapping("/notices/read")
    void readNotices(@RequestAttribute(AuthConfig.CALLER) Caller caller, @RequestParam long maxId) {
        notices.markRead(caller.id(), maxId);
    }

    @PostMapping("/tasks")
    Task submit(@RequestAttribute(AuthConfig.CALLER) Caller caller, @RequestBody TaskService.SubmitRequest req) {
        return tasks.submit(caller, req);
    }

    @GetMapping("/tasks")
    List<Task> list(@RequestAttribute(AuthConfig.CALLER) Caller caller, @RequestParam(required = false) String status,
            @RequestParam(required = false) Long beforeId) {
        return tasks.list(caller, status, beforeId);
    }

    @GetMapping("/tasks/{id}")
    TaskService.TaskDetail detail(@RequestAttribute(AuthConfig.CALLER) Caller caller, @PathVariable long id) {
        return tasks.detail(caller, id);
    }

    @PostMapping("/tasks/{id}/cancel")
    void cancel(@RequestAttribute(AuthConfig.CALLER) Caller caller, @PathVariable long id) {
        tasks.cancel(caller, id);
    }

    @PostMapping("/tasks/{id}/retry")
    void retry(@RequestAttribute(AuthConfig.CALLER) Caller caller, @PathVariable long id) {
        tasks.retry(caller, id);
    }
}
