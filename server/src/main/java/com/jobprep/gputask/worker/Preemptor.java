package com.jobprep.gputask.worker;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import com.jobprep.gputask.common.TaskSettings;
import com.jobprep.gputask.task.TaskMapper;
import com.jobprep.gputask.task.TaskMapper.Borrowed;
import com.jobprep.gputask.task.TaskMapper.Candidate;
import com.jobprep.gputask.task.TaskMapper.Free;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * 收回借出去的卡：限额内的任务等了一阵还没有卡，而卡被超出限额的人借着用，就请借用的任务存好检查点退出。
 *
 * 只发出请求，不直接改任务状态：执行机续租时收到 PREEMPT，通知脚本存检查点退出，交结果后任务重新排队；
 * 执行机不配合时，过了宽限期平台不再续租，租约到期后由 LeaseReaper 收回。
 * 同一时间只进行一轮：上一轮收回的卡还没腾出来，就不再收别的，免得一个任务等卡，收回了好几台机器上的任务。
 */
@Component
public class Preemptor {

    private static final Logger log = LoggerFactory.getLogger(Preemptor.class);

    private final TaskMapper tasks;

    private final TaskSettings settings;

    private final TransactionTemplate tx;

    public Preemptor(TaskMapper tasks, TaskSettings settings, TransactionTemplate tx) {
        this.tasks = tasks;
        this.settings = settings;
        this.tx = tx;
    }

    @Scheduled(fixedDelayString = "${gputask.preempt-interval-ms:5000}")
    public void tick() {
        if (!settings.borrow()) {
            return;
        }
        try {
            List<Candidate> blocked = tasks.blockedTasks(settings.preemptAfterSeconds());
            if (!blocked.isEmpty()) {
                tx.executeWithoutResult(s -> preemptForFirstPossible(blocked));
            }
        }
        catch (RuntimeException e) {
            log.warn("收回借用的卡失败，下次再试：{}", e.toString());
        }
    }

    /**
     * 按排队顺序，替第一个能收够卡的任务收。排最前的怎么收都不够时不能停在它那里，否则后面收一两张就能跑的也要陪着等。
     *
     * 第一条语句锁住排最前的任务：多份平台同时算时排队，后来的在锁住之后才查“有没有正在收的”，能看到前一份刚标记的。
     */
    void preemptForFirstPossible(List<Candidate> blocked) {
        if (tasks.lockWaiting(blocked.get(0).id()) == null || tasks.preempting() > 0) {
            return;
        }
        List<Borrowed> borrowed = tasks.borrowed();
        for (Candidate task : blocked) {
            List<Borrowed> victims = choose(task.gpuNeed(), tasks.freeGpus(task.gpuNeed()), borrowed);
            if (victims.isEmpty() || tasks.lockWaiting(task.id()) == null) {
                continue;               // 收不够，或者它刚刚被取消了
            }
            for (Borrowed v : victims) {
                if (tasks.requestPreempt(v.id(), v.attempt()) == 1) {
                    log.info("任务 {} 等卡，收回任务 {} 第 {} 次执行借用的 {} 张卡（执行机 {}）", task.id(), v.id(), v.attempt(),
                            v.gpuNeed(), v.workerId());
                }
            }
            return;                     // 一轮只替一个任务收
        }
    }

    /**
     * 选要收回的任务：在一台机器上凑够 need 张卡，收回的卡越少越好。
     * 每个人只收回超出限额的部分：占了 5 张、限额 3 张的人，最多收回 2 张（任务的卡数可能让它多收一点）。
     * borrowed 已经按开始时间从晚到早排好，同一台机器上先收最晚开始的。
     */
    static List<Borrowed> choose(int need, List<Free> free, List<Borrowed> borrowed) {
        List<Borrowed> best = List.of();
        for (Free w : free) {
            if (w.free() >= need) {
                return List.of();       // 刚好有机器空出来了，不用收
            }
            Map<Long, Integer> over = new HashMap<>();
            int have = w.free();
            List<Borrowed> picked = new ArrayList<>();
            for (Borrowed b : borrowed) {
                if (have >= need) {
                    break;
                }
                int left = over.computeIfAbsent(b.userId(), u -> b.used() - b.maxGpu());
                if (b.workerId().equals(w.workerId()) && left > 0) {
                    picked.add(b);
                    have += b.gpuNeed();
                    over.put(b.userId(), left - b.gpuNeed());
                }
            }
            if (have >= need && !picked.isEmpty() && (best.isEmpty() || gpus(picked) < gpus(best))) {
                best = picked;
            }
        }
        return best;
    }

    private static int gpus(List<Borrowed> list) {
        return list.stream().mapToInt(Borrowed::gpuNeed).sum();
    }
}
