package com.jobprep.gputask.search;

import java.util.List;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.jobprep.gputask.batch.Batch;
import com.jobprep.gputask.batch.BatchMapper;
import com.jobprep.gputask.notice.NoticeMapper;
import com.jobprep.gputask.script.Script;
import com.jobprep.gputask.script.ScriptMapper;
import com.jobprep.gputask.search.SearchMapper.Counts;
import com.jobprep.gputask.search.SearchMapper.Search;
import com.jobprep.gputask.search.SearchMapper.Trial;
import com.jobprep.gputask.search.Suggester.Group;
import com.jobprep.gputask.task.Task;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * 每 2 秒看一遍正在进行的搜索：有空位就请 Optuna 推荐几组，加进去排队；名额用完、都结束了，就通知提交人。
 * 不用“任务结束”的消息来触发：推荐可能失败，定时检查能自己重试，也不用处理消息重复和乱序。
 */
@Component
public class SearchFiller {

    private static final Logger log = LoggerFactory.getLogger(SearchFiller.class);

    private static final int RETRY_SECONDS = 30;

    /** 一组都没成功、已经失败这么多组，多半是脚本有问题，再试也是浪费显卡。 */
    private static final int GIVE_UP_FAILURES = 5;

    private final SearchMapper searches;

    private final BatchMapper batches;

    private final ScriptMapper scripts;

    private final NoticeMapper notices;

    private final Suggester suggester;

    private final ObjectMapper om;

    private final TransactionTemplate tx;

    public SearchFiller(SearchMapper searches, BatchMapper batches, ScriptMapper scripts, NoticeMapper notices,
            Suggester suggester, ObjectMapper om, TransactionTemplate tx) {
        this.searches = searches;
        this.batches = batches;
        this.scripts = scripts;
        this.notices = notices;
        this.suggester = suggester;
        this.om = om;
        this.tx = tx;
    }

    @Scheduled(fixedDelayString = "${gputask.search-interval-ms}")
    public void tick() {
        for (long id : searches.due()) {
            if (searches.occupy(id, Suggester.TIMEOUT_SECONDS + RETRY_SECONDS) == 0) {
                continue;
            }
            try {
                advance(id);
                searches.release(id, 0);
            }
            catch (RuntimeException e) {
                log.warn("第 {} 批的搜索没能推进，{} 秒后再试", id, RETRY_SECONDS, e);
                searches.note(id, "推荐下一组参数时出错，平台会自动再试，详情看平台日志");
                searches.release(id, RETRY_SECONDS);
            }
        }
    }

    /** 看一次搜索：加新任务、结束，或者什么都不用做。 */
    public void advance(long id) {
        Search search = searches.find(id);
        SearchConfig config = parse(search.config(), SearchConfig.class);
        Counts c = searches.counts(id);
        if (c.active() == 0 && c.used() >= search.trials()) {
            finish(id, config);
            return;
        }
        int room = room(search, config, c);
        if (room <= 0) {
            return;
        }
        if (c.success() == 0 && c.failed() >= GIVE_UP_FAILURES) {
            stop(id, "前 " + c.failed() + " 组全部失败，不再继续，先检查脚本");
            return;
        }
        // 推荐要零点几秒到几秒，放在事务外面，不占着锁
        List<Group> groups = suggester.suggest(request(id, config, c, room));
        tx.executeWithoutResult(s -> add(id, config, groups));
    }

    /** 还能再加几组。 */
    private static int room(Search search, SearchConfig config, Counts c) {
        return Math.min(config.parallel() - c.active(), search.trials() - c.used());
    }

    /**
     * 推荐期间情况可能变了：用户取消了，或者另一份平台已经加过。所以先锁住这次搜索，再重新数一遍，只加还缺的。
     * 第一条语句必须是加锁的那条，原因和领取任务时先锁用户一样：先查再锁，数出来的可能是旧的。
     */
    private void add(long id, SearchConfig config, List<Group> groups) {
        Search search = searches.lock(id);
        if (!search.status().equals(Task.RUNNING)) {
            return;
        }
        Counts c = searches.counts(id);
        if (groups.stream().allMatch(g -> g.skipped() != null)) {
            searches.stopAt(id, c.used(), "找不到新的组合了：要么试过，要么资源超出范围");
        }
        else {
            searches.note(id, null);
        }
        int room = room(search, config, c);
        int number = c.total();
        for (Group g : groups) {
            if (g.skipped() == null && room-- <= 0) {
                break;
            }
            ObjectNode params = config.baseline().deepCopy();
            g.params().fields().forEachRemaining(e -> params.set(e.getKey(), e.getValue()));
            searches.addTrial(id, number++, params.toString(), g.skipped());
        }
    }

    private void stop(long id, String note) {
        tx.executeWithoutResult(s -> {
            searches.lock(id);
            searches.stopAt(id, searches.counts(id).used(), note);
        });
    }

    /** 给 suggest.py 的内容：范围、资源限制、已有的每一组参数和结果。 */
    private ObjectNode request(long id, SearchConfig config, Counts c, int count) {
        Script script = scripts.findById(batches.find(id).scriptId());
        ObjectNode out = om.valueToTree(config);
        out.put("count", count).put("seed", id * 1000 + c.total());      // 同样的历史总是推荐同样的参数，方便重现
        out.set("estimate", script.estimate() == null ? null : parse(script.estimate(), JsonNode.class));
        ArrayNode history = out.putArray("history");
        for (Trial t : searches.trials(id)) {
            ObjectNode one = history.addObject().put("status", t.status()).put("step", t.step());
            one.set("params", parse(t.params(), JsonNode.class));
            one.set("value", metric(t.metrics(), config));
            one.set("stepValue", metric(t.stepMetrics(), config));
        }
        return out;
    }

    private JsonNode metric(String metrics, SearchConfig config) {
        return metrics == null ? null : parse(metrics, JsonNode.class).get(config.metric());
    }

    private void finish(long id, SearchConfig config) {
        tx.executeWithoutResult(s -> {
            searches.lock(id);
            if (searches.end(id, "DONE") == 0) {
                return;
            }
            batches.markNotified(id, batches.progress(id).round());      // 通知由这里发，Notifier 不用再发
            BatchMapper.Row best = null;
            List<BatchMapper.Row> rows = batches.rows(id);
            for (BatchMapper.Row r : rows) {
                JsonNode v = r.status().equals(Task.SUCCESS) ? metric(r.metrics(), config) : null;
                if (v != null && (best == null || better(v, metric(best.metrics(), config), config))) {
                    best = r;
                }
            }
            String result = best == null ? "没有一组成功"
                    : "最好的是任务 " + best.taskId() + "，" + config.metric() + " = " + metric(best.metrics(), config);
            Batch b = batches.find(id);
            notices.insert(b.userId(), best == null ? rows.get(0).taskId() : best.taskId(), id,
                    "第 %d 批（%s）搜索结束：跑完 %d 组，提前停止 %d，失败 %d，跳过 %d。%s".formatted(id, b.scriptName(),
                            b.success(), b.pruned(), b.failed(), b.skipped(), result));
        });
    }

    private static boolean better(JsonNode a, JsonNode b, SearchConfig config) {
        return config.maximize() ? a.asDouble() > b.asDouble() : a.asDouble() < b.asDouble();
    }

    private <T> T parse(String json, Class<T> type) {
        try {
            return om.readValue(json, type);
        }
        catch (JsonProcessingException e) {
            throw new IllegalStateException("数据库里的 JSON 格式不正确", e);
        }
    }
}
