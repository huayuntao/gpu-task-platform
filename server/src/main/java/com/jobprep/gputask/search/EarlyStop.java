package com.jobprep.gputask.search;

import java.util.List;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.jobprep.gputask.search.SearchMapper.Search;
import com.jobprep.gputask.task.PointMapper;
import com.jobprep.gputask.task.PointMapper.Point;
import com.jobprep.gputask.task.TaskMapper;
import org.springframework.stereotype.Component;

/**
 * 保存中间指标，并让明显落后的任务提前停下，把显卡让出来。
 * 规则和 Optuna 的 MedianPruner 相同：到这一轮为止的最好成绩，比“跑完的那些组在同一轮的中位数”还差，就停。
 */
@Component
public class EarlyStop {

    private final PointMapper points;

    private final SearchMapper searches;

    private final TaskMapper tasks;

    private final ObjectMapper om;

    public EarlyStop(PointMapper points, SearchMapper searches, TaskMapper tasks, ObjectMapper om) {
        this.points = points;
        this.searches = searches;
        this.tasks = tasks;
        this.om = om;
    }

    /** received 按轮次从小到大。只判断最后一轮：执行机 5 秒报一次，中间几轮没必要补判。 */
    public void saveAndCheck(long taskId, int attempt, List<Point> received) {
        points.save(taskId, received);
        Search search = searches.runningByTask(taskId);
        if (search == null) {
            return;
        }
        SearchConfig c = read(search.config(), SearchConfig.class);
        int step = received.get(received.size() - 1).step();
        if (c.pruneTrials() == null || step < c.pruneSteps()) {
            return;
        }
        List<Double> peers = values(points.finishedPeers(search.batchId(), step), c.metric());
        List<Double> mine = values(points.upTo(taskId, step), c.metric());
        if (peers.size() < c.pruneTrials() || mine.isEmpty()) {
            return;
        }
        if (behind(mine, peers, c.maximize())) {
            tasks.requestPrune(taskId, attempt, "到第 %d 轮最好是 %.4g，跑完的 %d 组同一轮的中位数是 %.4g"
                    .formatted(step, best(mine, c.maximize()), peers.size(), median(peers)));
        }
    }

    /** 两个列表都从小到大排好。 */
    static boolean behind(List<Double> mine, List<Double> peers, boolean maximize) {
        double best = best(mine, maximize);
        return maximize ? best < median(peers) : best > median(peers);
    }

    private static double best(List<Double> sorted, boolean maximize) {
        return maximize ? sorted.get(sorted.size() - 1) : sorted.get(0);
    }

    /** 从小到大排好。 */
    private List<Double> values(List<Point> rows, String metric) {
        return rows.stream().map(p -> read(p.metrics(), JsonNode.class).get(metric)).filter(v -> v != null)
                .map(JsonNode::asDouble).sorted().toList();
    }

    private static double median(List<Double> sorted) {
        int n = sorted.size();
        return (sorted.get((n - 1) / 2) + sorted.get(n / 2)) / 2;
    }

    private <T> T read(String json, Class<T> type) {
        try {
            return om.readValue(json, type);
        }
        catch (JsonProcessingException e) {
            throw new IllegalStateException("数据库里的 JSON 格式不正确", e);
        }
    }
}
