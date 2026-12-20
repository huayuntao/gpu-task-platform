package com.jobprep.gputask.batch;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * 多指标排名：每个指标单独排一次名次，再把名次加起来，和越小越靠前。
 * 指标的单位不同（PSNR 是 dB，耗时是毫秒），不能直接相加，名次可以。
 */
public final class Ranking {

    /** 一个任务在每个指标上的名次，以及名次之和。 */
    public record Ranks(Map<String, Integer> byMetric, int sum) {
    }

    private Ranking() {
    }

    /**
     * @param metrics    任务编号 → 指标值
     * @param directions 指标名 → max 越大越好 / min 越小越好
     * @return 只包含指标齐全的任务：少一个指标就少加一个名次，反而会排到前面
     */
    public static Map<Long, Ranks> of(Map<Long, Map<String, Double>> metrics, Map<String, String> directions) {
        List<Long> complete = metrics.entrySet().stream()
                .filter(e -> e.getValue().keySet().containsAll(directions.keySet())).map(Map.Entry::getKey).toList();
        Map<Long, Ranks> out = new HashMap<>();
        if (directions.isEmpty()) {
            return out;
        }
        for (Long id : complete) {
            Map<String, Integer> ranks = new HashMap<>();
            directions.forEach((name, direction) -> {
                double mine = metrics.get(id).get(name);
                // 名次 = 比我好的有几个 + 1，所以数值相同，名次也相同
                long better = complete.stream().filter(other -> !Objects.equals(other, id)).filter(other -> {
                    double v = metrics.get(other).get(name);
                    return direction.equals("min") ? v < mine : v > mine;
                }).count();
                ranks.put(name, (int) better + 1);
            });
            out.put(id, new Ranks(ranks, ranks.values().stream().mapToInt(Integer::intValue).sum()));
        }
        return out;
    }
}
