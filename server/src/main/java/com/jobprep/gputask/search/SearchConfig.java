package com.jobprep.gputask.search;

import com.fasterxml.jackson.databind.JsonNode;

/**
 * 一次搜索的设置，提交后不变。
 *
 * @param baseline    基准参数，第一组就跑它，资源上下限也按它算
 * @param space       搜索范围：{"width": {"values": [8, 16]}, "lr": {"min": 0.001, "max": 0.01, "log": true}}，其余参数用基准值
 * @param metric      看哪个指标
 * @param goal        max 越大越好 / min 越小越好
 * @param trials      一共跑几组，资源超出范围而跳过的不算
 * @param parallel    同时最多几组在排队或运行
 * @param minRatio    估算的资源不能低于基准的多少倍；为空表示不检查
 * @param maxRatio    不能高于基准的多少倍
 * @param pruneTrials 至少跑完几组，才开始提前停止落后的；为空表示都跑完
 * @param pruneSteps  每组至少跑几轮，才可能被提前停止
 */
public record SearchConfig(JsonNode baseline, JsonNode space, String metric, String goal, int trials, int parallel,
        Double minRatio, Double maxRatio, Integer pruneTrials, Integer pruneSteps) {

    public boolean maximize() {
        return goal.equals("max");
    }
}
