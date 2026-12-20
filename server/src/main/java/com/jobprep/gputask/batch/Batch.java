package com.jobprep.gputask.batch;

import java.time.LocalDateTime;

/** 一批任务，带上每种状态各有几个。searchStatus 不为空说明这是一次搜索，任务会边跑边加。 */
public record Batch(Long id, Long userId, Long scriptId, String params, Integer gpuNeed, LocalDateTime createdAt,
        String userName, String scriptName, String scriptMetrics, Integer total, Integer waiting, Integer running,
        Integer success, Integer failed, Integer cancelled, Integer skipped, Integer pruned, String searchStatus) {
}
