package com.jobprep.gputask.task;

import java.time.LocalDateTime;

/** task 表的一行，另外带上列表页要显示的名字。 */
public record Task(Long id, Long userId, String submitNo, Long scriptId, String params, Integer gpuNeed,
        Integer priority, String status, Integer attempt, Long workerId, Boolean cancelRequested,
        LocalDateTime nextRunAt, LocalDateTime createdAt, LocalDateTime startedAt, LocalDateTime finishedAt,
        String userName, String scriptName, String workerName, Long batchId, String note,
        Long runId, Integer runStep) {

    public static final String WAITING = "WAITING";

    public static final String RUNNING = "RUNNING";

    public static final String SUCCESS = "SUCCESS";

    public static final String FAILED = "FAILED";

    public static final String CANCELLED = "CANCELLED";

    /** 搜索时资源超出范围，没有跑。 */
    public static final String SKIPPED = "SKIPPED";

    /** 搜索时明显落后，提前停了。 */
    public static final String PRUNED = "PRUNED";
}
