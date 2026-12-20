package com.jobprep.gputask.task;

import java.time.LocalDateTime;

/** 一次执行的记录。endedAt 为空说明还在执行；失败原因由 analysis 包稍后补上。 */
public record Attempt(Long taskId, Integer attempt, Long workerId, String workerName, LocalDateTime startedAt,
        LocalDateTime endedAt, Integer exitCode, String logTail, String failReason, String advice, String analyzedBy,
        String metrics, String command, String codeHash) {
}
