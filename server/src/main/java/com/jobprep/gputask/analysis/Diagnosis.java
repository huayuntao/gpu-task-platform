package com.jobprep.gputask.analysis;

/**
 * 失败原因。
 *
 * @param by        RULE 规则 / LLM 大模型
 * @param retryable 是不是过一会儿可能自己就好。只有规则能填 true，大模型的判断不会触发重试
 */
public record Diagnosis(String reason, String advice, String by, boolean retryable) {
}
