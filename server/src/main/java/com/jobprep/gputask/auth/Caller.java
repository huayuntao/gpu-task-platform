package com.jobprep.gputask.auth;

/** 当前请求是谁发的。成员和执行机用不同的令牌，互相不能冒充。 */
public record Caller(long id, String name, boolean admin, int maxGpu) {
}
