package com.jobprep.gputask.event;

/** 消息内容只放编号，详情由接收方自己查，避免拿到过时的数据。 */
public record TaskEvent(long taskId, int attempt) {
}
