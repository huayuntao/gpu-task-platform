-- 长期运行才会遇到的两种情况：训练卡住不动；消息处理不了，进了死信队列

ALTER TABLE script
    ADD COLUMN idle_limit_s INT NOT NULL DEFAULT 1800 COMMENT '多久没有新输出算卡住，0 表示不管';

-- 给管理员的通知和某个任务没有关系
ALTER TABLE notification
    MODIFY COLUMN task_id BIGINT NULL;
