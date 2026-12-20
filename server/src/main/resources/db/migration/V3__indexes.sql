-- 压测（100 万行）之后补的两个索引

-- 每次领取都要看“有没有大任务等太久了”，没有这个索引时是全表扫描
ALTER TABLE task ADD KEY idx_task_big (status, gpu_need, queued_at);

-- 成员看自己的任务列表：按用户取，按编号倒序（索引末尾自带主键 id）
ALTER TABLE task ADD KEY idx_task_user (user_id);
