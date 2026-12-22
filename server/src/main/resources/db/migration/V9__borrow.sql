-- 借空卡：超出限额的人，可以先用别人没在用的卡；限额内的人要用时，平台把卡收回来，被收回的任务存好检查点重新排队，回来后接着训练

ALTER TABLE script
    ADD COLUMN resumable TINYINT(1) NOT NULL DEFAULT 0 COMMENT '会定期存检查点、重跑时能接着训练。只有这样的脚本能借卡：被收回时最多丢一个检查点间隔';

ALTER TABLE task
    ADD COLUMN preempt_at       DATETIME(3) NULL COMMENT '平台决定收回这次执行的时间；收回完成后清空',
    ADD COLUMN preempted        INT         NOT NULL DEFAULT 0 COMMENT '被收回过几次',
    ADD COLUMN resume_worker_id BIGINT      NULL COMMENT '上次被收回时在哪台执行机，检查点留在那里',
    ADD COLUMN resume_until     DATETIME(3) NULL COMMENT '这之前只让那台执行机领，好从检查点接着训练';
