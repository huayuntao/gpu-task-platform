-- 第十步：标注。一次标注针对一个数据版本，按文件顺序切成小段；一段由一个人领走、改框、提交，再由另一个人审核
CREATE TABLE label_job (
    id         BIGINT      NOT NULL AUTO_INCREMENT PRIMARY KEY,
    user_id    BIGINT      NOT NULL,
    submit_no  VARCHAR(64) NOT NULL COMMENT '提交编号，防止重复创建',
    name       VARCHAR(50) NOT NULL COMMENT '发布以后的数据名',
    dataset_id BIGINT      NOT NULL COMMENT '给哪个数据版本做标注',
    images     INT         NOT NULL COMMENT '一共几张图',
    clip_size  INT         NOT NULL COMMENT '每段几张',
    total      INT         NOT NULL COMMENT '一共几段',
    accepted   INT         NOT NULL DEFAULT 0 COMMENT '通过了几段。和 total 相等时发布',
    status     VARCHAR(12) NOT NULL DEFAULT 'PREPARING' COMMENT 'PREPARING 预标注中 / LABELING / PUBLISHING 导出中 / DONE / CANCELLED',
    width      INT         NOT NULL DEFAULT 0,
    height     INT         NOT NULL DEFAULT 0,
    model      VARCHAR(50) NULL COMMENT '预标注用的模型',
    created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    UNIQUE KEY uk_label_submit (user_id, submit_no)
) DEFAULT CHARSET = utf8mb4;

CREATE TABLE label_clip (
    id           BIGINT       NOT NULL AUTO_INCREMENT PRIMARY KEY,
    job_id       BIGINT       NOT NULL,
    seq          INT          NOT NULL COMMENT '第几段，从 1 开始',
    from_no      INT          NOT NULL COMMENT '从第几张图开始，从 0 数',
    to_no        INT          NOT NULL COMMENT '到第几张为止，不含',
    status       VARCHAR(12)  NOT NULL DEFAULT 'WAITING' COMMENT 'WAITING / LABELING / SUBMITTED / REVIEWING / ACCEPTED / CANCELLED',
    holder_id    BIGINT       NULL COMMENT '现在在谁手里。唯一索引保证一个人同时只拿一段',
    hold_until   DATETIME(3)  NULL COMMENT '过了这个时间没保存就收回',
    version      INT          NOT NULL DEFAULT 0 COMMENT '每次改动加 1，保存时要带上',
    round        INT          NOT NULL DEFAULT 1 COMMENT '第几轮，被退回就加 1',
    labeler_id   BIGINT       NULL COMMENT '谁标的，不能审核自己标的',
    reviewer_id  BIGINT       NULL COMMENT '谁通过的',
    prefer_until DATETIME(3)  NULL COMMENT '被退回后，这之前只让原来的人领',
    note         VARCHAR(200) NULL COMMENT '为什么退回',
    UNIQUE KEY uk_clip_seq (job_id, seq),
    UNIQUE KEY uk_clip_holder (holder_id),
    KEY idx_clip_claim (job_id, status, id),
    KEY idx_clip_labeler (labeler_id, status),
    KEY idx_clip_hold (hold_until)
) DEFAULT CHARSET = utf8mb4;

-- 一段的框存成一个 JSON：总是整段读、整段写，没有按单张图查询的需要
CREATE TABLE label_result (
    clip_id    BIGINT      NOT NULL,
    round      INT         NOT NULL,
    source     VARCHAR(6)  NOT NULL COMMENT 'MODEL 模型画的 / HUMAN 人提交的',
    user_id    BIGINT      NULL,
    boxes      JSON        NOT NULL COMMENT '每张图一个：[左, 上, 右, 下]，没有目标就是 null',
    updated_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    PRIMARY KEY (clip_id, round, source)
) DEFAULT CHARSET = utf8mb4;

-- 预标注和导出都是不用显卡的普通任务。唯一索引保证同一步不会有两个
ALTER TABLE task
    ADD COLUMN label_job_id BIGINT NULL COMMENT '属于哪次标注',
    ADD COLUMN label_step   INT    NULL COMMENT '1 预标注，2 导出',
    ADD UNIQUE KEY uk_task_label (label_job_id, label_step);

-- 数据版本多了一种来历：在另一个版本上做标注
ALTER TABLE dataset_version
    MODIFY COLUMN run_id BIGINT NULL COMMENT '数据处理做出来的：制作方法就是这次处理的每一步和参数',
    ADD COLUMN parent_id    BIGINT NULL COMMENT '标注得到的：在哪个版本上标的',
    ADD COLUMN label_job_id BIGINT NULL COMMENT '标注得到的：哪次标注',
    ADD UNIQUE KEY uk_dataset_label (label_job_id);
