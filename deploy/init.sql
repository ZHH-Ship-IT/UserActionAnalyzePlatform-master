-- 创建数据库
CREATE DATABASE IF NOT EXISTS BigDataPlatm DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

USE BigDataPlatm;

-- 任务表
CREATE TABLE IF NOT EXISTS task (
    task_id BIGINT PRIMARY KEY AUTO_INCREMENT COMMENT '任务ID',
    task_name VARCHAR(100) NOT NULL COMMENT '任务名称',
    create_time VARCHAR(50) COMMENT '创建时间',
    start_time VARCHAR(50) COMMENT '开始时间',
    finish_time VARCHAR(50) COMMENT '完成时间',
    task_type VARCHAR(50) COMMENT '任务类型',
    task_status VARCHAR(50) COMMENT '任务状态',
    task_param TEXT COMMENT '任务参数(JSON格式)',
    INDEX idx_task_status (task_status),
    INDEX idx_create_time (create_time)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='任务信息表';

-- 会话聚合统计表
CREATE TABLE IF NOT EXISTS session_aggr_stat (
    task_id BIGINT COMMENT '任务ID',
    session_count INT COMMENT '会话总数',
    visit_length_1s_3s INT COMMENT '访问时长1-3秒',
    visit_length_4s_6s INT COMMENT '访问时长4-6秒',
    visit_length_7s_9s INT COMMENT '访问时长7-9秒',
    visit_length_10s_30s INT COMMENT '访问时长10-30秒',
    visit_length_30s_60s INT COMMENT '访问时长30-60秒',
    visit_length_1m_3m INT COMMENT '访问时长1-3分钟',
    visit_length_3m_10m INT COMMENT '访问时长3-10分钟',
    visit_length_10m_30m INT COMMENT '访问时长10-30分钟',
    visit_length_30m INT COMMENT '访问时长30分钟以上',
    step_length_1_3 INT COMMENT '访问步长1-3',
    step_length_4_6 INT COMMENT '访问步长4-6',
    step_length_7_9 INT COMMENT '访问步长7-9',
    step_length_10_30 INT COMMENT '访问步长10-30',
    step_length_30_60 INT COMMENT '访问步长30-60',
    step_length_60 INT COMMENT '访问步长60以上',
    PRIMARY KEY (task_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='会话聚合统计表';

-- 随机会话抽取表
CREATE TABLE IF NOT EXISTS session_random_extract (
    task_id BIGINT COMMENT '任务ID',
    session_id VARCHAR(50) COMMENT '会话ID',
    start_time VARCHAR(50) COMMENT '开始时间',
    search_keywords VARCHAR(200) COMMENT '搜索关键词',
    click_category_ids VARCHAR(200) COMMENT '点击品类ID',
    INDEX idx_task_id (task_id),
    INDEX idx_session_id (session_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='随机会话抽取表';

-- Top10热门品类表
CREATE TABLE IF NOT EXISTS top10_category (
    task_id BIGINT COMMENT '任务ID',
    category_id BIGINT COMMENT '品类ID',
    click_count INT COMMENT '点击次数',
    order_count INT COMMENT '下单次数',
    pay_count INT COMMENT '支付次数',
    PRIMARY KEY (task_id, category_id),
    INDEX idx_task_id (task_id),
    INDEX idx_click_count (click_count)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='Top10热门品类表';

-- Top10品类会话表
CREATE TABLE IF NOT EXISTS top10_category_session (
    task_id BIGINT COMMENT '任务ID',
    category_id BIGINT COMMENT '品类ID',
    session_id VARCHAR(50) COMMENT '会话ID',
    click_count INT COMMENT '点击次数',
    INDEX idx_task_id (task_id),
    INDEX idx_category_id (category_id),
    INDEX idx_session_id (session_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='Top10品类会话表';

-- 插入测试任务数据
INSERT INTO task (task_name, create_time, start_time, finish_time, task_type, task_status, task_param) VALUES 
('用户行为分析测试任务', '2026-05-28 10:00:00', NULL, NULL, 'session_analyze', 'pending', '{"startDate":"2026-05-01","endDate":"2026-05-28","startAge":"18","endAge":"60","professionals":"professional1,professional2","cities":"city1,city2","sex":"male","searchKeywords":"火锅,蛋糕","clickCategoryIds":"1,2,3"}');