CREATE DATABASE IF NOT EXISTS BigDataPlatm DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
USE BigDataPlatm;

CREATE TABLE IF NOT EXISTS task (
    task_id BIGINT PRIMARY KEY AUTO_INCREMENT,
    task_name VARCHAR(100) NOT NULL,
    create_time VARCHAR(50),
    start_time VARCHAR(50),
    finish_time VARCHAR(50),
    task_type VARCHAR(50),
    task_status VARCHAR(50),
    task_param TEXT,
    INDEX idx_task_status (task_status),
    INDEX idx_create_time (create_time)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS session_aggr_stat (
    task_id BIGINT,
    session_count INT,
    visit_length_1s_3s INT,
    visit_length_4s_6s INT,
    visit_length_7s_9s INT,
    visit_length_10s_30s INT,
    visit_length_30s_60s INT,
    visit_length_1m_3m INT,
    visit_length_3m_10m INT,
    visit_length_10m_30m INT,
    visit_length_30m INT,
    step_length_1_3 INT,
    step_length_4_6 INT,
    step_length_7_9 INT,
    step_length_10_30 INT,
    step_length_30_60 INT,
    step_length_60 INT,
    PRIMARY KEY (task_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS session_random_extract (
    task_id BIGINT,
    session_id VARCHAR(50),
    start_time VARCHAR(50),
    search_keywords VARCHAR(200),
    click_category_ids VARCHAR(200),
    INDEX idx_task_id (task_id),
    INDEX idx_session_id (session_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS top10_category (
    task_id BIGINT,
    category_id BIGINT,
    click_count INT,
    order_count INT,
    pay_count INT,
    PRIMARY KEY (task_id, category_id),
    INDEX idx_task_id (task_id),
    INDEX idx_click_count (click_count)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS top10_category_session (
    task_id BIGINT,
    category_id BIGINT,
    session_id VARCHAR(50),
    click_count INT,
    INDEX idx_task_id (task_id),
    INDEX idx_category_id (category_id),
    INDEX idx_session_id (session_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

INSERT INTO task (task_name, create_time, start_time, finish_time, task_type, task_status, task_param) VALUES 
('UserActionAnalysisTest', '2026-05-28 10:00:00', NULL, NULL, 'session_analyze', 'pending', '{"startDate":"2026-05-01","endDate":"2026-05-28","startAge":"18","endAge":"60","professionals":"professional1","cities":"city1","sex":"male","searchKeywords":"火锅","clickCategoryIds":"1"}');