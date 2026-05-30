CREATE TABLE IF NOT EXISTS task (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    task_name VARCHAR(255),
    create_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    start_time TIMESTAMP,
    finish_time TIMESTAMP,
    task_type VARCHAR(50),
    task_status VARCHAR(50),
    task_param TEXT
);

INSERT INTO task (id, task_name, task_type, task_status, task_param) VALUES (1, 'Session Analyze Task', 'session', 'success', '{\"startTime\":\"2024-01-01\",\"endTime\":\"2024-12-31\",\"startAge\":0,\"endAge\":100}');
