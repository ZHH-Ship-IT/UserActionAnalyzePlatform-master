# 用户行为分析平台部署指南

## 环境要求

### 必需软件
- **JDK**: 1.6 或更高版本
- **Maven**: 3.0 或更高版本
- **MySQL**: 5.5 或更高版本
- **Spark**: 1.5.1 (本地模式可选，集群模式必需)

### 系统要求
- **操作系统**: Windows/Linux/MacOS
- **内存**: 至少 4GB RAM
- **磁盘空间**: 至少 10GB 可用空间

## 部署步骤

### 第一步：安装必需软件

#### 1. 安装JDK
```bash
# 检查Java版本
java -version

# 如果未安装，请下载并安装JDK 1.6+
```

#### 2. 安装Maven
```bash
# 检查Maven版本
mvn -version

# 如果未安装，请从 https://maven.apache.org/download.cgi 下载
```

#### 3. 安装MySQL
```bash
# 检查MySQL版本
mysql --version

# 如果未安装，请从 https://dev.mysql.com/downloads/mysql/ 下载
```

### 第二步：配置数据库

#### 1. 创建数据库
```bash
# 登录MySQL
mysql -u root -p

# 执行初始化脚本
source deploy/init.sql
```

或者直接在命令行执行：
```bash
mysql -u root -p < deploy/init.sql
```

#### 2. 验证数据库创建
```sql
USE BigDataPlatm;
SHOW TABLES;
```

应该看到以下表：
- task
- session_aggr_stat
- session_random_extract
- top10_category
- top10_category_session

### 第三步：配置项目

#### 1. 修改配置文件
复制配置模板并修改：
```bash
# 复制配置模板
cp deploy/conf.properties.template src/main/resources/conf.properties

# 编辑配置文件
# 根据你的MySQL配置修改以下参数：
# - jdbc.url: 修改为你的MySQL地址和端口
# - jdbc.username: 修改为你的MySQL用户名
# - jdbc.password: 修改为你的MySQL密码
# - spark.local: 本地模式设为true，集群模式设为false
```

配置文件示例：
```properties
jdbc.driver=com.mysql.jdbc.Driver
jdbc.url=jdbc:mysql://localhost:3306/BigDataPlatm?useUnicode=true&characterEncoding=UTF-8
jdbc.username=root
jdbc.password=your_password
jdbc.active=20
spark.local=true
```

### 第四步：编译项目

#### 1. 使用Maven编译
```bash
# 进入项目根目录
cd UserActionAnalyzePlatform-master

# 清理并编译
mvn clean compile

# 打包项目
mvn package
```

#### 2. 验证编译结果
编译成功后，在 `target` 目录下应该生成：
- `UserActionAnalyzePlatform-1.0-SNAPSHOT.jar`
- `UserActionAnalyzePlatform-1.0-SNAPSHOT-jar-with-dependencies.jar`

### 第五步：运行项目

#### 本地模式运行

1. **直接运行Main类**
```bash
# 使用Maven运行
mvn exec:java -Dexec.mainClass="cn.edu.hust.session.UserVisitAnalyze"
```

2. **使用JAR包运行**
```bash
# 运行包含依赖的JAR包
java -cp target/UserActionAnalyzePlatform-1.0-SNAPSHOT-jar-with-dependencies.jar cn.edu.hust.session.UserVisitAnalyze 1
```

#### 集群模式运行

1. **修改配置文件**
```properties
spark.local=false
```

2. **提交到Spark集群**
```bash
spark-submit \
  --class cn.edu.hust.session.UserVisitAnalyze \
  --master spark://your-spark-master:7077 \
  --executor-memory 2G \
  --total-executor-cores 2 \
  target/UserActionAnalyzePlatform-1.0-SNAPSHOT-jar-with-dependencies.jar \
  1
```

### 第六步：验证部署

#### 1. 检查日志输出
程序运行时应该看到类似输出：
```
Mock data generated successfully
Task loaded: task_id=1
Session analysis started
...
```

#### 2. 检查数据库结果
```sql
USE BigDataPlatm;

-- 检查任务状态
SELECT * FROM task WHERE task_id = 1;

-- 检查会话统计结果
SELECT * FROM session_aggr_stat WHERE task_id = 1;

-- 检查热门品类
SELECT * FROM top10_category WHERE task_id = 1;
```

## 常见问题解决

### 1. 数据库连接失败
**问题**: `java.sql.SQLException: Access denied for user`

**解决方案**:
- 检查MySQL用户名和密码是否正确
- 确保MySQL服务正在运行
- 检查防火墙设置

### 2. Spark内存不足
**问题**: `java.lang.OutOfMemoryError: Java heap space`

**解决方案**:
- 增加JVM内存：`-Xmx4g`
- 减少数据量或优化Spark配置

### 3. Maven依赖下载失败
**问题**: 依赖包下载速度慢或失败

**解决方案**:
- 配置国内Maven镜像源
- 使用VPN或代理

### 4. 编译错误
**问题**: Java版本不兼容

**解决方案**:
- 确保JDK版本为1.6+
- 检查JAVA_HOME环境变量

## 性能优化建议

### 1. 数据库优化
- 为常用查询字段添加索引
- 调整连接池大小
- 定期清理历史数据

### 2. Spark优化
- 增加executor内存和核心数
- 调整RDD持久化策略
- 减少shuffle操作

### 3. 代码优化
- 使用Accumulator减少RDD遍历
- 合理使用缓存
- 优化SQL查询

## 监控和维护

### 1. 日志监控
- 检查应用日志输出
- 监控Spark UI（集群模式）
- 监控数据库慢查询

### 2. 数据备份
- 定期备份数据库
- 备份配置文件
- 保留重要任务数据

### 3. 性能监控
- 监控任务执行时间
- 监控资源使用情况
- 定期分析性能瓶颈

## 扩展部署

### 1. 集群部署
- 配置Spark集群
- 部署HDFS存储
- 配置高可用

### 2. 实时处理
- 集成Kafka
- 使用Spark Streaming
- 实现实时数据分析

### 3. Web界面
- 开发管理界面
- 添加可视化功能
- 提供API接口

## 技术支持

如遇到问题，请检查：
1. 环境配置是否正确
2. 依赖包是否完整
3. 数据库连接是否正常
4. 日志文件中的错误信息

## 附录

### A. 项目结构
```
UserActionAnalyzePlatform-master/
├── src/
│   ├── main/
│   │   ├── java/cn/edu/hust/
│   │   │   ├── constant/       # 常量定义
│   │   │   ├── conf/          # 配置管理
│   │   │   ├── dao/           # 数据访问层
│   │   │   ├── domain/        # 实体类
│   │   │   ├── jdbc/          # JDBC工具
│   │   │   ├── mockData/      # 模拟数据
│   │   │   ├── session/       # 会话分析
│   │   │   └── util/          # 工具类
│   │   └── resources/
│   │       └── conf.properties # 配置文件
│   └── test/                  # 测试代码
├── deploy/                    # 部署相关文件
│   ├── init.sql              # 数据库初始化脚本
│   └── conf.properties.template # 配置模板
├── pom.xml                   # Maven配置
└── README.md                 # 项目说明
```

### B. 主要功能模块
1. **会话分析**: 分析用户访问会话行为
2. **用户筛选**: 多维度用户条件筛选
3. **热门品类**: Top10热门品类统计
4. **随机抽样**: 会话数据随机抽取
5. **统计分析**: 访问时长和步长统计

### C. 配置参数说明
| 参数 | 说明 | 默认值 |
|------|------|--------|
| jdbc.driver | JDBC驱动类 | com.mysql.jdbc.Driver |
| jdbc.url | 数据库连接URL | - |
| jdbc.username | 数据库用户名 | root |
| jdbc.password | 数据库密码 | - |
| jdbc.active | 连接池大小 | 20 |
| spark.local | 本地模式标志 | true |