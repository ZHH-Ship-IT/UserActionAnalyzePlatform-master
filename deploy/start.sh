#!/bin/bash

# 用户行为分析平台启动脚本 (Linux/Mac版本)

echo "========================================"
echo "用户行为分析平台启动脚本"
echo "========================================"

# 检查Java环境
echo "[1/5] 检查Java环境..."
if ! command -v java &> /dev/null; then
    echo "错误: 未找到Java环境，请先安装JDK 1.6+"
    exit 1
fi
echo "Java环境检查通过"

# 检查Maven环境
echo "[2/5] 检查Maven环境..."
if ! command -v mvn &> /dev/null; then
    echo "错误: 未找到Maven环境，请先安装Maven 3.0+"
    exit 1
fi
echo "Maven环境检查通过"

# 检查配置文件
echo "[3/5] 检查配置文件..."
if [ ! -f "src/main/resources/conf.properties" ]; then
    echo "错误: 配置文件不存在，请从deploy/conf.properties.template复制并配置"
    exit 1
fi
echo "配置文件检查通过"

# 编译项目
echo "[4/5] 编译项目..."
mvn clean package -DskipTests
if [ $? -ne 0 ]; then
    echo "错误: 项目编译失败"
    exit 1
fi
echo "项目编译成功"

# 运行项目
echo "[5/5] 启动应用程序..."
echo ""
echo "========================================"
echo "应用程序正在启动..."
echo "========================================"
echo ""

# 检查JAR文件是否存在
if [ ! -f "target/UserActionAnalyzePlatform-1.0-SNAPSHOT-jar-with-dependencies.jar" ]; then
    echo "错误: JAR文件不存在，请检查编译结果"
    exit 1
fi

# 运行应用程序
java -cp "target/UserActionAnalyzePlatform-1.0-SNAPSHOT-jar-with-dependencies.jar" cn.edu.hust.session.UserVisitAnalyze "$1"

if [ $? -ne 0 ]; then
    echo ""
    echo "错误: 应用程序运行失败"
    exit 1
fi

echo ""
echo "========================================"
echo "应用程序运行完成"
echo "========================================"