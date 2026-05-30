@echo off
REM 用户行为分析平台启动脚本 (Windows版本)

echo ========================================
echo 用户行为分析平台启动脚本
echo ========================================

REM 检查Java环境
echo [1/5] 检查Java环境...
java -version >nul 2>&1
if %errorlevel% neq 0 (
    echo 错误: 未找到Java环境，请先安装JDK 1.6+
    pause
    exit /b 1
)
echo Java环境检查通过

REM 检查Maven环境
echo [2/5] 检查Maven环境...
mvn -version >nul 2>&1
if %errorlevel% neq 0 (
    echo 错误: 未找到Maven环境，请先安装Maven 3.0+
    pause
    exit /b 1
)
echo Maven环境检查通过

REM 检查配置文件
echo [3/5] 检查配置文件...
if not exist "src\main\resources\conf.properties" (
    echo 错误: 配置文件不存在，请从deploy/conf.properties.template复制并配置
    pause
    exit /b 1
)
echo 配置文件检查通过

REM 编译项目
echo [4/5] 编译项目...
call mvn clean package -DskipTests
if %errorlevel% neq 0 (
    echo 错误: 项目编译失败
    pause
    exit /b 1
)
echo 项目编译成功

REM 运行项目
echo [5/5] 启动应用程序...
echo.
echo ========================================
echo 应用程序正在启动...
echo ========================================
echo.

REM 检查JAR文件是否存在
if not exist "target\UserActionAnalyzePlatform-1.0-SNAPSHOT-jar-with-dependencies.jar" (
    echo 错误: JAR文件不存在，请检查编译结果
    pause
    exit /b 1
)

REM 运行应用程序
java -cp "target\UserActionAnalyzePlatform-1.0-SNAPSHOT-jar-with-dependencies.jar" cn.edu.hust.session.UserVisitAnalyze %1

if %errorlevel% neq 0 (
    echo.
    echo 错误: 应用程序运行失败
    pause
    exit /b 1
)

echo.
echo ========================================
echo 应用程序运行完成
echo ========================================
pause