@echo off
REM Build script for Raft implementation (Windows)

echo Building Raft implementation...

REM Create output directory
if not exist out mkdir out

REM Compile Java files
javac -d out src\main\java\raft\*.java

if %errorlevel% equ 0 (
    echo Build successful!
    echo.
    echo To run the demo:
    echo   java -cp out raft.RaftDemo
) else (
    echo Build failed!
    exit /b 1
)

