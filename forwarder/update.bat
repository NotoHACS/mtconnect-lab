@echo off
setlocal EnableDelayedExpansion

:: update.bat — download the latest mtconnect-forwarder-x86.exe from GitHub releases.
:: Run this from the folder where you keep the forwarder.

set "REPO=NotoHACS/mtconnect-lab"
set "TARGET=mtconnect-forwarder-x86.exe"
set "URL=https://github.com/%REPO%/releases/download/latest/%TARGET%"

echo Downloading latest %TARGET%...

:: Use PowerShell because Windows does not ship curl.exe on older builds.
powershell -NoProfile -ExecutionPolicy Bypass -Command "try { Invoke-WebRequest -Uri '%URL%' -OutFile '%TARGET%.tmp' -UseBasicParsing } catch { exit 1 }"

if not exist "%TARGET%.tmp" (
    echo Download failed. Check internet connection or the release page:
    echo https://github.com/%REPO%/releases/tag/latest
    exit /b 1
)

:: Back up the current exe
if exist "%TARGET%" (
    move /Y "%TARGET%" "%TARGET%.old" >nul
    echo Backed up old %TARGET% to %TARGET%.old
)

move /Y "%TARGET%.tmp" "%TARGET%" >nul
if %ERRORLEVEL% NEQ 0 (
    echo Failed to replace %TARGET%.
    if exist "%TARGET%.old" (
        move /Y "%TARGET%.old" "%TARGET%" >nul
        echo Restored old version.
    )
    exit /b 1
)

:: Clean up old backup on success
del /F /Q "%TARGET%.old" 2>nul

echo Updated to latest %TARGET%.
echo.
echo You can now run:
echo   .\%TARGET% --agent-url http://localhost:5000 --lab-url https://mtconnect-lab.fehustn.cc --machine-id cnc12 --api-key *** --interval 5
