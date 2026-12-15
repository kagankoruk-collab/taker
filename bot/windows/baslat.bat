@echo off
rem Taker · Donus alarm botu — Windows'ta calistirma
rem Bu dosyayi bir klasore koyup cift tiklayin. Pencere acik kaldigi surece bot calisir.
chcp 65001 >nul
cd /d "%~dp0"
set KAYNAK=https://raw.githubusercontent.com/kagankoruk-collab/taker/main/bot/bot.py

where python >nul 2>nul && (set PY=python) || (set PY=py)
%PY% -m pip install --quiet --disable-pip-version-check requests

if not exist bot.py powershell -NoProfile -Command "Invoke-WebRequest -UseBasicParsing '%KAYNAK%' -OutFile 'bot.py'"
if not exist ayarlar.json %PY% bot.py --kur

:dongu
rem her baslangicta GitHub'daki son surumu indir (bozuksa eskisiyle devam et)
powershell -NoProfile -Command "try { Invoke-WebRequest -UseBasicParsing '%KAYNAK%' -OutFile 'bot.py.yeni' } catch {}"
if exist bot.py.yeni (
  %PY% -m py_compile bot.py.yeni && move /y bot.py.yeni bot.py >nul
  if exist bot.py.yeni del bot.py.yeni
)
%PY% bot.py
echo Bot durdu, 10 saniye sonra yeniden baslatiliyor...
timeout /t 10 >nul
goto dongu
