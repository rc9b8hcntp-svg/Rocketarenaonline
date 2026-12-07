@echo off
setlocal
cd /d "%~dp0"

REM Revient au commit precedent sur la branche courante.
REM Le commit actuel est conserve dans une branche de sauvegarde.

git rev-parse --is-inside-work-tree >nul 2>&1
if errorlevel 1 (
    echo Erreur : ce fichier doit etre place dans un depot Git.
    pause
    exit /b 1
)

git symbolic-ref --quiet HEAD >nul 2>&1
if errorlevel 1 (
    echo Erreur : HEAD est detache. Placez-vous sur une branche avant de continuer.
    pause
    exit /b 1
)

set "DIRTY="
for /f "delims=" %%A in ('git status --porcelain') do set "DIRTY=1"
if defined DIRTY (
    echo Erreur : le depot contient des changements non valides ou non suivis.
    echo Enregistrez-les ou mettez-les de cote avant de lancer ce script.
    pause
    exit /b 1
)

git rev-parse --verify HEAD~1 >nul 2>&1
if errorlevel 1 (
    echo Erreur : aucun commit precedent n'est disponible.
    pause
    exit /b 1
)

echo Attention : cette operation remplacera le commit courant local par son parent.
echo Une branche de sauvegarde sera creee. Aucun changement ne sera pousse sur GitHub.
set /p "CONFIRM=Continuer ? (O/N) : "
if /i not "%CONFIRM%"=="O" (
    echo Operation annulee.
    exit /b 0
)

:choose_backup
set "BACKUP=backup-avant-retour-%RANDOM%-%RANDOM%"
git show-ref --verify --quiet "refs/heads/%BACKUP%"
if not errorlevel 1 goto choose_backup

git branch "%BACKUP%" HEAD
if errorlevel 1 (
    echo Erreur : impossible de creer la branche de sauvegarde.
    pause
    exit /b 1
)

git reset --hard HEAD~1
if errorlevel 1 (
    echo Erreur : la remise en arriere a echoue.
    echo Le commit initial est conserve dans la branche %BACKUP%.
    pause
    exit /b 1
)

echo Retour effectue. Le commit precedent est maintenant actif.
echo Le commit initial est conserve dans la branche : %BACKUP%
pause
