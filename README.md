# Snowflake-OrdersSales

# CREATE PYTHON VIRTUAL ENV

- python -m venv .venv
- .\.venv\Scripts\Activate.ps1
- Set-ExecutionPolicy -ExecutionPolicy RemoteSigned -Scope CurrentUser
- Set-ExecutionPolicy -ExecutionPolicy Bypass -Scope Process
.\.venv\Scripts\Activate.ps1

# GIT COMMNDS

1. Push the latest changes to DEV branch
- git branch
- git add .
- git commit -m "Updated DEV branch code"
- git push origin DEV

2. Pull the latest changes from DEV branch
- git pull origin DEV