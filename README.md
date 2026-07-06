# Silver Computing Machine — AI-Assisted ETL Pipeline

This repository contains a production-grade, AI-assisted ETL pipeline with Snowflake integration (OAuth 2.0 PKCE), data validation, unit tests, and GitHub Actions CI/CD.

## 📁 Project Structure
- `day02/etl-windsurf-lab/`: Contains the core ETL logic.
  - `etl.py`: Main pipeline script (Extract, Validate, Transform, Load).
  - `config.json`: Configuration settings.
  - `snowflake_oauth.py`: Snowflake OAuth 2.0 PKCE implementation.
  - `test_etl.py`: Unit test suite.
  - `requirements.txt`: Python dependencies.
- `.github/workflows/etl-ci.yml`: GitHub Actions CI/CD workflow.

## 🚀 Getting Started

### 1. Installation
```bash
pip install -r day02/etl-windsurf-lab/requirements.txt
```

### 2. Run the Pipeline
```bash
cd day02/etl-windsurf-lab
python etl.py
```

### 3. Run Tests
```bash
python test_etl.py
```

## 🔄 CI/CD
This project uses **GitHub Actions** for Continuous Integration. On every push to `main`, the workflow:
1. Sets up a Python environment.
2. Installs dependencies.
3. Executes the ETL pipeline.
4. Runs the test suite to ensure everything is working correctly.

## ❄️ Snowflake Integration
The pipeline is designed to work with Snowflake using OAuth 2.0. Credentials can be configured in `config.json`.
