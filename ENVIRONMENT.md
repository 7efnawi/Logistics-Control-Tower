# Team Development Environment Standard

> **Standard Runtime:** **Python 3.11.x** + **Java 17** (for PySpark) + **Virtual Environment (`.venv`)**

This document establishes the uniform development stack across all team members (**Nourhan / Person 1**, **Abdarhman / Person 2**, **Person 3**, **Person 4**, **Person 5**) to prevent version conflicts, worker crashes, and dependency mismatches.

---

## 1. The Standard Stack

| Technology | Standard Version | Why this version? |
|---|---|---|
| **Python** | **`3.11.x`** | **Mandatory:** PySpark 3.5.x and Delta Lake 3.2.0 on Windows/Linux frequently fail on Python 3.12+ (`Python worker exited unexpectedly`). 3.11 is the most stable across Simulator, Spark, and dbt. |
| **Java (JDK)** | **`17`** (LTS) | Spark 3.5 does not support Java 21+ (`JAVA_GATEWAY_EXITED`). Use Eclipse Temurin 17 or OpenJDK 17. |
| **PySpark** | **`3.5.1`** | Pinned in `requirements.txt` |
| **Delta Lake** | **`3.2.0`** | Pinned in `requirements.txt` |
| **dbt Core** | **`1.12.7`** | Pinned in `requirements.txt` |
| **dbt-duckdb** | **`1.11.1`** | Pinned in `requirements.txt` |
| **dbt-synapse** | **`1.8.5`** | Pinned in `requirements.txt` |
| **Docker Compose** | **`2.x`** | For local Airflow testing (`airflow/docker-compose.yaml`) |

---

## 2. Quick Setup (3 Steps for Everyone)

### Step 1: Install Python 3.11 & Java 17
- **Windows:**
  - Download Python 3.11 installer from [python.org](https://www.python.org/downloads/release/python-3119/) (ensure "Add python.exe to PATH" is checked).
  - Download Java 17 from [Adoptium / Temurin 17](https://adoptium.net/temurin/releases/?version=17).
  - (For Spark on Windows): place `winutils.exe` and `hadoop.dll` in `C:\hadoop\bin` and set system environment variable `HADOOP_HOME=C:\hadoop`.

### Step 2: Create a Fresh Virtual Environment
From the project root:
```powershell
# Windows (PowerShell)
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1

# Linux / Mac (Bash/Zsh)
python3.11 -m venv .venv
source .venv/bin/activate
```

### Step 3: Install Team Dependencies & Verify
```powershell
# Install pinned dependencies
pip install --upgrade pip
pip install -r requirements.txt

# Run pre-flight verification
python scripts/check_env.py
```

If everything is configured correctly, `check_env.py` will output:
```text
>>> SUCCESS: Your development environment matches team standards! <<<
```

---

## 3. Team Rules for Dependencies
1. **Never install unpinned packages globally:** Always activate `.venv` first.
2. **Adding a new library:** If you need a new dependency, do not just `pip install <package>`. Open a PR updating `requirements.txt` with a pinned version (`package==x.y.z`) so the rest of the team stays in sync.
3. **Before opening a PR:** Run `python scripts/check_env.py` to ensure your branch meets the standard.
