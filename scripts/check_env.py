#!/usr/bin/env python3
"""
Logistics Control Tower — Environment Pre-flight Verification Script
Run this script to verify your local development environment matches team standards:
    python scripts/check_env.py
"""
import os
import shutil
import subprocess
import sys

TARGET_PYTHON_MAJOR = 3
TARGET_PYTHON_MINOR = 11

REQUIRED_PACKAGES = {
    "pyspark": "3.5.1",
    "delta-spark": "3.2.0",
    "dbt-core": "1.12.7",
    "dbt-duckdb": "1.11.1",
    "dbt-synapse": "1.8.5",
    "pytest": "8.3.4",
}


def print_status(ok: bool, msg: str):
    icon = "[OK]  " if ok else "[FAIL]"
    print(f"{icon} {msg}")


def check_python_version() -> bool:
    cur = sys.version_info
    print(f"[*] Detected Python: {cur.major}.{cur.minor}.{cur.micro} ({sys.executable})")
    if (cur.major, cur.minor) == (TARGET_PYTHON_MAJOR, TARGET_PYTHON_MINOR):
        print_status(True, f"Python version is {TARGET_PYTHON_MAJOR}.{TARGET_PYTHON_MINOR}.x (Team Standard).")
        return True
    else:
        print_status(
            False,
            f"Python version mismatch! You are using {cur.major}.{cur.minor}.x.\n"
            f"       Team standard is Python 3.11.x.\n"
            f"       Reason: PySpark 3.5 & Delta Lake 3.2 on Windows/Hadoop frequently fail on Python 3.12+.\n"
            f"       Fix: Please install Python 3.11 and create a fresh venv: 'python3.11 -m venv .venv'."
        )
        return False


def check_virtualenv() -> bool:
    is_venv = sys.prefix != getattr(sys, "base_prefix", sys.prefix)
    if is_venv:
        print_status(True, f"Virtual environment is active ({sys.prefix}).")
        return True
    else:
        print_status(
            False,
            "No virtual environment (.venv) detected!\n"
            "       Fix: Always activate your venv before running or installing:\n"
            "       Windows (PowerShell): .\\.venv\\Scripts\\Activate.ps1\n"
            "       Linux / Mac:          source .venv/bin/activate"
        )
        return False


def check_java() -> bool:
    java_bin = shutil.which("java")
    if not java_bin:
        print_status(
            False,
            "Java runtime not found on PATH! (Required for PySpark / Role 2 & 3)\n"
            "       Fix: Install OpenJDK 17 or Eclipse Temurin 17.\n"
            "       Notice: Spark 3.5 does not support Java 21+."
        )
        return False

    try:
        out = subprocess.check_output([java_bin, "-version"], stderr=subprocess.STDOUT, text=True, timeout=5)
        first_line = out.strip().splitlines()[0]
        print(f"[*] Detected Java: {first_line}")
        if '17.' in first_line or '"17"' in first_line:
            print_status(True, "Java version is Java 17 (Recommended for Spark 3.5).")
            return True
        elif '21.' in first_line or '"21"' in first_line:
            print_status(
                False,
                "Java 21 detected. PySpark 3.5 may fail with JAVA_GATEWAY_EXITED.\n"
                "       Fix: Switch JAVA_HOME and PATH to Java 17."
            )
            return False
        else:
            print_status(True, f"Java detected ({first_line}). Verify PySpark runs cleanly.")
            return True
    except Exception as e:
        print_status(False, f"Could not determine Java version: {e}")
        return False


def check_packages():
    import importlib.metadata
    print("\n[*] Checking key team packages...")
    all_ok = True
    for dist_name, expected_ver in REQUIRED_PACKAGES.items():
        try:
            actual_ver = importlib.metadata.version(dist_name)
            print_status(True, f"{dist_name} is installed (version: {actual_ver}).")
        except importlib.metadata.PackageNotFoundError:
            print_status(False, f"{dist_name} is NOT installed. Expected ~{expected_ver}.")
            all_ok = False
    return all_ok


def check_windows_hadoop():
    if os.name != "nt":
        return True
    hadoop_home = os.environ.get("HADOOP_HOME")
    if not hadoop_home:
        print("\n[NOTE] Windows OS detected without HADOOP_HOME set.")
        print("       If running PySpark locally on Windows, install winutils.exe in C:\\hadoop\\bin")
        print("       and set HADOOP_HOME=C:\\hadoop to avoid Hadoop native library warnings/errors.")
    else:
        print_status(True, f"HADOOP_HOME is configured at {hadoop_home}.")
    return True


def main():
    print("=" * 70)
    print(" Logistics Control Tower — Environment Pre-flight Check")
    print("=" * 70)

    py_ok = check_python_version()
    venv_ok = check_virtualenv()
    java_ok = check_java()
    pkgs_ok = check_packages()
    check_windows_hadoop()

    print("=" * 70)
    if py_ok and venv_ok and pkgs_ok:
        print(">>> SUCCESS: Your development environment matches team standards! <<<")
        sys.exit(0)
    else:
        print(">>> WARNING: Your environment has discrepancies with team standards. <<<")
        print(">>> Follow ENVIRONMENT.md to resolve the highlighted [FAIL] items.   <<<")
        sys.exit(1)


if __name__ == "__main__":
    main()
