# Role 5 — Part 3: Final Project `README.md` Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Unify and upgrade `README.md` with complete, accurate project documentation covering the Lambda architecture (Streaming + Batch), visual Mermaid graphs, repository layout, Local (`$0`) & Azure Synapse quickstarts, verified benchmarks, CI, and the 5 team roles.

**Architecture:** `README.md` acts as the entry point for engineers, reviewers, and demo evaluators, linking directly to `docs/architecture.md`, `docs/data_contract.md`, `docs/synapse_setup_checklist.md`, and `ENVIRONMENT.md` without duplicating deep implementation details.

**Tech Stack:** Markdown, Mermaid, Python `3.11.9`, PySpark + Delta, dbt Core (DuckDB / Azure Synapse), Apache Airflow.

**Spec:** [role5_sql_qa_docs_tasks.md](./../role5_sql_qa_docs_tasks.md) & [2026-12-07-role5-qa-docs-master-plan.md](./2026-12-07-role5-qa-docs-master-plan.md)

## Global Constraints

- **Boundary Isolation:** Only modify `README.md` and `docs/plans/2026-12-07-role5-part3-readme.md`.
- **Verified Commands & Paths Only:** Every directory, script, SQL file, and command referenced in `README.md` must exist in the repository.

---

### Task 1: Write Complete `README.md`

**Files:**
- Modify: `README.md`
- Reference: `docs/architecture.md`
- Reference: `ENVIRONMENT.md`
- Reference: `docs/synapse_setup_checklist.md`

- [x] **Step 1: Write `README.md`**
  Include:
  1. Project Overview (Operations Streaming vs. Management Batch).
  2. End-to-End Architecture Diagram, SLA/Late-Event Flow & Benchmark Graph (Mermaid).
  3. Repository Structure (`simulator/`, `spark/`, `dbt/`, `airflow/`, `sql/`, `scripts/`, `tests/qa/`, `docs/`).
  4. Quickstart — Local `$0` Mode (`.venv` Python/dbt executables, `check_env.py`, simulator, local loader, `dbt/profiles.yml` setup, `dbt --target local`, `pytest spark/tests tests/qa`, Airflow Docker).
  5. Quickstart — Azure Synapse Mode (`ODBC Driver 18`, `Built-in` Serverless SQL & `lct_dw` Dedicated Pool with Pause cost rule).
  6. Verified Benchmarks, CI Pipeline, Team Roles (Roles 1–5) & Key Documentation links.
- [x] **Step 2: Verify all relative file links in `README.md` resolve to existing files**
  Run a Python check verifying every markdown link target in `README.md` exists on disk.
