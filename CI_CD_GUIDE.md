# Automated CI/CD Pipeline (`ci.yml`) ⚙️

This directory contains the **GitHub Actions** automation workflows for the **PySpark Data Engineering Mastery** repository.

In modern data engineering, writing transformations is only half the job—ensuring that schema changes, column renames, or join logic do not silently corrupt downstream data pipelines is equally critical. Every `git push` or Pull Request to `main` automatically triggers this **Continuous Integration (CI)** pipeline to validate our PySpark code before it is merged.

---

## 🔄 How the Pipeline Works

When new code is pushed to GitHub, a fresh, isolated Ubuntu Linux runner spins up in the cloud and executes the steps defined in [`ci.yml`](./ci.yml):

```text
git push (main)
      │
      ▼
1. Checkout Code (actions/checkout)
      │
      ▼
2. Provision Java 17 (Temurin JDK — required by the Spark JVM)
      │
      ▼
3. Install uv & Sync Environment (uv sync from uv.lock)
      │
      ▼
4. Execute PySpark Unit Tests (uv run pytest -v)
      │
      ├──► ✅ All Tests Pass ──► Green "PySpark CI | passing" Badge
      └──► ❌ Any Test Fails ──► Red "PySpark CI | failing" Badge + Alert
```

---

## 📋 Step-by-Step Breakdown of `ci.yml`

| Step | Action / Command | Why Data Engineers Need It |
| :--- | :--- | :--- |
| **1. Trigger (`on:`)** | `push` / `pull_request` on `main` | Guarantees no unverified code enters the main branch without automated checks. |
| **2. Clean Runner** | `runs-on: ubuntu-latest` | Eliminates *"it works on my laptop"* issues by testing on a clean Linux environment. |
| **3. Java Setup** | `actions/setup-java@v4` (Java 17) | Apache Spark runs on the Java Virtual Machine (JVM); PySpark cannot start without a compatible JDK. |
| **4. Dependency Sync** | `astral-sh/setup-uv@v4` + `uv sync` | Installs exact, deterministic package versions (`pyspark`, `pytest`, `chispa`) locked in `uv.lock` in seconds. |
| **5. Test Suite** | `uv run pytest -v` | Runs local DataFrame unit tests to verify schemas, row counts, and business logic without needing a costly cloud cluster. |

---

## 💡 Guide for Data Engineers

### For Beginners: Why `.github/workflows/` Matters
* **Automated Quality Gate:** Think of `ci.yml` as an automated QA engineer that reviews your code every time you upload changes to GitHub.
* **Fast Feedback Loop:** Instead of waiting for a scheduled nightly job to fail in production, you find out within 60 seconds if a transformation broke an expected output.

### For Experienced Engineers: Extending This Workflow
As you build out Weeks 1–8 or adapt this template for production repositories, you can expand `ci.yml` with:
* **Static Linting & Formatting:** Add `uv run ruff check .` and `uv run ruff format --check .` before `pytest` to enforce PEP 8 and clean imports.
* **Spark Session Reuse (`conftest.py`):** Scope a single `SparkSession` fixture to `session` level in `tests/conftest.py` to keep CI execution times under a minute as your test suite grows.
* **Matrix Testing:** Test transformations across multiple Python (`3.10`, `3.11`, `3.12`) or PySpark versions using GitHub Actions `strategy.matrix`.

---

## 🧪 Running the Same Checks Locally

Before pushing changes to GitHub, run the exact same validation command on your local machine:

```bash
uv run pytest -v
```
