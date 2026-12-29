# Fineract Airflow Provider (prototype)

A small prototype for running Apache Fineract jobs from Apache Airflow.

Fineract's `POST /jobs/<jobId>?command=executeJob` only answers "accepted" (202). It doesn't tell you when the job finished or whether it failed. So if reports or exports are scheduled after Close of Business (COB), they can run on half-done data.

This prototype starts a job, watches the job's run history until a new run shows up, and fails the Airflow task if that run failed. Tasks after it only run when COB really succeeded.

## What is inside

- `fineract_client.py`: a plain Python client (requests). `run_job_and_wait(job_id)` starts a job and waits for the new run.
- `fineract_hook.py`: `FineractHook`, which builds the client from an Airflow connection.
- `fineract_operator.py`: `FineractJobOperator`, which runs a job, waits, and returns the run (so the next task gets it through XCom).
- `dags/fineract_cob.py`: an example DAG that runs Loan COB and then a task that reads the result.

## Setup

I used Python 3.11 and Airflow 3.1.5.

```bash
python3.11 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.1.5/constraints-3.11.txt"
```

You also need a running Fineract (develop branch). I used the default local setup: `https://localhost:8443/fineract-provider/api/v1`, tenant `default`, user `mifos`.

## Connection

The hook reads an Airflow connection called `fineract_default`. The easiest way is an environment variable:

```bash
export AIRFLOW_CONN_FINERACT_DEFAULT='{"conn_type": "fineract", "host": "https://localhost:8443/fineract-provider/api/v1", "login": "mifos", "password": "password", "extra": {"tenant": "default", "verify": false}}'
```

`"verify": false` is only there because local Fineract uses a self-signed certificate. Don't use it against a real server.

`mifos` is the local admin user. For anything else, use a separate user with only READ_SCHEDULER and EXECUTEJOB_SCHEDULER.

## Run the example DAG

```bash
export AIRFLOW_HOME="$PWD/.airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export PYTHONPATH="$PWD"

airflow db migrate
airflow dags test fineract_cob
```

On macOS I also needed these two:

```bash
export OBJC_DISABLE_INITIALIZE_FORK_SAFETY=YES
export NO_PROXY="*"
```

To see it in the UI, run `airflow standalone` and open http://localhost:8080. The user is `admin`, and the password is in `.airflow/simple_auth_manager_passwords.json.generated`. Unpause `fineract_cob` before you trigger it.

Job id 34 is Loan COB (`LA_ECOB`) on my local Fineract. Check yours with `GET /jobs` and change `LOAN_COB_JOB_ID` in the DAG if it is different.

## How I tested it

I tested it live against a local Fineract (develop) on 22 Dec 2026. `airflow dags test fineract_cob` and a run triggered from the Airflow UI both passed, and the run returned by `run_cob` showed up in XCom with `"status": "success"`. There are no unit tests yet.

## Known limitations

- `executeJob` doesn't return a run id, and the run history row is only written when the job ends. So the client remembers the latest run id before it starts the job and waits for a newer one. If someone else runs the same job at the same time, the client could pick up their run. I opened FINERACT-3608 to make `executeJob` return a run id.
- If the job is already running, Fineract today still returns 202 and silently skips the new run. FINERACT-3601 changes this to a 403.
- The operator waits by polling every 5 seconds and holds a worker slot while it waits.
- Only jobs for now. Business date and reports would come next.
