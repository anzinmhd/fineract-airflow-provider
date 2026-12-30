# Fineract Airflow Provider (prototype)

A small prototype for running Apache Fineract jobs from Apache Airflow.

Fineract's `POST /jobs/<jobId>?command=executeJob` only answers "accepted" (202). It doesn't tell you when the job finished or whether it failed. So if reports or exports are scheduled after Close of Business (COB), they can run on half-done data.

This prototype starts a job, watches the job's run history until a new run shows up, and fails the Airflow task if that run failed. Tasks after it only run when COB really succeeded.

It is meant for a closed network: it refuses to send anything to Fineract unless both Airflow and Fineract are inside the private networks you allow. See [Security checks](#security-checks).

## What is inside

- `fineract_client.py`: a plain Python client (requests). `run_job_and_wait(job_short_name)` starts a job and waits for the new run. All the security checks live here.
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
export AIRFLOW_CONN_FINERACT_DEFAULT='{"conn_type": "fineract", "host": "https://localhost:8443/fineract-provider/api/v1", "login": "mifos", "password": "password", "extra": {"tenant": "default", "verify": false, "allowed_networks": ["127.0.0.0/8", "::1/128"]}}'
```

The `extra` has three settings:

- `tenant`: the Fineract tenant. Default `default`.
- `verify`: `true` (default), `false`, or the path to a CA certificate file. `false` is only there because local Fineract uses a self-signed certificate. Don't use it against a real server. If your bank has its own certificate authority, put the path to its certificate here. The client ignores `REQUESTS_CA_BUNDLE`.
- `allowed_networks`: a list of the private networks that Airflow and Fineract are in, for example `["10.20.0.0/16"]`. It is required. Locally it is `127.0.0.0/8` and `::1/128`, because on macOS `localhost` can resolve to `::1` as well as `127.0.0.1`.

`mifos` is the local admin user. For anything else, use a separate user with only READ_SCHEDULER and EXECUTEJOB_SCHEDULER.

## Security checks

The client refuses to send anything to Fineract, including the password, unless all of these pass. The checks are always on. The first two run when the client is created, the last two before every call.

1. The URL uses `https://`.
2. `allowed_networks` is set and not empty.
3. Every address of the Fineract host is private and inside `allowed_networks`.
4. The address this machine uses to reach Fineract is private and inside `allowed_networks`.

It also ignores proxy settings from the environment (`HTTP_PROXY`, `HTTPS_PROXY`), refuses any redirect (any 3xx answer), and stops a call that gets no answer within 30 seconds.

Out of scope: running over the public internet, setting up the isolated network itself (firewalls, VPN, routing), the security of Airflow itself, and a compromised Airflow or Fineract server.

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

The DAG finds Loan COB by its short name, `LA_ECOB`, not by its id, because job ids can differ between Fineract servers. The client uses the `/jobs/short-name/<shortName>` endpoints, which need the same permissions as the id ones.

## How I tested it

I tested it live against a local Fineract (develop).

On 22 Dec 2026, before the security checks, `airflow dags test fineract_cob` and a run triggered from the Airflow UI both passed, and the run returned by `run_cob` showed up in XCom with `"status": "success"`.

On 30 Dec 2026, with the security checks, `airflow dags test fineract_cob` passed again with `allowed_networks` set to `127.0.0.0/8` and `::1/128`. With `10.0.0.0/16`, the client refused before sending anything. An `http://` URL is refused before any connection. Proxy settings, redirects and a server that never answers were tested against small local test servers.

There are no unit tests yet.

## Known limitations

- `executeJob` doesn't return a run id, and the run history row is only written when the job ends. So the client remembers the latest run id before it starts the job and waits for a newer one. If someone else runs the same job at the same time, the client could pick up their run. I opened FINERACT-3608 to make `executeJob` return a run id.
- If the job is already running, Fineract today still returns 202 and silently skips the new run. FINERACT-3601 changes this to a 403.
- The operator waits by polling every 5 seconds and holds a worker slot while it waits.
- The network check looks up the addresses just before each call, not on the open connection itself. A stronger check on the open connection is planned.
- If a gateway or load balancer sits in front of Fineract, the check sees its address, not Fineract's.
- The client can check addresses, but it can't prove that the network has no way out to the internet. Isolating the network is up to the operator.
- Only jobs for now. Business date and reports would come next.
