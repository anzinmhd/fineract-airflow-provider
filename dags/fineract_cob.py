import pendulum
from airflow.sdk import dag, task

from fineract_operator import FineractJobOperator

LOAN_COB_JOB_ID = 34
# LA_ECOB on my local Fineract.


@dag(dag_id="fineract_cob", start_date=pendulum.datetime(2023, 1, 1, tz="Asia/Kolkata"), schedule=None, catchup=False, max_active_runs=1)
def fineract_cob_dag():
    run_cob = FineractJobOperator(job_id=LOAN_COB_JOB_ID, task_id="run_cob", retries=1, retry_delay=pendulum.duration(minutes=15),)

    @task(task_id="report_results")
    def report_results(run):
        print(f"COB job completed successfully with run ID {run['id']}.")

    report_results(run_cob.output)

fineract_cob_dag()
