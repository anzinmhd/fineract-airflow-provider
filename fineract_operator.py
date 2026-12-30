from airflow.sdk import BaseOperator

from fineract_hook import FineractHook


class FineractJobOperator(BaseOperator):
    """
    Run a Fineract job, wait for it to finish, and return the run.

    The task fails if the run fails, times out, or a security check refuses the call.
    """

    def __init__(self, *, job_short_name, fineract_conn_id="fineract_default", poll_interval=5, timeout=3600, **kwargs):
        super().__init__(**kwargs)
        self.job_short_name = job_short_name
        self.fineract_conn_id = fineract_conn_id
        self.poll_interval = poll_interval
        self.timeout = timeout

    def execute(self, context):
        client = FineractHook(fineract_conn_id=self.fineract_conn_id).get_conn()
        return client.run_job_and_wait(
            job_short_name=self.job_short_name, poll_interval=self.poll_interval, timeout=self.timeout
        )
