import requests
import time


class FineractClient:
    def __init__(self, base_url, tenant, username, password, verify=True):
        self.base_url = base_url
        self.session = requests.Session()
        self.session.verify = verify
        self.session.auth = (username, password)
        self.session.headers["Fineract-Platform-TenantId"] = tenant

    def get_job(self, job_id):
        url = f"{self.base_url}/jobs/{job_id}"
        response = self.session.get(url)
        response.raise_for_status()
        return response.json()

    def execute_job(self, job_id):
        url = f"{self.base_url}/jobs/{job_id}"
        response = self.session.post(url, params={"command": "executeJob"}, json={})
        response.raise_for_status()
        return response.json()

    def get_latest_run(self, job_id):
        url = f"{self.base_url}/jobs/{job_id}/runhistory"
        response = self.session.get(url, params={"orderBy": "id", "sortOrder": "desc", "limit": 1})
        response.raise_for_status()
        run_history = response.json()
        items = run_history.get("pageItems", [])
        if items:
            return items[0]
        return None

    def run_job_and_wait(self, job_id, poll_interval=5, timeout=3600):
        # retrieve latest run before executing the job
        latest_run = self.get_latest_run(job_id)
        if latest_run:
            latest_run_id = latest_run["id"]
        else:
            latest_run_id = None

        # execute the job
        self.execute_job(job_id)

        # wait for the job to complete and return the latest run
        start = time.monotonic()
        while True:
            latest_run = self.get_latest_run(job_id)
            if latest_run and latest_run["id"] != latest_run_id:
                status = latest_run["status"]
                if status == "success":
                    return latest_run
                raise RuntimeError(f"Job {job_id} run {latest_run['id']} ended with status {status}: {latest_run.get('jobRunErrorMessage')}")
            time.sleep(poll_interval)
            if time.monotonic() - start > timeout:
                raise TimeoutError(f"Job {job_id} did not complete within {timeout} seconds.")
