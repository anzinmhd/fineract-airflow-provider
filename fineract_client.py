import time
from urllib.parse import urlparse

import requests


class FineractClient:
    def __init__(self, base_url, tenant, username, password, verify=True, request_timeout=30):
        scheme = urlparse(base_url).scheme.lower()
        if scheme != "https":
            raise ValueError(f"FineractClient requires HTTPS URL, got {base_url}")
        self.base_url = base_url
        self.session = requests.Session()
        self.session.trust_env = False
        self.session.verify = verify
        self.request_timeout = request_timeout
        self.session.auth = (username, password)
        self.session.headers["Fineract-Platform-TenantId"] = tenant

    def get_job(self, job_id):
        return self._request("GET", f"/jobs/{job_id}")

    def execute_job(self, job_id):
        return self._request("POST", f"/jobs/{job_id}", params={"command": "executeJob"}, json={})

    def get_latest_run(self, job_id):
        run_history = self._request("GET", f"/jobs/{job_id}/runhistory", params={"orderBy": "id", "sortOrder": "desc", "limit": 1})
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

    def _request(self, method, path, **kwargs):
        url = f"{self.base_url}{path}"
        response = self.session.request(method, url, allow_redirects=False, timeout=self.request_timeout, **kwargs)
        if 300 <= response.status_code < 400:
            raise RuntimeError(f"Unexpected redirect ({response.status_code}) to {response.headers.get('Location')}. Check your Fineract URL.")
        response.raise_for_status()
        return response.json()
