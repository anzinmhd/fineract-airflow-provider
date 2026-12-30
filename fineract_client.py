import ipaddress
import socket
import time
from urllib.parse import urlparse

import requests


class FineractClient:
    """
    A small client for Fineract's jobs API.

    It only talks to Fineract over HTTPS, ignores proxy settings from the
    environment, refuses redirects, and checks before every call that
    Fineract and this machine are inside allowed_networks.
    """

    def __init__(self, base_url, tenant, username, password, verify=True, request_timeout=30, allowed_networks=None):
        scheme = urlparse(base_url).scheme.lower()
        if scheme != "https":
            raise ValueError(f"FineractClient requires HTTPS URL, got {base_url}")
        if not allowed_networks:
            raise ValueError(
                "allowed_networks is empty. "
                "List the private networks of Airflow and Fineract, for example ['10.0.0.0/16']."
            )
        self.allowed_networks = [ipaddress.ip_network(n) for n in allowed_networks]
        self.base_url = base_url
        self.session = requests.Session()
        self.session.trust_env = False
        self.session.verify = verify
        self.request_timeout = request_timeout
        self.session.auth = (username, password)
        self.session.headers["Fineract-Platform-TenantId"] = tenant

    def get_job(self, job_short_name):
        """Return the details of one job."""
        return self._request("GET", f"/jobs/short-name/{job_short_name}")

    def execute_job(self, job_short_name):
        """Start a job. Fineract only answers that it accepted the request."""
        return self._request("POST", f"/jobs/short-name/{job_short_name}", params={"command": "executeJob"}, json={})

    def get_latest_run(self, job_short_name):
        """Return the newest run of a job, or None if it never ran."""
        run_history = self._request(
            "GET",
            f"/jobs/short-name/{job_short_name}/runhistory",
            params={"orderBy": "id", "sortOrder": "desc", "limit": 1},
        )
        items = run_history.get("pageItems", [])
        if items:
            return items[0]
        return None

    def run_job_and_wait(self, job_short_name, poll_interval=5, timeout=3600):
        """
        Start a job and wait for its new run.

        Returns the run if it succeeded. Raises RuntimeError if the run did
        not succeed, and TimeoutError if no new run finished within timeout
        seconds.
        """
        # retrieve latest run before executing the job
        latest_run = self.get_latest_run(job_short_name)
        if latest_run:
            latest_run_id = latest_run["id"]
        else:
            latest_run_id = None

        # execute the job
        self.execute_job(job_short_name)

        # wait for the job to complete and return the latest run
        start = time.monotonic()
        while True:
            latest_run = self.get_latest_run(job_short_name)
            if latest_run and latest_run["id"] != latest_run_id:
                status = latest_run["status"]
                if status == "success":
                    return latest_run
                raise RuntimeError(
                    f"Job {job_short_name} run {latest_run['id']} ended with status {status}: "
                    f"{latest_run.get('jobRunErrorMessage')}"
                )
            time.sleep(poll_interval)
            if time.monotonic() - start > timeout:
                raise TimeoutError(f"Job {job_short_name} did not complete within {timeout} seconds.")

    def _request(self, method, path, **kwargs):
        """Check the network, send one request and return the JSON answer."""
        self._check_network()
        url = f"{self.base_url}{path}"
        response = self.session.request(method, url, allow_redirects=False, timeout=self.request_timeout, **kwargs)
        if 300 <= response.status_code < 400:
            raise RuntimeError(
                f"Unexpected redirect ({response.status_code}) to {response.headers.get('Location')}. "
                "Check your Fineract URL."
            )
        response.raise_for_status()
        return response.json()

    def _check_ipaddress(self, address, label):
        """Raise if the address is public or not inside allowed_networks."""
        ip = ipaddress.ip_address(address)
        if not ip.is_private:
            raise RuntimeError(f"{label} address {ip} is public. Only private networks are allowed.")
        if not any(ip in network for network in self.allowed_networks):
            raise RuntimeError(f"{label} address {ip} is not in allowed_networks.")

    def _check_network(self):
        """
        Check Fineract's addresses and the address this machine uses to reach them.

        Nothing is sent to Fineract here. The name lookup asks the DNS server,
        and the UDP connect only asks the operating system which local
        address it would use.
        """
        parsed = urlparse(self.base_url)
        port = parsed.port or 443
        for info in socket.getaddrinfo(parsed.hostname, port, type=socket.SOCK_STREAM):
            fineract_ip = info[4][0]
            self._check_ipaddress(fineract_ip, "Fineract")
            with socket.socket(info[0], socket.SOCK_DGRAM) as udp:
                udp.connect((fineract_ip, port))
                worker_ip = udp.getsockname()[0]
            self._check_ipaddress(worker_ip, "Worker")
