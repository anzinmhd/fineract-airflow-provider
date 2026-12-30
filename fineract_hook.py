from airflow.sdk import BaseHook

from fineract_client import FineractClient


class FineractHook(BaseHook):
    """
    Builds a FineractClient from an Airflow connection.

    The connection's extra holds tenant, verify and allowed_networks.
    """

    conn_name_attr = "fineract_conn_id"
    default_conn_name = "fineract_default"
    conn_type = "fineract"
    hook_name = "Fineract"

    def __init__(self, fineract_conn_id=default_conn_name):
        super().__init__()
        self.fineract_conn_id = fineract_conn_id

    def get_conn(self):
        """Return a FineractClient for this connection."""
        conn = self.get_connection(self.fineract_conn_id)
        return FineractClient(
            base_url=conn.host,
            tenant=conn.extra_dejson.get("tenant", "default"),
            username=conn.login,
            password=conn.password,
            verify=conn.extra_dejson.get("verify", True),
            allowed_networks=conn.extra_dejson.get("allowed_networks", []),
        )
