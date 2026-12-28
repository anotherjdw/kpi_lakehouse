"""Glue entry point that drops the table of a load a deployment is about to delete or move.

It has no Glue job of its own: scripts/deploy_loads.py uploads it and starts it as a run of the
load's Glue job, which reaches the database and logs in as the table's owner.
"""

from kpi_lakehouse.runtime.load import drop

if __name__ == "__main__":
    drop()
