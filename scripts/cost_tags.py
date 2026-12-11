"""Activates the cost allocation tags, then asks AWS once to backfill them.

CI's prod job runs it as its last step, with prod's deploy role (finops spec, R3):

    python -m scripts.cost_tags

A tag on a resource reaches the billing data only once it is activated as a cost allocation
tag, and AWS lets a tag key be activated only once it has seen the key on a resource, which can
take up to 24 hours after the first deploy that carries it. So on every prod deploy this script:

1. activates each of TAG_KEYS that isn't active yet; a key AWS hasn't seen yet is named in the
   log and skipped, and the deploy goes on;
2. once all of them are active, asks AWS to backfill the tags' status into the past 12 months
   of billing data, unless a backfill requested after their latest activation is already done
   or running. Who requested that backfill doesn't matter: a backfill covers every tag key in
   the account.

AWS allows one backfill request per 24 hours, and none while one is running; such a refusal is
named in the log and the deploy goes on. Any other error fails the step.
"""

from datetime import UTC, date, datetime
from typing import Any

import boto3
from botocore.exceptions import ClientError

TAG_KEYS = ("DataProduct", "Environment", "Job", "Owner")

# Cost Explorer answers only in us-east-1, whatever the project's region.
COST_EXPLORER_REGION = "us-east-1"

# AWS backfills at most the previous 12 months, from the first day of a month.
BACKFILL_MONTHS = 12

# A backfill in one of these states covers the tags' status from when it was requested.
COVERING_STATES = ("SUCCEEDED", "PROCESSING")


def tag_statuses(ce: Any) -> dict[str, dict[str, Any]]:
    """Reads the activation status of each of TAG_KEYS that AWS knows, keyed by tag key."""
    response = ce.list_cost_allocation_tags(TagKeys=list(TAG_KEYS), Type="UserDefined")
    return {tag["TagKey"]: tag for tag in response["CostAllocationTags"]}


def activate(ce: Any, statuses: dict[str, dict[str, Any]]) -> None:
    """Activates every key not active yet, and names in the log each one AWS refused."""
    inactive = [key for key in TAG_KEYS if statuses.get(key, {}).get("Status") != "Active"]
    if not inactive:
        print(f"Cost allocation tags already active: {', '.join(TAG_KEYS)}.")
        return
    response = ce.update_cost_allocation_tags_status(
        CostAllocationTagsStatus=[{"TagKey": key, "Status": "Active"} for key in inactive]
    )
    refused = {error["TagKey"]: error for error in response.get("Errors", [])}
    for key in inactive:
        if key in refused:
            error = refused[key]
            print(f"Not activated yet: {key} ({error['Code']}: {error['Message']}).")
            print("  AWS can take up to 24 hours to see a new tag key; the next deploy retries.")
        else:
            print(f"Activated: {key}.")


def parse_time(text: str) -> datetime:
    """Reads one of Cost Explorer's ISO 8601 times, such as 2026-12-10T08:00:00Z."""
    return datetime.fromisoformat(text)


def backfill_start(today: date) -> str:
    """The first day of the month BACKFILL_MONTHS back, as AWS wants it."""
    months = today.year * 12 + today.month - 1 - BACKFILL_MONTHS
    return f"{months // 12:04d}-{months % 12 + 1:02d}-01T00:00:00Z"


def covering_backfill(ce: Any, activated_at: datetime | None) -> dict[str, Any] | None:
    """Finds a backfill, done or running, requested after the tags' latest activation."""
    paginator = ce.get_paginator("list_cost_allocation_tag_backfill_history")
    for page in paginator.paginate():
        for request in page["BackfillRequests"]:
            if request["BackfillStatus"] not in COVERING_STATES:
                continue
            if activated_at is None or parse_time(request["RequestedAt"]) >= activated_at:
                return dict(request)
    return None


def backfill(ce: Any, statuses: dict[str, dict[str, Any]], today: date) -> None:
    """Requests one backfill once every key is active, unless one already covers them."""
    activations = [
        parse_time(statuses[key]["LastUpdatedDate"])
        for key in TAG_KEYS
        if statuses[key].get("LastUpdatedDate")
    ]
    activated_at = max(activations) if activations else None
    found = covering_backfill(ce, activated_at)
    if found is not None:
        print(
            f"Backfill not needed: one from {found['BackfillFrom']}, requested "
            f"{found['RequestedAt']}, is {found['BackfillStatus']}."
        )
        return
    start = backfill_start(today)
    try:
        ce.start_cost_allocation_tag_backfill(BackfillFrom=start)
    except ClientError as error:
        code = error.response["Error"]["Code"]
        if code in ("BackfillLimitExceededException", "LimitExceededException"):
            print(f"Backfill not requested: {code}. The next prod deploy tries again.")
            return
        raise
    print(f"Backfill requested from {start}.")


def main() -> int:
    """Activates the tags and, once all are active, makes sure one backfill covers them."""
    ce = boto3.client("ce", region_name=COST_EXPLORER_REGION)
    activate(ce, tag_statuses(ce))
    statuses = tag_statuses(ce)
    waiting = [key for key in TAG_KEYS if statuses.get(key, {}).get("Status") != "Active"]
    if waiting:
        print(f"No backfill until every tag is active; still inactive: {', '.join(waiting)}.")
        return 0
    backfill(ce, statuses, datetime.now(UTC).date())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
