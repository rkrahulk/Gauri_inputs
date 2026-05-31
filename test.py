import os
import csv
import time
import requests

from datetime import datetime


# ==========================================================
# CONFIG
# ==========================================================

ORG_NAME = "hp-data-platform"
GITHUB_API_URL = "https://github.azc.ext.hp.com/api/v3"

GITHUB_TOKEN = os.getenv("GITHUB_TOKEN")

if not GITHUB_TOKEN:
    raise Exception(
        "Please set GITHUB_TOKEN environment variable"
    )


# ==========================================================
# RATE LIMIT SAFE REQUEST
# ==========================================================

def github_request(
    url,
    headers,
    params=None,
    timeout=30,
    max_retries=5
):

    for attempt in range(max_retries):

        response = requests.get(
            url,
            headers=headers,
            params=params,
            timeout=timeout
        )

        if response.status_code in [403, 429]:

            print(
                f"Rate limit hit. Retry {attempt + 1}"
            )

            wait = 30 * (attempt + 1)

            time.sleep(wait)

            continue

        return response

    raise Exception(
        f"Failed after {max_retries} retries"
    )


# ==========================================================
# GET REPOSITORIES
# ==========================================================

def get_repos():

    url = (
        f"{GITHUB_API_URL}/orgs/"
        f"{ORG_NAME}/repos"
    )

    headers = {
        "Authorization":
            f"token {GITHUB_TOKEN}",
        "Accept":
            "application/vnd.github.v3+json"
    }

    params = {
        "type": "all",
        "per_page": 100
    }

    response = github_request(
        url,
        headers,
        params
    )

    response.raise_for_status()

    repos = []

    for repo in response.json():
        repos.append(repo["name"])

    return repos


# ==========================================================
# GET SINGLE PR
# ==========================================================

def get_pr(
    repo_name,
    pr_number
):

    url = (
        f"{GITHUB_API_URL}/repos/"
        f"{ORG_NAME}/{repo_name}"
        f"/pulls/{pr_number}"
    )

    headers = {
        "Authorization":
            f"token {GITHUB_TOKEN}",
        "Accept":
            "application/vnd.github.v3+json"
    }

    response = github_request(
        url,
        headers
    )

    response.raise_for_status()

    return response.json()


# ==========================================================
# GET REVIEWERS
# ==========================================================

def get_reviewers(
    repo_name,
    pr_number
):

    url = (
        f"{GITHUB_API_URL}/repos/"
        f"{ORG_NAME}/{repo_name}"
        f"/pulls/{pr_number}/reviews"
    )

    headers = {
        "Authorization":
            f"token {GITHUB_TOKEN}",
        "Accept":
            "application/vnd.github.v3+json"
    }

    response = github_request(
        url,
        headers
    )

    response.raise_for_status()

    reviewers = set()

    for review in response.json():

        user = review.get("user")

        if user:
            reviewers.add(
                user.get("login")
            )

    return ",".join(reviewers)


# ==========================================================
# SEARCH PRs
# ==========================================================

def search_prs(
    repo_name,
    from_date,
    to_date=None
):

    if to_date:

        date_filter = (
            f"{from_date}..{to_date}"
        )

    else:

        date_filter = f">={from_date}"

    query = (
        f"repo:{ORG_NAME}/{repo_name} "
        f"is:pr "
        f"created:{date_filter}"
    )

    url = (
        f"{GITHUB_API_URL}/search/issues"
    )

    headers = {
        "Authorization":
            f"Bearer {GITHUB_TOKEN}",
        "Accept":
            "application/vnd.github+json"
    }

    params = {
        "q": query,
        "sort": "created",
        "order": "asc",
        "per_page": 100,
        "page": 1
    }

    all_prs = []

    while True:

        response = github_request(
            url,
            headers,
            params
        )

        response.raise_for_status()

        data = response.json()

        items = data.get(
            "items",
            []
        )

        all_prs.extend(items)

        if "next" not in response.links:
            break

        params["page"] += 1

    return all_prs


# ==========================================================
# BUILD REPORT
# ==========================================================

def generate_pr_report(
    repo_name,
    from_date,
    to_date=None
):

    search_results = search_prs(
        repo_name,
        from_date,
        to_date
    )

    report = []

    print(
        f"Found {len(search_results)} PRs"
    )

    for item in search_results:

        pr_number = item["number"]

        print(
            f"Fetching PR {pr_number}"
        )

        pr = get_pr(
            repo_name,
            pr_number
        )

        reviewer = get_reviewers(
            repo_name,
            pr_number
        )

        absolute_age = ""

        try:

            if pr.get("closed_at"):

                created = datetime.strptime(
                    pr["created_at"],
                    "%Y-%m-%dT%H:%M:%SZ"
                )

                closed = datetime.strptime(
                    pr["closed_at"],
                    "%Y-%m-%dT%H:%M:%SZ"
                )

                absolute_age = round(
                    (
                        closed - created
                    ).total_seconds()
                    / 3600,
                    2
                )

        except Exception:
            pass

        report.append({

            "number":
                pr["number"],

            "title":
                pr["title"],

            "repository":
                repo_name,

            "state":
                pr["state"],

            "author_login":
                pr["user"]["login"],

            "reviewer_login":
                reviewer,

            "closed":
                pr["state"] == "closed",

            "is_draft":
                pr["draft"],

            "locked":
                pr["locked"],

            "merged":
                bool(pr["merged_at"]),

            "mergeable":
                pr.get("mergeable"),

            "closed_at":
                pr.get("closed_at"),

            "merged_at":
                pr.get("merged_at"),

            "updated_at":
                pr.get("updated_at"),

            "created_at":
                pr.get("created_at"),

            "absolute_age_hrs":
                absolute_age,

            "relative_age_hrs":
                ""
        })

    return report


# ==========================================================
# SAVE CSV
# ==========================================================

def save_csv(
    data,
    filename
):

    if not data:
        print("No data found")
        return

    with open(
        filename,
        "w",
        newline="",
        encoding="utf-8"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=data[0].keys()
        )

        writer.writeheader()
        writer.writerows(data)

    print(
        f"CSV saved : {filename}"
    )


# ==========================================================
# MAIN
# ==========================================================

def main():

    repo_name = "dataos_service_desk"

    from_date = "2025-01-01"

    to_date = "2025-12-31"

    output_file = "pr_report.csv"

    report = generate_pr_report(
        repo_name,
        from_date,
        to_date
    )

    save_csv(
        report,
        output_file
    )


if __name__ == "__main__":
    main()
