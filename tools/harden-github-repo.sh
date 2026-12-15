#!/usr/bin/env bash
# For the reusable CI gate, pass --ci-check "ci / ci-gate" once it appears in GitHub.
set -euo pipefail

usage() {
    printf '%s\n' 'Usage: tools/harden-github-repo.sh --repo OWNER/REPO [--branch NAME] [--ci-check CONTEXT]' \
        '       [--topics t1,t2,...] [--admin-bypass] [--discussions] [--keep-wiki] [--keep-projects]' \
        '       [--no-secret-scanning] [--dry-run]'
}
die() { printf '%s\n' "$*" >&2; usage >&2; exit 1; }

repo= branch=main ci_check= topics= bypass=false discussions=false wiki=false projects=false secret_scanning=true dry_run=false
while (($#)); do
    case $1 in
        --repo|--branch|--ci-check|--topics)
            (($# >= 2)) && [[ -n $2 && $2 != --* ]] || die "Missing argument for $1"
            case $1 in
                --repo) repo=$2;;
                --branch) branch=$2;;
                --ci-check) ci_check=$2;;
                --topics) topics=$2;;
            esac
            shift;;
        --admin-bypass) bypass=true;;
        --discussions) discussions=true;;
        --keep-wiki) wiki=true;;
        --keep-projects) projects=true;;
        --no-secret-scanning) secret_scanning=false;;
        --dry-run) dry_run=true;;
        -h|--help) usage; exit 0;;
        *) die "Unknown flag: $1";;
    esac
    shift
done
[[ $repo =~ ^[A-Za-z0-9]+(-[A-Za-z0-9]+)*/[A-Za-z0-9_.-]+$ && ${repo#*/} != . && ${repo#*/} != .. ]] ||
    die 'Provide --repo OWNER/REPO'
git check-ref-format "refs/heads/$branch" || die 'Invalid --branch name'
[[ $ci_check != *[[:cntrl:]]* && ( -n $ci_check || $bypass = false ) ]] ||
    die 'Provide a single-line --ci-check when enabling --admin-bypass'

base="repos/$repo"
headers=(--hostname github.com -H 'Accept: application/vnd.github+json' -H 'X-GitHub-Api-Version: 2022-11-28')
list_endpoint="$base/rulesets?includes_parents=false&per_page=100"
list_rules=(api "${headers[@]}" --paginate "$list_endpoint" --jq '.[] | [.name, .id] | @tsv')
repo_payload=$(python3 - "$discussions" "$wiki" "$projects" "$secret_scanning" <<'PY'
import json, sys
disc, wiki, proj, sec = (x == "true" for x in sys.argv[1:])
body = {
    "delete_branch_on_merge": True,
    "allow_update_branch": True,
    "has_discussions": disc,
    "has_wiki": wiki,
    "has_projects": proj,
}
if sec:
    body["security_and_analysis"] = {
        "secret_scanning": {"status": "enabled"},
        "secret_scanning_push_protection": {"status": "enabled"},
    }
print(json.dumps(body))
PY
)

plan() { printf '%q ' gh "$@"; printf '\n'; }
request() {
    if [[ $dry_run = true ]]; then plan api "${headers[@]}" "$@"
    else gh api "${headers[@]}" "$@" >/dev/null
    fi
}

ruleset_json() {
    python3 - "$1" "$branch" "$ci_check" "$bypass" <<'PY'
import json
import sys

kind, branch, context, bypass = sys.argv[1:]
def rule(name):
    return {"type": name}

actors = []
target, ref = "branch", "refs/heads/" + branch
rules = [rule("deletion"), rule("non_fast_forward")]
if kind == "require-ci-on-main":
    rules = [{
        "type": "pull_request",
        "parameters": {
            "dismiss_stale_reviews_on_push": False,
            "require_code_owner_review": False,
            "require_last_push_approval": False,
            "required_approving_review_count": 0,
            "required_review_thread_resolution": False,
        },
    }, {
        "type": "required_status_checks",
        "parameters": {
            "strict_required_status_checks_policy": True,
            "required_status_checks": [{"context": context}],
        },
    }]
    if bypass == "true":
        actors = [{"actor_id": 5, "actor_type": "RepositoryRole", "bypass_mode": "always"}]
elif kind == "protect-release-tags":
    target, ref = "tag", "refs/tags/v*"
    rules.append(rule("update"))
print(json.dumps({
    "name": kind, "target": target, "enforcement": "active", "bypass_actors": actors,
    "conditions": {"ref_name": {"include": [ref], "exclude": []}}, "rules": rules,
}))
PY
}

verify_ruleset() {
    python3 - "$1" "$2" <<'PY'
import json
import sys

expected, actual = map(json.loads, sys.argv[1:])
matches = all(actual.get(key) == expected[key] for key in ("name", "target", "enforcement", "conditions"))
matches &= actual.get("bypass_actors") == expected["bypass_actors"]
wanted = {rule["type"]: rule for rule in expected["rules"]}
rules = actual.get("rules", [])
matches &= len(rules) == len(wanted)
for rule in rules:
    target = wanted.pop(rule["type"], None)
    matches &= target is not None
    if target and "parameters" in target:
        params = rule.get("parameters", {})
        if rule["type"] == "required_status_checks":
            params["required_status_checks"] = [
                {key: value for key, value in check.items() if key != "integration_id" or value is not None}
                for check in params.get("required_status_checks", [])
            ]
        matches &= all(params.get(key) == value for key, value in target["parameters"].items())
if not matches:
    sys.exit(f"Ruleset differs from expected policy: {expected['name']}. Review it manually.")
PY
}

ensure_ruleset() {
    local name=$1 body id actual
    body=$(ruleset_json "$name")
    if [[ $dry_run = true ]]; then
        printf 'If missing, with JSON %s:\n' "$body"
        plan api "${headers[@]}" --method POST "$base/rulesets" --input -
        plan api "${headers[@]}" --method GET "$base/rulesets/{id-for-$name}"
        return
    fi
    id=$(awk -F '\t' -v "name=$name" '$1 == name {print $2}' <<<"$rulesets")
    if [[ -z $id ]]; then
        id=$(gh api "${headers[@]}" --method POST "$base/rulesets" --input - --jq '.id' <<<"$body")
    fi
    [[ $id =~ ^[0-9]+$ ]] || die "No unique ruleset ID for $name"
    actual=$(gh api "${headers[@]}" --method GET "$base/rulesets/$id")
    verify_ruleset "$body" "$actual"
    printf 'Verified ruleset %s (%s)\n' "$name" "$id"
}

if [[ $dry_run = true ]]; then plan "${list_rules[@]}"
else rulesets=$(gh "${list_rules[@]}")
fi
request --method PUT "$base/private-vulnerability-reporting"
request --method PUT "$base/vulnerability-alerts"
request --method PUT "$base/automated-security-fixes"
if [[ $dry_run = true ]]; then
    printf 'PATCH %s with JSON %s\n' "$base" "$repo_payload"
else
    gh api "${headers[@]}" --method PATCH "$base" --input - >/dev/null <<<"$repo_payload"
fi
if [[ -n $topics ]]; then
    topics_payload=$(python3 - "$topics" <<'PY'
import json, re, sys
names = [t.strip().lower() for t in sys.argv[1].split(",") if t.strip()]
for t in names:
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,49}", t):
        sys.exit(f"Invalid GitHub topic: {t}")
print(json.dumps({"names": names}))
PY
)
    if [[ $dry_run = true ]]; then
        printf 'PUT %s/topics with JSON %s\n' "$base" "$topics_payload"
    else
        gh api "${headers[@]}" --method PUT "$base/topics" --input - >/dev/null <<<"$topics_payload"
    fi
fi
if [[ $dry_run = true ]]; then
    printf 'Ensure label skip-changelog on %s\n' "$repo"
else
    gh label create skip-changelog --repo "$repo" \
        --description 'Skip the required CHANGELOG.md update for docs/chore PRs' \
        --color C5DEF5 --force >/dev/null
fi
ensure_ruleset protect-main
if [[ -n $ci_check ]]; then ensure_ruleset require-ci-on-main; fi
ensure_ruleset protect-release-tags
request --method GET "$base/vulnerability-alerts"

verify_value() {
    local endpoint=$1 filter=$2 expected=$3 result
    if [[ $dry_run = true ]]; then
        plan api "${headers[@]}" --method GET "$endpoint" --jq "$filter"
    else
        result=$(gh api "${headers[@]}" --method GET "$endpoint" --jq "$filter")
        [[ $result = "$expected" ]] || die "Live verification failed for $endpoint"
    fi
}
verify_value "$base/private-vulnerability-reporting" '.enabled' true
verify_value "$base/automated-security-fixes" '.enabled and (.paused == false)' true
verify_value "$base" '[.delete_branch_on_merge,.allow_update_branch,.has_discussions,.has_wiki,.has_projects] | map(tostring) | join(",")' \
    "true,true,$discussions,$wiki,$projects"
if [[ $secret_scanning = true ]]; then
    verify_value "$base" '[.security_and_analysis.secret_scanning.status,.security_and_analysis.secret_scanning_push_protection.status] | join(",")' \
        "enabled,enabled"
fi
