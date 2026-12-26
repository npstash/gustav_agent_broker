#!/usr/bin/env bash
# Launcher of the project.
#   run.sh test   run the tests of each component, then write one report with the line coverage of all runs
# Each component keeps its own venv. The report uses the coverage tool of the venv of broker_service.
set -uo pipefail
dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$dir"
case "${1:-}" in
    test)
        status=0
        data=()
        for component in broker_service client; do
            bash "components/$component/run.sh" test || status=1
            data+=("components/$component/.local_assets/coverage/.coverage")
        done
        # The union of the runs: a line that two runs measure counts one time. The data file and the reports stay in
        # .local_assets/coverage/: html/index.html and coverage.json.
        cov="$dir/.local_assets/coverage"
        mkdir -p "$cov"
        export COVERAGE_FILE="$cov/.coverage"
        python="components/broker_service/.local_assets/venv/bin/python"
        "$python" -m coverage erase
        "$python" -m coverage combine --keep "${data[@]}" || status=1
        for component in broker_service client; do
            echo "Line coverage of components/$component:"
            "$python" -m coverage report --include="components/$component/*" | tail -n 1
        done
        echo "Line coverage of the project:"
        "$python" -m coverage report || status=1
        "$python" -m coverage html --directory="$cov/html" --quiet || status=1
        "$python" -m coverage json -o "$cov/coverage.json" --quiet || status=1
        exit "$status"
        ;;
    *)
        echo "usage: run.sh test" >&2
        exit 2
        ;;
esac
