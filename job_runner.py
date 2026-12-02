#!/usr/bin/env python3
"""Independent supervisor for a single request launched by the web app."""

import json
import sys

from app import run_job


def main():
    if len(sys.argv) != 5:
        raise SystemExit("Usage: job_runner.py <uuid> <request-name> <output-dir> <command-json>")
    request_uuid, request_name, output_dir, command_json = sys.argv[1:]
    command = json.loads(command_json)
    if not isinstance(command, list) or not command or not all(isinstance(item, str) for item in command):
        raise ValueError("Job command must be a nonempty list of strings.")
    run_job(request_uuid, request_name, command, output_dir)


if __name__ == "__main__":
    main()
