"""Start or resume the runtime campaign. Needs separate Driver approval.

    python -B -m tests.runtime_campaign.run --profile <name> --campaign <id> --receipts <folder>
        --approval APPROVE_PHASE_9_TEST_ONLY:<id> [--stop-after <step>] [--alert-confirmed]

``--stop-after`` ends a session at a safe point. The same command continues later with the
same commit. Receipts belong outside the repository, because it has to stay clean.
"""
import argparse
from pathlib import Path
import sys

from tests.runtime_campaign import driver

ROOT = Path(__file__).resolve().parents[2]


def main(argv=None, platform=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    for name in ("profile", "campaign", "receipts", "approval"):
        parser.add_argument(f"--{name}", required=True)
    parser.add_argument("--stop-after", choices=[spec.name for spec in driver.STEPS])
    parser.add_argument("--alert-confirmed", action="store_true")
    args = parser.parse_args(argv)
    config = driver.CampaignConfig(campaign_id=args.campaign, receipts_dir=Path(args.receipts),
                                   target_schema=driver.REQUIRED_SCHEMA, profile=args.profile,
                                   approval_text=args.approval, repo_root=ROOT)
    commit, _ = driver.validate_start(config)  # before any client or session exists
    from tests.runtime_campaign.steps import Steps
    if platform is None:
        from tests.runtime_campaign.platform import DatabricksPlatform
        platform = DatabricksPlatform(args.profile)
    try:
        report = driver.run_campaign(config, Steps(platform, config, commit, args.alert_confirmed).handlers(),
                                     stop_after=args.stop_after)
    finally:
        platform.close()
    if report.status == "PAUSED":
        print(f"Paused in {report.stopped_at}: {report.pause_reason}")
    print(f"{report.status}: {len(report.skipped_steps)} earlier and {len(report.executed_steps)} new steps"
          + (f", stopped at {report.stopped_at}" if report.stopped_at else ""))
    return 0 if report.status == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
