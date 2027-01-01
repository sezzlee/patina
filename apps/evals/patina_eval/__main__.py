import argparse
from decimal import Decimal
from pathlib import Path
from typing import get_args

from .fixtures import ROOT


def main():
    from .contract import Suite

    parser = argparse.ArgumentParser(allow_abbrev=False)
    parser.add_argument(
        "command",
        choices=[
            "run",
            "compare",
            "shortcut",
            "calibrate",
            "estimate",
            "split",
            "audit",
            "review",
            "generate",
            "canary",
            "fetch",
            "privacy",
        ],
    )
    parser.add_argument("--manifest", type=Path, default=None)
    parser.add_argument(
        "--calibration",
        type=Path,
        default=Path("runs/calibration-decomposition"),
        help="single-agent evidence directory for decomposition comparisons",
    )
    parser.add_argument("--out", type=Path, default=None)
    parser.add_argument("--suite", choices=get_args(Suite))
    parser.add_argument("--aa", action="store_true")
    parser.add_argument("--expected-retries", type=Decimal, default=Decimal(0))
    parser.add_argument("--grader-calls", type=int, default=0)
    parser.add_argument("--grader-usd", type=Decimal, default=Decimal(0))
    parser.add_argument(
        "--pages",
        type=int,
        default=0,
        help="discover candidate Prozorro tenders instead of fetching the pinned selection",
    )
    parser.add_argument("--approve-calibration", action="store_true")
    parser.add_argument("--approve-comparison", action="store_true")
    args = parser.parse_args()
    if args.approve_comparison and args.command != "run":
        parser.error("--approve-comparison applies only to run")
    if args.suite == "decomposition" and args.command in ("generate", "audit", "split"):
        from .suites import decomposition

        if args.command == "generate":
            decomposition.rebuild()
        if args.command == "split":
            for task, split in decomposition.splits(decomposition.SEED).items():
                print(task, split)
            return
        return print(decomposition.audit())
    if args.suite and args.command != "calibrate":
        parser.error(
            "--suite applies to calibration and decomposition fixture commands"
        )
    if args.command == "calibrate":
        from .calibration import fixture_options, plan, report
        from .contract import Calibration

        if args.aa:
            parser.error("calibration uses one arm")
        try:
            template = (
                "calibration-decomposition.toml"
                if args.suite == "decomposition"
                else "calibration.toml"
            )
            config = Calibration.read(
                args.manifest or ROOT / "manifests" / template, args.suite
            )
            fixture_options(config, preview=True)
        except ValueError as exc:
            parser.error(str(exc))
        print(plan(config), flush=True)
        if not args.approve_calibration:
            return print(
                "Estimate only. Owner approval and --approve-calibration are required to run."
            )
        from .runner import run

        suffix = "4" if config.suite == "quotation" else config.suite
        folder = args.out or Path(f"runs/calibration-{suffix}")
        try:
            rows = run(config, folder, approved=args.approve_calibration)
        except ValueError as exc:
            parser.error(str(exc))
        summary = report(config, rows)
        (folder / "calibration.md").write_text(summary)
        return print(summary)
    if args.approve_calibration:
        parser.error("--approve-calibration applies only to calibrate")
    if args.command == "fetch":
        from .fixtures.fetch import fetch

        return fetch(args.pages)
    from .contract import LiveComparison, Manifest, splits
    from .documents import audit, baseline, canary, originals, privacy
    from .report import compare, estimate
    from .review import review

    if args.command == "privacy":
        return print(privacy())
    if args.command == "canary":
        return canary()
    if args.command == "shortcut":
        from .quotes import CASES

        for case in CASES:
            print(case.id, case.tier, baseline(case, originals(case)).score)
        return
    try:
        m = Manifest.read(args.manifest or ROOT / "manifests/pilot.toml")
    except ValueError as exc:
        parser.error(str(exc))
    if args.aa:
        m = m.aa()
    live = isinstance(m, LiveComparison)
    if args.approve_comparison and not live:
        parser.error("--approve-comparison requires a live comparison manifest")
    if args.out is None:
        name = (
            args.manifest.stem + ("-aa" if args.aa else "") if live else "quotation-4"
        )
        args.out = Path("runs") / name
    if live and args.command in ("run", "estimate"):
        from .calibration import comparison_plan

        if args.grader_calls or args.grader_usd:
            parser.error("live comparisons use programmatic grading")
        try:
            print(comparison_plan(m, args.expected_retries), flush=True)
        except ValueError as exc:
            parser.error(str(exc))
        if not args.approve_comparison:
            return print(
                "Estimate only. Owner approval and --approve-comparison are required to run."
            )
    if live and m.suite in ("discovery", "commands"):
        from .contract import WORKER_PILOTS

        pilot = WORKER_PILOTS[m.suite]
        if args.command in ("audit", "split"):
            return print(pilot.audit())
        if args.command == "review":
            for c in pilot.cases():
                print(c.id, c.turns[0])
                for label, output in c.examples().items():
                    print(label, output.text, c.score(output))
            return
    if args.command in ("generate", "review"):
        return review()
    if args.command == "audit":
        return print(audit())
    if args.command == "split":
        from .suites import decomposition

        assign = decomposition.splits if m.suite == "decomposition" else splits
        for task, split in assign(m.fingerprint.split_seed).items():
            print(task, split)
        return
    from .evidence import read_rows

    def check_baseline(manifest):
        if manifest.suite == "decomposition":
            from .calibration import require_headroom

            try:
                return require_headroom(manifest, args.calibration)
            except (OSError, ValueError) as exc:
                parser.error(f"check --calibration: {exc}")

    if args.command == "run":
        from .runner import run

        baseline = check_baseline(m)
        try:
            rows = run(m, args.out, approved=args.approve_comparison)
        except ValueError as exc:
            parser.error(str(exc))
    else:
        if live:
            snapshot = args.out / "manifest.json"
            if not snapshot.exists():
                parser.error("no saved comparison manifest")
            saved = LiveComparison.model_validate_json(snapshot.read_bytes())
            m = m.model_copy(
                update={"profile": saved.profile, "deployment": saved.deployment}
            )
            if m.digest != saved.digest:
                parser.error("comparison manifest differs from saved run")
        baseline = check_baseline(m)
        rows = read_rows(args.out, m)
    if not rows:
        parser.error("no pilot rows")
    if args.command == "estimate":
        print(
            estimate(m, rows, args.expected_retries, args.grader_calls, args.grader_usd)
        )
    else:
        report = compare(m, rows)
        if baseline:
            report = baseline + "\n\n" + report
        (args.out / "comparison.md").write_text(report)
        print(report)


if __name__ == "__main__":
    main()
