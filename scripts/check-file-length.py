import os
import subprocess
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
LIMIT = 1000
MARKER = "// file-length-exemption:"
EXCLUSIONS = [
    ":(exclude)vendor/**",  # Vendored dependencies.
    ":(exclude,glob)packages/*/src/generated/**",  # OpenAPI clients and contracts.
    ":(exclude)*.gen.ts",  # Generated modules, including TanStack route trees.
    ":(exclude)apps/admin/src/components/ui/**",  # shadcn components.
    ":(exclude)apps/admin/src/hooks/use-mobile.ts",  # shadcn sidebar hook.
    ":(exclude)apps/admin/src/paraglide/**",  # Paraglide messages and declarations.
]


def check_file(path):
    count = 0
    exemptions = 0
    problems = []
    with path.open(encoding="utf-8", newline="\n") as source:
        for count, line in enumerate(source, 1):
            comment = line.lstrip()
            if not comment.startswith(MARKER):
                continue
            exemptions += 1
            if count != 1:
                problems.append(f"exemption on line {count} must be on the first line")
            if not comment[len(MARKER):].strip():
                problems.append(f"empty exemption reason on line {count}")
            elif not line.startswith(MARKER + " "):
                problems.append(f"expected '{MARKER} <reason>' on line {count}")

    if exemptions > 1:
        problems.append("more than one exemption")
    if count > LIMIT and not exemptions:
        problems.append(f"over {LIMIT} lines without a first-line exemption")
    if count <= LIMIT and exemptions:
        problems.append(f"remove the exemption at {LIMIT} lines or fewer")
    return count, problems


def main():
    paths = subprocess.check_output(
        ["git", "ls-files", "-z", "--", "*.rs", "*.ts", "*.tsx", *EXCLUSIONS],
        cwd=ROOT,
    )
    failed = False
    for raw in paths.split(b"\0"):
        if not raw:
            continue
        path = os.fsdecode(raw)
        count, problems = check_file(ROOT / path)
        for problem in problems:
            print(f"{path}: {count}: {problem}")
            failed = True
    if failed:
        return 1
    print("Rust and TypeScript file lengths OK")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
