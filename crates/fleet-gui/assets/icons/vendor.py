#!/usr/bin/env python3
"""Vendor the icons fleet-gui uses from the pinned upstream npm tarballs.

usage: vendor.py LUCIDE_PACKAGE_DIR OCTICONS_PACKAGE_DIR OUT_DIR
       vendor.py LUCIDE_PACKAGE_DIR OCTICONS_PACKAGE_DIR OUT_DIR --octicons NAME [NAME ...]

Lucide (lucide-static 1.59.0, ISC) is copied as-is minus the class attribute
and the license comment. Octicons (@primer/octicons 19.40.0, MIT) uses the 24px
set; each glyph's viewBox is inset to optically match Lucide's 2px strokes, with
the insets Canopy's icon manifest uses.
"""
import argparse
import re
from pathlib import Path

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("lucide_dir", type=Path)
parser.add_argument("octicons_dir", type=Path)
parser.add_argument("out_dir", type=Path)
parser.add_argument(
    "--octicons",
    nargs="+",
    metavar="NAME",
    help="vendor only these Octicons; leave every other asset untouched",
)
args = parser.parse_args()
lucide_dir, octicons_dir, out = args.lucide_dir, args.octicons_dir, args.out_dir

LUCIDE = """arrow-down arrow-right-left arrow-up bot check chevron-down chevron-right circle-alert circle-check circle-dashed
circle-help circle-pause circle-stop circle-x folder info loader-circle moon network
panel-left pause play plus refresh-cw search settings square sun terminal
triangle-alert x
brain file-text file-pen globe wrench list-checks trash-2 pencil ellipsis chevron-left rotate-ccw puzzle clock
paperclip image focus square-kanban pin pin-off list-filter""".split()

# name -> inset on the 24 grid
OCTICONS = {
    "git-branch": 0.5,
    "git-commit": 0,
    "git-merge": 0.5,
    "git-pull-request": 0.5,
    "git-pull-request-draft": 0.5,
    "git-merge-queue": 0.5,
    "git-pull-request-closed": 0.5,
    "repo": 2,
    "repo-forked": 0.5,
    "file-diff": 1,
    "diff-modified": 0,
    "alert": 0.5,
}

if args.octicons is None:
    for name in LUCIDE:
        text = (lucide_dir / "icons" / f"{name}.svg").read_text()
        text = re.sub(r"<!--.*?-->\s*", "", text, flags=re.S)
        text = re.sub(r'\s+class="[^"]*"', "", text)
        text = re.sub(r"\s+", " ", text).replace('" >', '">').replace("> <", "><").strip()
        (out / "lucide" / f"{name}.svg").write_text(text + "\n")
    names = OCTICONS.items()
else:
    unknown = sorted(set(args.octicons).difference(OCTICONS))
    if unknown:
        parser.error(f"unknown Octicon name(s): {', '.join(unknown)}")
    names = ((name, OCTICONS[name]) for name in args.octicons)

for name, inset in names:
    text = (octicons_dir / "build" / "svg" / f"{name}-24.svg").read_text().strip()
    side = 24 - 2 * inset
    text = re.sub(r'viewBox="[^"]*"', f'viewBox="{inset:g} {inset:g} {side:g} {side:g}"', text)
    (out / "octicons" / f"{name}.svg").write_text(text + "\n")
print((len(LUCIDE) if args.octicons is None else 0), "lucide,", len(args.octicons or OCTICONS), "octicons")
