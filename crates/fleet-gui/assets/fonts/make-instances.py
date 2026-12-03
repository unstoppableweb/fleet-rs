#!/usr/bin/env python3
"""Pin Inter 4.1's variable font to static instances GPUI can select by weight.

GPUI's text system picks one face per (family, weight) from the registered
fonts and never applies variable axes, so the 400 and 450 weights fleet needs
are cut from the official InterVariable.ttf with fontTools' instancer
(opsz=14, the text optical size).

usage: make-instances.py InterVariable.ttf OUT_DIR
"""
import sys
from fontTools.ttLib import TTFont
from fontTools.varLib import instancer

src, out = sys.argv[1], sys.argv[2]
for wght, style in ((400, "Regular"), (450, "Medium")):
    font = TTFont(src)
    inst = instancer.instantiateVariableFont(font, {"wght": wght, "opsz": 14}, inplace=False)
    name = inst["name"]
    ps = f"Inter-{style}"
    for rec in list(name.names):
        if rec.nameID in (1, 16):
            rec.string = "Inter"
        elif rec.nameID in (2, 17):
            rec.string = style
        elif rec.nameID == 4:
            rec.string = f"Inter {style}"
        elif rec.nameID == 6:
            rec.string = ps
        elif rec.nameID == 3:
            rec.string = f"4.1;{ps}"
    inst["OS/2"].usWeightClass = wght
    for tag in ("STAT", "MVAR"):
        if tag in inst:
            del inst[tag]
    inst.save(f"{out}/Inter-{style}-{wght}.ttf")
    print("wrote", style, wght)
