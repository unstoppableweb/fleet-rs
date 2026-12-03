"""Builds fleet's app icon from source.png (see ../SOURCES.txt).

Run with Pillow and numpy installed:  python3 make_icon.py
then:  iconutil -c icns AppIcon.iconset -o AppIcon.icns && rm -r AppIcon.iconset
"""
from pathlib import Path

from PIL import Image, ImageFilter, ImageDraw
import numpy as np

HERE = Path(__file__).resolve().parent
SRC, OUT = HERE / "source.png", HERE / "app-icon-1024.png"
C = 1024            # canvas
B = 824             # squircle body (Apple macOS template)
O = (C - B) // 2    # 100 px margin
SS = 4              # supersampling for the mask

def squircle_mask(size, n=5.0):
    s = size * SS
    y, x = np.mgrid[0:s, 0:s].astype(np.float64)
    u = np.abs((x + 0.5) / s * 2 - 1); v = np.abs((y + 0.5) / s * 2 - 1)
    inside = (u ** n + v ** n) <= 1.0
    m = Image.fromarray((inside * 255).astype(np.uint8))
    return m.resize((size, size), Image.LANCZOS)

# 1. Cut the ship out of its black background: alpha from brightness, colour un-premultiplied.
src = np.asarray(Image.open(SRC).convert("RGB")).astype(np.float64)
lum = src.max(axis=2)
alpha = np.clip((lum - 3.0) / (22.0 - 3.0), 0, 1)
rgb = np.where(alpha[..., None] > 0, src / np.maximum(alpha[..., None], 1e-6), 0)
rgb = np.clip(rgb, 0, 255)
ship = Image.fromarray(np.dstack([rgb, alpha * 255]).astype(np.uint8), "RGBA")
ship = ship.crop((138, 182, 1141, 1132))          # content bbox

# 2. Tile: vertical gradient, near-black, cool tint; faint rim.
grad = np.linspace(0, 1, B)[:, None]
top, bot = np.array([30, 34, 42]), np.array([8, 9, 12])
tile_rgb = np.broadcast_to((top * (1 - grad) + bot * grad)[:, None, :], (B, B, 3))
tile = Image.fromarray(tile_rgb.astype(np.uint8), "RGB").convert("RGBA")
mask = squircle_mask(B)

# soft light from above, behind the ship
glow = Image.new("L", (B, B), 0)
ImageDraw.Draw(glow).ellipse((B*0.12, B*0.05, B*0.88, B*0.80), fill=46)
glow = glow.filter(ImageFilter.GaussianBlur(B * 0.12))
tile = Image.composite(Image.new("RGBA", (B, B), (70, 120, 130, 255)), tile, glow)

# 3. Ship, ~80% of the body width, centred on its bbox.
target_w = int(B * 0.80)
scale = target_w / ship.width
ship = ship.resize((target_w, round(ship.height * scale)), Image.LANCZOS)
sx = (B - ship.width) // 2
sy = (B - ship.height) // 2 + int(B * 0.01)
tile.alpha_composite(ship, (sx, sy))

# rim: 2 px inner stroke, light at the top fading down
rim = Image.new("L", (B, B), 0)
inner = squircle_mask(B - 4).resize((B - 4, B - 4))
rim_full = mask.copy(); rim_full.paste(0, (2, 2), inner)  # ring
fade = Image.fromarray((np.linspace(70, 18, B)[:, None].repeat(B, 1)).astype(np.uint8))
rim = Image.fromarray((np.asarray(rim_full).astype(np.float64) / 255 * np.asarray(fade)).astype(np.uint8))
tile = Image.composite(Image.new("RGBA", (B, B), (255, 255, 255, 255)), tile, rim)
tile.putalpha(mask)

# 4. Canvas with the template's soft drop shadow.
canvas = Image.new("RGBA", (C, C), (0, 0, 0, 0))
shadow = Image.new("RGBA", (C, C), (0, 0, 0, 0))
sh = Image.new("RGBA", (B, B), (0, 0, 0, 110)); sh.putalpha(mask.point(lambda a: a * 110 // 255))
shadow.alpha_composite(sh, (O, O + 12))
shadow = shadow.filter(ImageFilter.GaussianBlur(14))
canvas.alpha_composite(shadow)
canvas.alpha_composite(tile, (O, O))
canvas.save(OUT, optimize=True)
print("ok", OUT)

# 5. The 512 px copy the app embeds (Dock tiles top out at 256 pt = 512 px), and
#    an iconset for a future .app bundle (`iconutil -c icns AppIcon.iconset`).
canvas.resize((512, 512), Image.LANCZOS).save(HERE / "app-icon-512.png", optimize=True)
iconset = HERE / "AppIcon.iconset"
iconset.mkdir(exist_ok=True)
for pt in (16, 32, 128, 256, 512):
    for scale in (1, 2):
        px = pt * scale
        name = f"icon_{pt}x{pt}{'@2x' if scale == 2 else ''}.png"
        canvas.resize((px, px), Image.LANCZOS).save(iconset / name, optimize=True)
