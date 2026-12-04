"""Draw the two explanatory figures for the report (Abb. 1 hash ring, Abb. 2a SET sequence).

Run from the repository root:  python figs/draw_figures.py [output_dir]
The ring is schematic (hand-placed points); the placement rule drawn is the one in common/ring.py.
"""
import math
import os
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt                       # noqa: E402
from matplotlib.patches import Arc, FancyArrowPatch, FancyBboxPatch, Wedge  # noqa: E402


INK, INK_2, GRID, SURFACE = "#0b0b0b", "#52514e", "#e4e3df", "#ffffff"
COLORS = {5000: "#2a78d6", 5001: "#eb6834", 5002: "#1d9e74", 5003: "#8a5cd6"}

plt.rcParams.update({
    "font.family": "DejaVu Sans", "font.size": 10,
    "figure.facecolor": SURFACE, "savefig.dpi": 300, "savefig.bbox": "tight",
})

def xy(angle, r=1.0):
    """0 degrees at the top, clockwise (the ring is read clockwise)."""
    a = math.radians(angle)
    return r * math.sin(a), r * math.cos(a)


# Schematic positions (degrees, clockwise from the top), chosen so that labels do not overlap.
# The real positions come from MD5 (common/ring.py); the rule drawn here is the same.
POINTS = {5000: [20, 140, 255], 5001: [75, 200, 315], 5002: [110, 170, 345]}
NEW_POINTS = {5003: [50, 230, 290]}
KEYS = {"stadt1": 95, "stadt2": 275}


def owner_of(angle, points):
    """First point clockwise after the key's position (ties go to the next point)."""
    pa, pp = min(points, key=lambda t: ((t[0] - angle) % 360) or 360)
    return pa, pp


def draw_ring(ax, title, with_new):
    pts = {**POINTS, **(NEW_POINTS if with_new else {})}
    points = sorted((a, p) for p, angles in pts.items() for a in angles)
    old_points = sorted((a, p) for p, angles in POINTS.items() for a in angles)

    ax.set_aspect("equal")
    ax.axis("off")
    ax.set_xlim(-1.7, 1.7)
    ax.set_ylim(-1.45, 1.85)
    ax.set_title(title, loc="left", fontsize=11, fontweight="bold", color=INK)

    if with_new:
        for i, (a, p) in enumerate(points):
            if p in NEW_POINTS:
                prev = points[i - 1][0]
                ax.add_patch(Wedge((0, 0), 1.09, 90 - a, 90 - prev, width=0.18,
                                   facecolor=COLORS[p], alpha=0.22, edgecolor="none"))

    ax.add_patch(plt.Circle((0, 0), 1.0, fill=False, color=GRID, linewidth=6))
    ax.add_patch(plt.Circle((0, 0), 1.0, fill=False, color=INK_2, linewidth=1.2))
    ax.annotate("", xy=xy(10, 1.5), xytext=xy(-10, 1.5),
                arrowprops=dict(arrowstyle="-|>", color=INK_2, linewidth=1,
                                connectionstyle="arc3,rad=-0.12"))
    ax.text(*xy(0, 1.6), "Uhrzeigersinn", ha="center", va="bottom", fontsize=8, color=INK_2)

    for p, angles in pts.items():
        for n, a in enumerate(angles):
            x, y = xy(a)
            ax.plot(x, y, "o", markersize=10, color=COLORS[p],
                    markeredgecolor=INK if p in NEW_POINTS else SURFACE, markeredgewidth=1.3, zorder=4)
            lx, ly = xy(a, 1.28)
            ax.text(lx, ly, f"{p}#{n}", ha="center", va="center", fontsize=8,
                    color=COLORS[p], fontweight="bold")

    for key, a in KEYS.items():
        target, owner = owner_of(a, points)
        _, before = owner_of(a, old_points)
        span = (target - a) % 360
        ax.add_patch(Arc((0, 0), 2.0, 2.0, theta1=90 - target + 4, theta2=90 - a,
                         color=COLORS[owner], linewidth=3.2, zorder=3))
        ax.annotate("", xy=xy(target - 1, 1.0), xytext=xy(target - 6, 1.0),
                    arrowprops=dict(arrowstyle="-|>", color=COLORS[owner], linewidth=2.5,
                                    mutation_scale=16), zorder=3)
        kx, ky = xy(a)
        ax.plot(kx, ky, marker="X", markersize=11, color=INK, markeredgecolor=SURFACE, zorder=5)
        note = ""
        if with_new:
            note = "\n(unverändert)" if owner == before else f"\n(vorher {before})"
        lx, ly = xy(a, 0.86)
        ly += {"stadt1": -0.3, "stadt2": 0.25}.get(key, 0)
        ax.text(lx, ly, f"„{key}“ → {owner}{note}", ha="left" if lx < 0 else "right",
                va="center", fontsize=9, color=INK,
                bbox=dict(boxstyle="round,pad=0.25", facecolor=SURFACE, edgecolor="none", alpha=0.9))


def ring_figure(out):
    fig, (left, right) = plt.subplots(1, 2, figsize=(10.5, 5.6))
    draw_ring(left, "(a) Drei Server, je drei virtuelle Knoten", with_new=False)
    draw_ring(right, "(b) Server 5003 kommt hinzu", with_new=True)

    handles = [plt.Line2D([], [], marker="o", linestyle="", color=COLORS[p], markersize=8,
                          label=f"Server 127.0.0.1:{p}") for p in (5000, 5001, 5002, 5003)]
    handles.append(plt.Line2D([], [], marker="X", linestyle="", color=INK, markersize=8,
                              label="Schlüssel (Position = Hashwert)"))
    handles.append(plt.Rectangle((0, 0), 1, 1, facecolor=COLORS[5003], alpha=0.22,
                                 label="Abschnitte, die 5003 übernimmt"))
    fig.legend(handles=handles, loc="lower center", ncol=3, frameon=False, fontsize=8.5,
               bbox_to_anchor=(0.5, -0.02))
    fig.text(0.5, -0.07, "Schematische Darstellung. Im System liegen die Punkte an den MD5-Hashwerten "
             "(common/ring.py), mit 50 virtuellen Knoten pro Server.", ha="center", fontsize=8, color=INK_2)
    for ext in ("png", "pdf"):
        fig.savefig(os.path.join(out, f"abb_ring.{ext}"))
    plt.close(fig)


def seq_figure(out):
    actors = ["Client", "Primary\n(5000)", "Backup 1\n(5001)", "Backup 2\n(5002)"]
    xs = [0, 3, 6, 9]
    top, bottom = 0, -11.5
    fig, ax = plt.subplots(figsize=(9, 7.0))
    ax.axis("off")
    ax.set_xlim(-1.4, 10.6)
    ax.set_ylim(bottom - 0.3, 1.2)

    for x, name in zip(xs, actors):
        ax.add_patch(FancyBboxPatch((x - 0.85, top), 1.7, 0.9, boxstyle="round,pad=0.02,rounding_size=0.12",
                                    facecolor="#f3f2ef", edgecolor=INK_2, linewidth=1))
        ax.text(x, top + 0.45, name, ha="center", va="center", fontsize=9.5, fontweight="bold", color=INK)
        ax.plot([x, x], [top, bottom], color=INK_2, linewidth=1, linestyle=(0, (4, 3)), zorder=0)

    def msg(y, a, b, text, dashed=False, color=INK):
        ax.add_patch(FancyArrowPatch((xs[a], y), (xs[b], y), arrowstyle="-|>", mutation_scale=12,
                                     color=color, linewidth=1.3,
                                     linestyle=(0, (4, 2)) if dashed else "-"))
        step = 1 if b > a else -1
        mid = (xs[a] + xs[a + step]) / 2      # label next to the sender
        ax.text(mid, y + 0.1, text, ha="center", va="bottom", fontsize=9, zorder=3,
                family="DejaVu Sans Mono", color=color,
                bbox=dict(boxstyle="square,pad=0.1", facecolor=SURFACE, edgecolor="none"))

    def note(y, x, text, h=0.55, w=2.6):
        ax.add_patch(FancyBboxPatch((x - w / 2, y - h / 2), w, h, boxstyle="round,pad=0.02,rounding_size=0.08",
                                    facecolor="#fff7d6", edgecolor="#c9b458", linewidth=0.8, zorder=3))
        ax.text(x, y, text, ha="center", va="center", fontsize=8.5, color=INK, zorder=4)

    def section(y, text):
        ax.plot([-1.2, 10.4], [y, y], color=GRID, linewidth=1)
        ax.text(-1.2, y + 0.08, text, ha="left", va="bottom", fontsize=8.5, color=INK_2, style="italic",
                zorder=3, bbox=dict(boxstyle="square,pad=0.15", facecolor=SURFACE, edgecolor="none"))

    section(-0.55, "Normalfall: beide Backups erreichbar")
    msg(-1.25, 0, 1, "SET stadt1 Istanbul")
    note(-2.0, 3, "Store: Prüfen + Schreiben\nunter Sperre, seq = 7, Sperre frei", h=0.75, w=3.9)
    msg(-2.95, 1, 2, "REPL 7 stadt1 Istanbul")
    msg(-3.55, 2, 1, "OK", dashed=True)
    msg(-4.25, 1, 3, "REPL 7 stadt1 Istanbul")
    msg(-4.85, 3, 1, "OK", dashed=True)
    msg(-5.5, 1, 0, "OK", dashed=True)

    section(-6.2, "Backup 2 nicht erreichbar")
    msg(-6.9, 0, 1, "SET stadt2 Bursa")
    note(-7.55, 3, "seq = 8", h=0.42, w=1.4)
    msg(-8.25, 1, 2, "REPL 8 stadt2 Bursa")
    msg(-8.85, 2, 1, "OK", dashed=True)
    msg(-9.55, 1, 3, "REPL 8 stadt2 Bursa", color="#b3261e")
    ax.plot(xs[3], -9.55, marker="x", markersize=12, color="#b3261e", markeredgewidth=2, zorder=5)
    note(-10.3, 6.0, "Timeout 1 s → Backup 2 „behind“,\nbis zum nächsten SYNC übersprungen", h=0.72, w=4.2)
    msg(-11.1, 1, 0, "OK", dashed=True)

    fig.text(0.5, 0.07, "Durchgezogen: Anfrage, gestrichelt: Antwort. Die Kopien werden nacheinander gesendet; "
             "der Client erhält OK erst nach allen erreichbaren Backups.", ha="center", fontsize=8, color=INK_2)
    for ext in ("png", "pdf"):
        fig.savefig(os.path.join(out, f"abb_set_ablauf.{ext}"))
    plt.close(fig)


if __name__ == "__main__":
    out = sys.argv[1] if len(sys.argv) > 1 else os.path.join("docs", "figures")
    os.makedirs(out, exist_ok=True)
    ring_figure(out)
    seq_figure(out)
    print("written:", out)
