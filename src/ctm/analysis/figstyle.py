"""One plain figure style for the report: Okabe-Ito colours (colour-blind safe), markers and line styles as a
second cue, no decorative elements, sizes chosen for a single report column (6.5 in wide)."""

from __future__ import annotations

from pathlib import Path

OKABE_ITO = ["#0072B2", "#D55E00", "#009E73", "#CC79A7", "#E69F00", "#56B4E9", "#000000", "#F0E442"]
MARKERS = ["o", "s", "^", "D", "v", "P", "X", "*"]
LINESTYLES = ["-", "--", "-.", ":", "-", "--", "-.", ":"]
GREY = "#7f7f7f"


def apply_style() -> None:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    plt.rcParams.update({
        "font.family": "DejaVu Sans", "font.size": 9, "axes.titlesize": 10, "axes.labelsize": 9,
        "xtick.labelsize": 8, "ytick.labelsize": 8, "legend.fontsize": 8, "legend.frameon": False,
        "axes.spines.top": False, "axes.spines.right": False, "axes.grid": True, "grid.color": "#e5e5e5",
        "grid.linewidth": 0.6, "axes.axisbelow": True, "figure.dpi": 100, "savefig.dpi": 200,
        "savefig.bbox": "tight", "svg.fonttype": "none", "lines.linewidth": 1.6, "lines.markersize": 4,
    })


def save(fig, out_dir: Path, stem: str, svg: bool = True) -> list[Path]:
    """Write ``stem``.png (and .svg) into out_dir; returns the written paths."""
    out_dir.mkdir(parents=True, exist_ok=True)
    paths = [out_dir / f"{stem}.png"]
    fig.savefig(paths[0], metadata={"Software": None})
    if svg:
        paths.append(out_dir / f"{stem}.svg")
        fig.savefig(paths[1], metadata={"Date": None, "Creator": None})
    return paths
