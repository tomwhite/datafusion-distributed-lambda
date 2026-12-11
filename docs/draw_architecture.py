"""Draws architecture.svg, beside this script: top-lineitems' plan on DFD's
workers and on map-lambda. Run with `python3 docs/draw_architecture.py`."""

from pathlib import Path

ORANGE, BLUE, RED, GREEN, GREY, INK = "#e8890c", "#1f6fd1", "#d93030", "#2e9e4f", "#6b6b6b", "#1d1d1d"
W, H = 1440, 770
out = []


def add(s):
    out.append(s)


def text(x, y, s, size=13, fill=INK, anchor="middle", weight="normal", style="normal"):
    s = s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
    add(f'<text x="{x}" y="{y}" font-size="{size}" fill="{fill}" text-anchor="{anchor}" '
        f'font-weight="{weight}" font-style="{style}">{s}</text>')


def box(x, y, w, h, stroke, dash=None, rx=10, width=1.5, fill="none"):
    d = f' stroke-dasharray="{dash}"' if dash else ""
    add(f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="{rx}" fill="{fill}" '
        f'stroke="{stroke}" stroke-width="{width}"{d}/>')


def op(cx, y, w, label, boundary=False):
    colour = RED if boundary else INK
    box(cx - w / 2, y, w, 28, colour, rx=7, width=1.2, fill="#ffffff")
    text(cx, y + 18.5, label, size=12 if w > 150 else 11.5, fill=colour)


def arrow(x1, y1, x2, y2, dashed=False, colour=INK):
    d = ' stroke-dasharray="5 4"' if dashed else ""
    marker = "open" if not dashed else "openGrey"
    add(f'<line x1="{x1}" y1="{y1}" x2="{x2}" y2="{y2}" stroke="{colour}" stroke-width="1.3"{d} '
        f'marker-end="url(#{marker})"/>')


def panel(X, lambda_):
    mid = X + 340
    title = "On map-lambda" if lambda_ else "On DFD's workers"
    text(mid, 62, title, size=20, weight="bold")

    # head stage
    box(X + 20, 84, 640, 134, ORANGE, dash="2 4")
    text(X + 32, 211, "head stage", size=12, fill=ORANGE, anchor="start", weight="bold")
    box(mid - 150, 98, 300, 106, BLUE, dash="7 5")
    op(mid, 106, 260, "SortPreservingMergeExec")
    op(mid, 140, 260, "NetworkCoalesceExec", boundary=True)
    text(mid - 140, 194, "the client" if lambda_ else "the coordinator", size=11, fill=GREY, anchor="start", style="italic")

    if lambda_:
        box(X + 8, 236, 664, 342, GREEN, dash="9 5", width=2)
        text(X + 662, 572, "one map_unordered call", size=12, fill=GREEN, anchor="end", weight="bold")

    dispatchers = [X + 190, X + 490]
    if lambda_:
        for i, cx in enumerate(dispatchers):
            box(cx - 100, 258, 200, 44, GREY, dash="3 3")
            text(cx, 285, f"dispatcher {i}", size=12, fill=GREY, style="italic")

    # leaf stage
    box(X + 20, 340, 640, 216, ORANGE, dash="2 4")
    text(X + 32, 549, "stage 1: leaf", size=12, fill=ORANGE, anchor="start", weight="bold")
    leaves = [X + 100, X + 260, X + 420, X + 580]
    for i, cx in enumerate(leaves):
        box(cx - 75, 354, 150, 172, BLUE, dash="7 5")
        op(cx, 362, 138, "SortExec (TopK)")
        op(cx, 398, 138, "DistributedLeafExec")
        op(cx, 434, 138, f"DataSourceExec (t{i})")
        text(cx, 484, f"t{i}: stage invocation" if lambda_ else f"t{i}, on a worker", size=11, fill=GREY, style="italic")
        text(cx, 502, "its own file ranges", size=11, fill=GREY, style="italic")

    # data up, and on Lambda invocations down
    if lambda_:
        for i, cx in enumerate(dispatchers):
            hx = mid - 30 + 60 * i
            arrow(hx - 8, 206, cx - 8, 256, dashed=True, colour=GREY)
            arrow(cx + 6, 256, hx + 6, 206)
            for leaf in leaves[2 * i: 2 * i + 2]:
                bx = cx + (leaf - cx) * 0.3
                arrow(bx - 8, 304, leaf - 8, 352, dashed=True, colour=GREY)
                arrow(leaf + 6, 352, bx + 6, 304)
    else:
        for i, leaf in enumerate(leaves):
            arrow(leaf, 352, mid - 45 + 30 * i, 206)

    notes = [
        "Tasks run on long-lived gRPC workers. The coordinator",
        "sends every task its plan first; the head then pulls",
        "each task's output over Arrow Flight, as it reads.",
    ] if not lambda_ else [
        "The client invokes the dispatchers; each invokes its",
        "workers, with the task's plan in the invocation. Each",
        "output streams back through its dispatcher to the client.",
    ]
    for j, line in enumerate(notes):
        text(mid, 620 + 20 * j, line, size=13, fill=INK)


add(f'<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{H}" viewBox="0 0 {W} {H}" '
    'font-family="Helvetica, Arial, sans-serif">')
add('<defs>'
    '<marker id="open" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="9" markerHeight="9" orient="auto">'
    f'<path d="M0,0 L10,5 L0,10" fill="none" stroke="{INK}" stroke-width="1.3"/></marker>'
    '<marker id="openGrey" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="9" markerHeight="9" orient="auto">'
    f'<path d="M0,0 L10,5 L0,10" fill="none" stroke="{GREY}" stroke-width="1.3"/></marker>'
    '</defs>')
add(f'<rect width="{W}" height="{H}" fill="#ffffff"/>')
text(W / 2, 30, "The top 5 lineitems by price, as DFD plans it: a top-N in 4 leaf tasks, merged in the head",
     size=16, fill=GREY)
panel(20, False)
add(f'<line x1="{W/2}" y1="50" x2="{W/2}" y2="690" stroke="#d0d0d0" stroke-width="1"/>')
panel(740, True)

# legend
y = 740
items = [
    ("stage", ORANGE, "2 4", "box"), ("task", BLUE, "7 5", "box"),
    ("network boundary", RED, None, "box"), ("map-lambda call", GREEN, "9 5", "box"),
    ("dispatcher", GREY, "3 3", "box"), ("data", INK, None, "line"), ("invocation", GREY, "5 4", "line"),
]
x = 90
for label, colour, dash, kind in items:
    if kind == "box":
        box(x, y - 14, 36, 20, colour, dash=dash, rx=5)
    else:
        d = f' stroke-dasharray="{dash}"' if dash else ""
        marker = "openGrey" if dash else "open"
        add(f'<line x1="{x}" y1="{y-4}" x2="{x+36}" y2="{y-4}" stroke="{colour}" stroke-width="1.3"{d} '
            f'marker-end="url(#{marker})"/>')
    text(x + 46, y + 1, label, size=13, anchor="start")
    x += 46 + 9 * len(label) + 44
add("</svg>")
(Path(__file__).parent / "architecture.svg").write_text("\n".join(out) + "\n")
