"""
live_dashboard.py  —  core logic + figure builder
Imported by app.py (Streamlit). Do NOT run this file directly.
"""

import matplotlib.pyplot as plt
import matplotlib.gridspec as gridspec
import matplotlib.patches as mpatches
import json, re, time, random
from collections import defaultdict
from datetime import datetime

# ─────────────────────────────────────────────
#  CONFIG
# ─────────────────────────────────────────────
TOPIC          = "web-logs"
MAX_MESSAGES   = 10_000
USE_REAL_KAFKA = False   # ← set True + start Kafka on localhost:9092

# ── Colour palette ────────────────────────────
BG       = "#0d0f1a"
PANEL    = "#131629"
BORDER   = "#1e2240"
TEXT_PRI = "#e0e0e0"
TEXT_MUT = "#6b7280"
C_BLUE   = "#60a5fa"
C_GREEN  = "#34d399"
C_AMBER  = "#fbbf24"
C_RED    = "#f87171"
C_PURPLE = "#a78bfa"
C_CYAN   = "#22d3ee"
C_ORANGE = "#fb923c"

# ─────────────────────────────────────────────
#  SHARED STATE  (reset each Streamlit run)
# ─────────────────────────────────────────────
def make_stats():
    return {
        "total"     : 0,
        "errors"    : 0,
        "suspicious": 0,
        "methods"   : defaultdict(int),
        "status"    : defaultdict(int),
        "hourly"    : defaultdict(int),
        "top_ips"   : defaultdict(int),
        "top_urls"  : defaultdict(int),
    }

LOG_PAT = re.compile(
    r'^(\S+) \S+ \S+ \[([^\]]+)\] "(\S+) (\S+) \S+" (\d{3}) (\S+)'
)
SUSPICIOUS_URLS = {"/.env", "/wp-login.php", "/phpmyadmin", "/admin", "/../etc/passwd"}

# ─────────────────────────────────────────────
#  SYNTHETIC LOG GENERATOR
# ─────────────────────────────────────────────
_METHODS = ["GET"]*7 + ["POST"]*2 + ["PUT", "DELETE"]
_URLS = [
    "/", "/index.html", "/about", "/products", "/api/v1/users",
    "/api/v1/orders", "/static/app.js", "/static/style.css",
    "/login", "/logout", "/dashboard", "/search",
    "/.env", "/wp-login.php", "/admin", "/../etc/passwd",
]
_STATUS = ([200]*58 + [301]*5 + [302]*5 + [304]*5 +
           [400]*5 + [401]*3 + [403]*3 + [404]*8 + [500]*4 + [503]*2)
_IPS = [f"192.168.{random.randint(0,5)}.{random.randint(1,254)}" for _ in range(40)]

def _fake_log():
    ip     = random.choice(_IPS)
    method = random.choice(_METHODS)
    url    = random.choice(_URLS)
    if random.random() < 0.02:
        url = random.choice(list(SUSPICIOUS_URLS))
    status = random.choice(_STATUS)
    hour   = random.randint(0, 23)
    ts     = (f"27/Apr/2026:{hour:02d}:{random.randint(0,59):02d}:"
              f"{random.randint(0,59):02d} +0530")
    size   = random.randint(200, 15_000)
    return {"log": f'{ip} - - [{ts}] "{method} {url} HTTP/1.1" {status} {size}'}

def message_stream():
    if USE_REAL_KAFKA:
        from kafka import KafkaConsumer
        consumer = KafkaConsumer(
            TOPIC,
            bootstrap_servers=["localhost:9092"],
            auto_offset_reset="earliest",
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
            consumer_timeout_ms=8_000,
        )
        for msg in consumer:
            yield msg.value
        consumer.close()
    else:
        for _ in range(MAX_MESSAGES):
            yield _fake_log()

# ─────────────────────────────────────────────
#  HELPERS
# ─────────────────────────────────────────────
def _panel_box(ax):
    ax.set_facecolor(PANEL)
    for sp in ax.spines.values():
        sp.set_edgecolor(BORDER)
        sp.set_linewidth(0.8)
    ax.tick_params(colors=TEXT_MUT, labelsize=8)
    ax.xaxis.label.set_color(TEXT_MUT)
    ax.yaxis.label.set_color(TEXT_MUT)

def _panel_title(ax, text):
    ax.set_title(text, color=TEXT_MUT, fontsize=9,
                 fontfamily="monospace", loc="left", pad=6)

def _status_color(code):
    if code < 300: return C_GREEN
    if code < 400: return C_BLUE
    if code < 500: return C_AMBER
    return C_RED

# ─────────────────────────────────────────────
#  FIGURE BUILDER  (returns fig — no plt.show)
# ─────────────────────────────────────────────
def build_fig(stats: dict, update_num: int, elapsed: float) -> plt.Figure:
    fig = plt.figure(figsize=(20, 13))
    fig.patch.set_facecolor(BG)

    gs = gridspec.GridSpec(
        4, 3, figure=fig,
        height_ratios=[0.18, 1, 1, 0.12],
        hspace=0.52, wspace=0.35,
    )

    mode  = "REAL KAFKA" if USE_REAL_KAFKA else "SIMULATED DATA"
    now   = datetime.now().strftime("%H:%M:%S")
    pct   = stats["total"] / MAX_MESSAGES * 100
    fig.suptitle(
        f"  🌐  WEB SERVER LOG ANALYTICS  ·  LIVE DASHBOARD  "
        f"[{mode}]  ·  {now}  ·  update #{update_num}",
        fontsize=13, fontweight="bold",
        color=C_BLUE, y=0.995, fontfamily="monospace",
    )

    # ── Progress bar ──────────────────────────
    ax_prog = fig.add_subplot(gs[3, :])
    ax_prog.set_facecolor(BG)
    ax_prog.axis("off")
    ax_prog.barh([0], [pct],       color=C_BLUE,  height=0.4)
    ax_prog.barh([0], [100 - pct], color=BORDER,  height=0.4, left=pct)
    ax_prog.set_xlim(0, 100)
    ax_prog.text(
        0.5, -0.8,
        f"{stats['total']:,} / {MAX_MESSAGES:,} messages  ·  "
        f"elapsed {elapsed:.0f}s  ·  ~{stats['total']/max(elapsed,1):.0f} msg/s",
        ha="center", va="top", color=TEXT_MUT,
        fontsize=8, fontfamily="monospace", transform=ax_prog.transAxes,
    )

    # ── KPI row ───────────────────────────────
    ax_kpi = fig.add_subplot(gs[0, :])
    ax_kpi.set_facecolor(BG)
    ax_kpi.axis("off")

    error_rate = stats["errors"] / stats["total"] * 100 if stats["total"] else 0
    susp_rate  = stats["suspicious"] / stats["total"] * 100 if stats["total"] else 0
    ok_rate    = stats["status"].get(200, 0) / stats["total"] * 100 if stats["total"] else 0
    msg_rate   = stats["total"] / max(elapsed, 1)

    kpis = [
        ("MESSAGES",    f"{stats['total']:,}",     f"+{msg_rate:.0f}/s",           C_BLUE,   0.09),
        ("ERRORS",      f"{stats['errors']:,}",     f"{error_rate:.1f}% error",     C_RED,    0.29),
        ("SUSPICIOUS",  f"{stats['suspicious']:,}", f"{susp_rate:.1f}% of traffic", C_AMBER,  0.50),
        ("200 OK RATE", f"{ok_rate:.1f}%",          "success rate",                 C_GREEN,  0.70),
        ("REQ/MIN",     f"{msg_rate*60:,.0f}",      f"avg over {elapsed:.0f}s",     C_PURPLE, 0.90),
    ]
    for label, val, sub, color, x in kpis:
        ax_kpi.text(x, 0.82, label, ha="center", va="top", fontsize=8,
                    color=TEXT_MUT, fontfamily="monospace", transform=ax_kpi.transAxes)
        ax_kpi.text(x, 0.48, val,   ha="center", va="top", fontsize=20,
                    fontweight="bold", color=color, fontfamily="monospace",
                    transform=ax_kpi.transAxes)
        ax_kpi.text(x, 0.02, sub,   ha="center", va="bottom", fontsize=8,
                    color=color, alpha=0.6, fontfamily="monospace",
                    transform=ax_kpi.transAxes)
        ax_kpi.axvline(x - 0.10, ymin=0.08, ymax=0.92, color=BORDER,
                       linewidth=0.5)

    # ── Hourly Traffic ────────────────────────
    ax1 = fig.add_subplot(gs[1, 0])
    _panel_box(ax1); _panel_title(ax1, "HOURLY TRAFFIC")
    if stats["hourly"]:
        hours  = list(range(24))
        counts = [stats["hourly"].get(h, 0) for h in hours]
        ax1.fill_between(hours, counts, alpha=0.18, color=C_ORANGE)
        ax1.plot(hours, counts, color=C_ORANGE, linewidth=1.8,
                 marker="o", markersize=3, markeredgewidth=0)
        peak_h = max(range(24), key=lambda h: stats["hourly"].get(h, 0))
        peak_v = stats["hourly"].get(peak_h, 0)
        if peak_v:
            ax1.annotate(f"peak\n{peak_v}", xy=(peak_h, peak_v),
                         xytext=(peak_h+1.5, peak_v*0.85),
                         fontsize=7, color=C_ORANGE, fontfamily="monospace",
                         arrowprops=dict(arrowstyle="->", color=C_ORANGE, lw=0.8))
        ax1.set_xlim(0, 23)
        ax1.set_xticks([0, 6, 12, 18, 23])
        ax1.set_xticklabels(["00h","06h","12h","18h","23h"],
                             fontsize=7, color=TEXT_MUT, fontfamily="monospace")

    # ── Status Codes ──────────────────────────
    ax2 = fig.add_subplot(gs[1, 1])
    _panel_box(ax2); _panel_title(ax2, "STATUS CODES")
    if stats["status"]:
        top6   = sorted(stats["status"].items(), key=lambda x: -x[1])[:6]
        codes  = [str(c) for c, _ in top6]
        counts = [v for _, v in top6]
        colors = [_status_color(int(c)) for c in codes]
        bars   = ax2.bar(codes, counts, color=colors, width=0.6,
                         edgecolor=BG, linewidth=0.5)
        for bar, val in zip(bars, counts):
            ax2.text(bar.get_x()+bar.get_width()/2,
                     bar.get_height()+max(counts)*0.01,
                     f"{val:,}", ha="center", va="bottom",
                     fontsize=7, color=TEXT_MUT, fontfamily="monospace")
        ax2.set_ylim(0, max(counts)*1.18)
        ax2.set_xticklabels(codes, fontsize=8, fontfamily="monospace")

    # ── HTTP Methods ──────────────────────────
    ax3 = fig.add_subplot(gs[1, 2])
    ax3.set_facecolor(PANEL)
    for sp in ax3.spines.values(): sp.set_edgecolor(BORDER)
    _panel_title(ax3, "HTTP METHODS")
    if stats["methods"]:
        labels = list(stats["methods"].keys())
        values = list(stats["methods"].values())
        pie_colors = [C_BLUE, C_PURPLE, C_AMBER, C_RED, C_GREEN][:len(labels)]
        _, _, autotexts = ax3.pie(
            values, labels=None, autopct="%1.1f%%",
            colors=pie_colors, startangle=90,
            wedgeprops=dict(edgecolor=BG, linewidth=1.5), pctdistance=0.78,
        )
        for t in autotexts:
            t.set_fontsize(8); t.set_color(BG); t.set_fontfamily("monospace")
        ax3.legend(
            handles=[mpatches.Patch(color=pie_colors[i], label=labels[i])
                     for i in range(len(labels))],
            loc="lower center", bbox_to_anchor=(0.5, -0.08),
            ncol=len(labels), fontsize=7, frameon=False, labelcolor=TEXT_MUT,
        )

    # ── Top 5 IPs ─────────────────────────────
    ax4 = fig.add_subplot(gs[2, 0])
    _panel_box(ax4); _panel_title(ax4, "TOP 5 ACTIVE IPs")
    if stats["top_ips"]:
        top5   = sorted(stats["top_ips"].items(), key=lambda x: -x[1])[:5]
        ips    = [x[0] for x in top5]
        counts = [x[1] for x in top5]
        bars   = ax4.barh(ips[::-1], counts[::-1], color=C_PURPLE,
                          edgecolor=BG, linewidth=0.5, height=0.55)
        for bar, val in zip(bars, counts[::-1]):
            ax4.text(bar.get_width()+max(counts)*0.01,
                     bar.get_y()+bar.get_height()/2,
                     f"{val:,}", va="center", fontsize=7,
                     color=TEXT_MUT, fontfamily="monospace")
        ax4.set_xlim(0, max(counts)*1.18)
        ax4.set_yticklabels(ips[::-1], fontsize=8,
                             fontfamily="monospace", color=TEXT_PRI)

    # ── Top 5 URLs ────────────────────────────
    ax5 = fig.add_subplot(gs[2, 1])
    _panel_box(ax5); _panel_title(ax5, "TOP 5 URLs")
    if stats["top_urls"]:
        top5       = sorted(stats["top_urls"].items(), key=lambda x: -x[1])[:5]
        urls       = [x[0][:22] for x in top5]
        counts     = [x[1] for x in top5]
        bar_colors = [C_RED if u in SUSPICIOUS_URLS else C_CYAN for u in urls]
        bars       = ax5.barh(urls[::-1], counts[::-1],
                              color=bar_colors[::-1], edgecolor=BG,
                              linewidth=0.5, height=0.55)
        for bar, val in zip(bars, counts[::-1]):
            ax5.text(bar.get_width()+max(counts)*0.01,
                     bar.get_y()+bar.get_height()/2,
                     f"{val:,}", va="center", fontsize=7,
                     color=TEXT_MUT, fontfamily="monospace")
        ax5.set_xlim(0, max(counts)*1.18)
        ax5.set_yticklabels(urls[::-1], fontsize=8,
                             fontfamily="monospace", color=TEXT_PRI)
        ax5.legend(
            handles=[mpatches.Patch(color=C_RED, label="suspicious"),
                     mpatches.Patch(color=C_CYAN, label="normal")],
            loc="lower right", fontsize=7, frameon=False, labelcolor=TEXT_MUT,
        )

    # ── Normal vs Suspicious (donut) ──────────
    ax6 = fig.add_subplot(gs[2, 2])
    ax6.set_facecolor(PANEL)
    for sp in ax6.spines.values(): sp.set_edgecolor(BORDER)
    _panel_title(ax6, "NORMAL vs SUSPICIOUS")
    normal = stats["total"] - stats["suspicious"]
    if stats["total"] > 0:
        _, _, autotexts = ax6.pie(
            [normal, stats["suspicious"]], labels=None,
            colors=[C_GREEN, C_RED], autopct="%1.1f%%", startangle=90,
            wedgeprops=dict(width=0.45, edgecolor=BG, linewidth=1.5),
            pctdistance=0.78,
        )
        for t in autotexts:
            t.set_fontsize(8); t.set_color(BG); t.set_fontfamily("monospace")
        ax6.text(0, 0, f"{stats['suspicious']:,}\nSUSP",
                 ha="center", va="center", fontsize=9,
                 color=C_RED, fontweight="bold", fontfamily="monospace")
        ax6.legend(
            handles=[mpatches.Patch(color=C_GREEN, label="Normal"),
                     mpatches.Patch(color=C_RED,   label="Suspicious")],
            loc="lower center", bbox_to_anchor=(0.5, -0.06),
            ncol=2, fontsize=7, frameon=False, labelcolor=TEXT_MUT,
        )

    plt.tight_layout(rect=[0, 0.04, 1, 0.97])
    return fig