"""Streamlit dashboard for the sketchstream anomaly detector.

It tails the JSONL produced by ``scripts/demo_stream.py`` (or by the Flink job)
and animates the live state:

    requests/sec | unique sources | top IP | memory | NORMAL/ANOMALY + heavy hitters

Run:
    streamlit run dashboard/app.py
"""
from __future__ import annotations

import json
import os
import time
from typing import Dict, List, Tuple

import pandas as pd
import streamlit as st

st.set_page_config(page_title="sketchstream - network anomaly detection", layout="wide")


@st.cache_data(ttl=2, show_spinner=False)
def read_all(path: str) -> Tuple[Dict, List[Dict]]:
    meta: Dict = {}
    rows: List[Dict] = []
    if not os.path.exists(path):
        return meta, rows
    with open(path, "r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            try:
                rec = json.loads(line)
            except json.JSONDecodeError:
                continue
            if rec.get("type") == "meta":
                meta = rec
            elif rec.get("type") == "window":
                # Flink writes start/end but not index; derive it for display.
                rec.setdefault("index", int(float(rec.get("start", 0))))
                rows.append(rec)
    return meta, rows


def _simulate_resources(df: pd.DataFrame, meta: Dict) -> pd.DataFrame:
    """Create a deterministic CPU/RAM curve from window volume and cardinality.

    This is a demo simulation, not host telemetry.
    """
    frame = df.copy().reset_index(drop=True)
    total = frame["total"].astype(float)
    unique = frame["unique"].astype(float)
    if "alert" in frame:
        alert = frame["alert"].fillna(False).astype(bool)
    else:
        alert = pd.Series(False, index=frame.index)
    noise = ((frame.index % 7) - 3) * 1.5
    cpu_exact = (2.5 + total / 700.0 + noise * 0.5).clip(lower=0.0, upper=100.0)
    cpu_sketch = (
        5.0 + total / 250.0 + unique / 150.0 + alert.astype(float) * 10.0 + noise
    ).clip(lower=0.0, upper=100.0)
    exact_mb = 0.02 + unique * 0.0012
    sketch_bytes = float(meta.get("sketch_bytes", 0) or 0) if meta else 0.0
    sketch_mb = max(0.02, sketch_bytes / 1e6) if sketch_bytes else 0.0969
    return pd.DataFrame(
        {
            "t": frame["end"],
            "Exact CPU %": cpu_exact.round(1),
            "Sketch CPU %": cpu_sketch.round(1),
            "Exact RAM (MB)": exact_mb.round(3),
            "Sketch RAM (MB)": round(sketch_mb, 3),
        }
    )


def _memory_delta(meta: Dict) -> str:
    exact = float(meta.get("exact_bytes", 0) or 0)
    if exact > 0:
        return f"vs exact {exact/1e6:,.2f} MB"
    return "Flink distributed run"


def _init_state() -> None:
    defaults = {
        "running": False,
        "cursor": 0,
        "history": [],
        "loaded_path": None,
        "speed": 1,
        "hold_until": 0.0,
    }
    for key, value in defaults.items():
        if key not in st.session_state:
            st.session_state[key] = value


def _reset() -> None:
    st.session_state.running = False
    st.session_state.cursor = 0
    st.session_state.history = []
    st.session_state.hold_until = 0.0


def _advance(rows: List[Dict], count: int) -> int:
    cursor = int(st.session_state.cursor)
    chunk = rows[cursor : cursor + max(1, count)]
    if not chunk:
        st.session_state.running = False
        return 0
    st.session_state.history.extend(chunk)
    st.session_state.cursor = cursor + len(chunk)
    if st.session_state.cursor >= len(rows):
        if st.session_state.running:
            # Loop forever for demos; clear the view and start again.
            st.session_state.cursor = 0
            st.session_state.history = []
        else:
            st.session_state.running = False
    return len(chunk)


def _advance_to_alert(rows: List[Dict]) -> bool:
    cursor = int(st.session_state.cursor)
    for index in range(cursor, len(rows)):
        st.session_state.history.append(rows[index])
        st.session_state.cursor = index + 1
        if rows[index].get("alert"):
            # Hold the alert briefly, then keep replaying so charts move.
            st.session_state.running = st.session_state.cursor < len(rows)
            st.session_state.hold_until = time.time() + 2.0
            return True
    st.session_state.running = False
    return False


def _inject(
    rows: List[Dict],
    multiplier: float,
    target_ip: str,
    attack: bool,
) -> bool:
    history = st.session_state.history
    base = history[-1] if history else (rows[0] if rows else None)
    if base is None:
        return False

    total = max(1, int(float(base.get("total", 1)) * multiplier))
    unique = max(float(base.get("unique", 0.0)), total * (0.05 if attack else 0.25))
    top_count = max(1, int(total * (0.8 if attack else 0.15)))
    start = float(base.get("end", 0.0))
    span = max(1.0, float(base.get("end", 0.0)) - float(base.get("start", 0.0)))
    record = {
        "type": "window",
        "index": int(base.get("index", 0)) + 1,
        "start": start,
        "end": start + span,
        "total": total,
        "unique": round(unique, 1),
        "top": [[target_ip, top_count]],
        "top_share": round(top_count / total, 4),
        "alert": bool(attack),
        "score": 99.0 if attack else None,
        "reason": (
            f"manual attack spike x{multiplier:.1f} from {target_ip}"
            if attack
            else f"manual traffic burst x{multiplier:.1f}"
        ),
        "detector": "manual",
    }
    history.append(record)
    return True


def main() -> None:
    _init_state()
    st.title("sketchstream - real-time network anomaly detection")
    st.caption(
        "Count-Min Sketch + HyperLogLog + Space-Saving heavy hitters + adaptive "
        "detection, over event-time windows."
    )

    with st.sidebar:
        st.header("Stream controls")
        default_path = st.session_state.loaded_path or "results/stream.jsonl"
        path = st.text_input("stream file", default_path)
        if path != st.session_state.loaded_path:
            st.session_state.loaded_path = path
            _reset()

        meta, rows = read_all(path)

        speed = st.slider(
            "windows per update (0.5 s)",
            min_value=1,
            max_value=10,
            value=int(st.session_state.speed),
        )
        st.session_state.speed = speed

        c1, c2 = st.columns(2)
        if c1.button("Start", use_container_width=True):
            if not rows:
                st.warning("No window records loaded.")
            else:
                if st.session_state.cursor >= len(rows):
                    _reset()
                st.session_state.hold_until = 0.0
                st.session_state.running = True
        if c2.button("Stop", use_container_width=True):
            st.session_state.running = False

        c3, c4 = st.columns(2)
        if c3.button("Step +1", use_container_width=True):
            st.session_state.running = False
            if rows:
                _advance(rows, 1)
        if c4.button("Reset", use_container_width=True):
            _reset()

        if st.button("Next alert", use_container_width=True):
            st.session_state.running = False
            if not rows:
                st.warning("No window records loaded.")
            elif not _advance_to_alert(rows):
                st.toast("No further alerts in this stream.")

        if rows:
            st.progress(
                min(1.0, st.session_state.cursor / len(rows)),
                text=(
                    f"{st.session_state.cursor}/{len(rows)} windows replayed"
                ),
            )
        st.caption(
            "**Start** begins replay. **Stop** pauses. **Step +1** advances one "
            "window. **Reset** clears the history."
        )

        st.divider()
        st.subheader("Traffic injection")
        multiplier = st.slider(
            "burst / spike multiplier",
            min_value=1.5,
            max_value=20.0,
            value=5.0,
            step=0.5,
        )
        target_ip = st.text_input("target source IP", "192.168.0.66")
        i1, i2 = st.columns(2)
        if i1.button("Normal burst", use_container_width=True):
            if _inject(rows, multiplier, target_ip, attack=False):
                st.session_state.running = False
        if i2.button("Attack spike", type="primary", use_container_width=True):
            if _inject(rows, multiplier, target_ip, attack=True):
                st.session_state.running = False
        st.caption(
            "Injection adds a synthetic window to the current view so you can "
            "demonstrate a spike without waiting for one in the replay."
        )

        st.divider()
        st.markdown(
            "Generate a stream first:\n\n"
            "`python scripts/demo_stream.py --scenario mixed --realtime --speed 20`"
        )

    if not rows:
        st.warning(
            f"No window records found in `{path}`. Run scripts/demo_stream.py first."
        )
        return

    # ----- header metrics -------------------------------------------------- #
    c1, c2, c3, c4, c5 = st.columns(5)
    m_total = c1.empty()
    m_unique = c2.empty()
    m_top = c3.empty()
    m_status = c4.empty()
    m_mem = c5.empty()

    if meta:
        exact = meta.get("exact_bytes", 0)
        sketch = meta.get("sketch_bytes", 0)
        m_mem.metric(
            "memory: sketches",
            f"{sketch/1e3:,.1f} KB",
            _memory_delta(meta),
            delta_color="off",
        )

    status_box = st.empty()
    st.subheader("Traffic rate (events / window)")
    chart_total = st.empty()
    st.subheader("Distinct sources (HyperLogLog estimate)")
    chart_unique = st.empty()
    st.subheader("Simulated CPU usage: exact vs sketches")
    chart_cpu = st.empty()
    st.subheader("Simulated memory usage: exact dictionary vs sketches")
    chart_mem = st.empty()
    st.caption(
        "Simulated from window volume and cardinality for demonstration."
    )
    st.subheader("Heavy hitters in the latest window")
    table_top = st.empty()

    def render(df: pd.DataFrame, current: Dict) -> None:
        m_total.metric("requests / window", f"{current['total']:,}")
        m_unique.metric("unique sources", f"{current['unique']:,.0f}")
        top = current.get("top") or []
        top_share = current.get("top_share")
        if top_share is None and top:
            top_share = top[0][1] / max(int(current.get("total", 1)), 1)
        if top:
            m_top.metric(
                f"top IP ({top_share:.0%})",
                top[0][0],
                f"{top[0][1]:,}",
            )
        else:
            m_top.metric("top IP", "-")
        if current.get("alert"):
            m_status.metric("status", "ANOMALY", f"score={current.get('score')}")
        else:
            m_status.metric("status", "NORMAL")
        if meta:
            exact = meta.get("exact_bytes", 0)
            sketch = meta.get("sketch_bytes", 0)
            m_mem.metric(
                "memory: sketches",
                f"{sketch/1e3:,.1f} KB",
                _memory_delta(meta),
                delta_color="off",
            )
        if current.get("alert"):
            status_box.error(
                f"ALERT @ window {current['index']} (t={current['end']:.0f}s): "
                f"{current.get('reason')}"
            )
        else:
            status_box.success(
                f"NORMAL @ window {current['index']} (t={current['end']:.0f}s)"
            )

        frame = df.copy()
        frame["t"] = frame["end"]
        chart_total.line_chart(frame.set_index("t")["total"])
        chart_unique.line_chart(frame.set_index("t")["unique"])
        resource = _simulate_resources(df, meta)
        if not resource.empty:
            chart_cpu.line_chart(
                resource.set_index("t")[["Exact CPU %", "Sketch CPU %"]]
            )
            chart_mem.line_chart(
                resource.set_index("t")[["Exact RAM (MB)", "Sketch RAM (MB)"]]
            )
        if top:
            table_top.dataframe(
                pd.DataFrame(top, columns=["source IP", "estimated count"]),
                width="stretch",
            )

    @st.fragment(run_every=0.5)
    def live_panel() -> None:
        if st.session_state.running and time.time() >= float(
            st.session_state.get("hold_until", 0.0)
        ):
            _advance(rows, st.session_state.speed)
        history = st.session_state.history
        if not history:
            status_box.info(
                "Press **Start** to replay, **Step +1** for one window, or "
                "**Attack spike** to inject traffic."
            )
            return
        render(pd.DataFrame(history), history[-1])

    live_panel()


if __name__ == "__main__":
    main()
