//! Five 128x64 cluster layouts ported with byte-for-byte parity to mlx_router/display/layouts.py.

use std::collections::BTreeMap;

use crate::display::canvas::{Canvas, Color, FG, H, W};
use crate::display::font46;

pub const LAYOUTS: [&str; 5] = ["rows", "cols", "quad", "spark", "focus"];

pub const DIM: Color = (95, 95, 95);
pub const RULE: Color = (30, 30, 30);
pub const GPU_C: Color = (0, 200, 255);
pub const MEM_C: Color = (190, 100, 255);
pub const MEM_HOT: Color = (255, 90, 70);
pub const TEMP_WARM: Color = (255, 160, 0);
pub const WATT_C: Color = (190, 200, 215);
pub const CPU_C: Color = (150, 170, 255);
pub const TEMP_WARN_C: f64 = 70.0;
pub const TEMP_HOT_C: f64 = 85.0;
pub const DEC_C: Color = (0, 225, 120);
pub const PRE_C: Color = (255, 190, 40);
pub const BAD: Color = (255, 80, 80);

pub const DEC_FULL: f64 = 150.0;
pub const PRE_FULL: f64 = 3000.0;
pub const RATE_BAR_W: i32 = 60;
pub const ROWS_BAR_W: i32 = 88;
pub const FOCUS_BAR_W: i32 = 64;
pub const HIST: usize = 36;
pub const MEM_WARN: i64 = 90;
pub const BAR_X: i32 = 34;
pub const BAR_W: i32 = 8;
pub const SUMMARY_X: [i32; 5] = [1, 22, 43, 64, 85];
const STAT_W: i32 = 5 * font46::ADVANCE;

pub const LIVE: &str = "live";
pub const IDLE: &str = "idle";
pub const STALE: &str = "stale";
pub const ABSENT: &str = "absent";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum NodeState {
    Live,
    Idle,
    Stale,
    #[default]
    Absent,
}

impl NodeState {
    pub fn as_str(self) -> &'static str {
        match self {
            NodeState::Live => LIVE,
            NodeState::Idle => IDLE,
            NodeState::Stale => STALE,
            NodeState::Absent => ABSENT,
        }
    }

    pub fn fresh(self) -> bool {
        matches!(self, NodeState::Live | NodeState::Idle)
    }
}

/// Single active or queued Latch job reported by a node agent.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct LatchJob {
    pub name: String,
    pub state: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub classification: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pid: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub elapsed_s: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gpu: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cpu_cores: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub memory_mib: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub blocked_by: Option<String>,
}

/// Optional Latch scheduler lease snapshot reported by a node agent on `/ingest`.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct LatchStatus {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub process_latch: Option<String>,
    pub isolated: bool,
    #[serde(default)]
    pub gpu_reserved: bool,
    pub jobs: Vec<LatchJob>,
}

/// Display view of a single cluster node.
#[derive(Debug, Clone, PartialEq)]
pub struct Node {
    pub name: String,
    pub state: NodeState,
    pub gpu: Option<f64>,
    pub mem: Option<f64>,
    pub dec: Option<f64>,
    pub pre: Option<f64>,
    pub dec_last: Option<f64>,
    pub pre_last: Option<f64>,
    pub age: i64,
    pub hist: Vec<(f64, f64, f64)>,
    pub tp: Option<String>,
    pub temp: Option<f64>,
    pub watts: Option<f64>,
    pub cpu: Option<f64>,
    pub load_1m: Option<f64>,
    pub load_5m: Option<f64>,
    pub load_15m: Option<f64>,
    pub dec_peak: Option<f64>,
    pub pre_peak: Option<f64>,
    pub mem_total_gb: Option<f64>,
    pub chip: Option<String>,
    pub cpu_cores: Option<u32>,
    pub gpu_cores: Option<u32>,
    pub latch: Option<LatchStatus>,
    pub rdma_ports: Option<BTreeMap<String, String>>,
}

impl Node {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            state: NodeState::Absent,
            gpu: None,
            mem: None,
            dec: None,
            pre: None,
            dec_last: None,
            pre_last: None,
            age: 0,
            hist: Vec::new(),
            tp: None,
            temp: None,
            watts: None,
            cpu: None,
            load_1m: None,
            load_5m: None,
            load_15m: None,
            dec_peak: None,
            pre_peak: None,
            mem_total_gb: None,
            chip: None,
            cpu_cores: None,
            gpu_cores: None,
            latch: None,
            rdma_ports: None,
        }
    }

    pub fn tag(&self) -> String {
        let digits: String = self.name.chars().filter(|c| c.is_ascii_digit()).collect();
        let first_alpha = self
            .name
            .chars()
            .find(|c| c.is_ascii_alphabetic())
            .map(|c| c.to_ascii_uppercase());
        if !digits.is_empty() {
            match first_alpha {
                Some(ch) => format!("{ch}{digits}"),
                None => digits,
            }
        } else {
            self.name.chars().take(2).collect::<String>().to_uppercase()
        }
    }

    #[inline]
    pub fn fresh(&self) -> bool {
        self.state.fresh()
    }

    #[inline]
    pub fn activity(&self) -> f64 {
        if self.fresh() {
            self.dec.unwrap_or(0.0) + self.pre.unwrap_or(0.0) * 0.1
        } else {
            -1.0
        }
    }
}

/// At most four characters, capped at 999K.
pub fn rate(v: Option<f64>) -> String {
    let Some(v) = v else {
        return "--".to_string();
    };
    let v = v.min(999_000.0);
    if v < 10.0 {
        format!("{:.1}", v)
    } else if v < 1000.0 {
        format!("{:.0}", v)
    } else {
        let k = v / 1000.0;
        if (k * 10.0).round_ties_even() / 10.0 < 10.0 {
            format!("{:.1}K", k)
        } else {
            format!("{:.0}K", k)
        }
    }
}

/// Two digits and a sign, shown as 99% at most.
pub fn pct(v: Option<f64>) -> String {
    match v {
        None => "--".to_string(),
        Some(v) => format!("{:02.0}%", v.min(99.0)),
    }
}

#[inline]
pub fn dim(color: Color, k: f64) -> Color {
    (
        (color.0 as f64 * k) as u8,
        (color.1 as f64 * k) as u8,
        (color.2 as f64 * k) as u8,
    )
}

#[derive(Clone, Copy)]
enum RateKind {
    Dec,
    Pre,
}

fn shown(node: &Node, kind: RateKind, color: Color) -> (String, Color) {
    if !node.fresh() {
        return ("--".to_string(), DIM);
    }
    let (live, last) = match kind {
        RateKind::Dec => (node.dec, node.dec_last),
        RateKind::Pre => (node.pre, node.pre_last),
    };
    if let Some(v) = live {
        if v != 0.0 {
            return (rate(Some(v)), color);
        }
    }
    if node.state != NodeState::Live {
        if let Some(v) = last {
            if v != 0.0 {
                return (rate(Some(v)), dim(color, 0.6));
            }
        }
    }
    if live.is_none() {
        ("--".to_string(), DIM)
    } else {
        ("0".to_string(), dim(color, 0.6))
    }
}

fn temp_text(temp: Option<f64>) -> Option<(String, Color)> {
    let temp = temp?;
    let color = if temp >= TEMP_HOT_C {
        MEM_HOT
    } else if temp >= TEMP_WARN_C {
        TEMP_WARM
    } else {
        FG
    };
    Some((format!("{:.0}C", temp), color))
}

fn watts_text(watts: Option<f64>) -> Option<(String, Color)> {
    let watts = watts?;
    Some((format!("{:.0}W", watts.min(999.0)), WATT_C))
}

fn cpu_text(cpu: Option<f64>) -> Option<(String, Color)> {
    let cpu = cpu?;
    Some((format!("C{}", pct(Some(cpu))), CPU_C))
}

fn stats_width(parts: &[Option<(String, Color)>]) -> i32 {
    parts.len() as i32 * STAT_W
}

fn draw_stats(c: &mut Canvas, mut x: i32, y: i32, parts: &[Option<(String, Color)>]) -> i32 {
    for part in parts {
        if let Some((text, color)) = part {
            c.text_right(x + STAT_W, y, text, *color);
        }
        x += STAT_W;
    }
    x
}

fn mem_colour(mem: Option<f64>) -> Color {
    match mem {
        Some(m) if (m.round_ties_even() as i64) > MEM_WARN => MEM_HOT,
        _ => MEM_C,
    }
}

fn bar_colors(node: &Node) -> (Color, Color) {
    if !node.fresh() {
        (DIM, DIM)
    } else {
        (GPU_C, mem_colour(node.mem))
    }
}

fn loads(node: &Node) -> [Option<(String, Color)>; 3] {
    let (gc, mc) = bar_colors(node);
    [
        Some((format!("G{}", pct(node.gpu)), gc)),
        cpu_text(node.cpu),
        Some((format!("M{}", pct(node.mem)), mc)),
    ]
}

fn hardware(node: &Node) -> [Option<(String, Color)>; 2] {
    [temp_text(node.temp), watts_text(node.watts)]
}

fn status_text(node: &Node) -> String {
    if node.state == NodeState::Stale {
        if node.age < 100 {
            format!("STALE {}s", node.age)
        } else {
            "STALE".to_string()
        }
    } else if node.state == NodeState::Absent {
        "--".to_string()
    } else {
        String::new()
    }
}

#[inline]
fn frac(v: Option<f64>) -> f64 {
    v.unwrap_or(0.0) / 100.0
}

fn totals(nodes: &[Node]) -> (f64, f64) {
    let mut dec_sum = 0.0;
    let mut pre_sum = 0.0;
    for n in nodes.iter().take(4) {
        if n.fresh() && n.tp.is_none() {
            dec_sum += n.dec.unwrap_or(0.0);
            pre_sum += n.pre.unwrap_or(0.0);
        }
    }
    (dec_sum, pre_sum)
}

fn total_text(value: f64, color: Color) -> (String, Color) {
    let prefix = if color == DEC_C { "D" } else { "P" };
    if value != 0.0 {
        (format!("{}{}", prefix, rate(Some(value))), color)
    } else {
        (format!("{}0", prefix), dim(color, 0.6))
    }
}

fn average<F: Fn(&Node) -> Option<f64>>(nodes: &[Node], get: F) -> Option<f64> {
    let mut sum = 0.0;
    let mut count = 0usize;
    for n in nodes.iter().take(4) {
        if n.fresh() {
            if let Some(v) = get(n) {
                sum += v;
                count += 1;
            }
        }
    }
    if count > 0 {
        Some(sum / count as f64)
    } else {
        None
    }
}

fn watts_total(nodes: &[Node]) -> Option<(String, Color)> {
    let mut sum = 0.0;
    let mut count = 0usize;
    for n in nodes.iter().take(4) {
        if n.fresh() {
            if let Some(w) = n.watts {
                sum += w;
                count += 1;
            }
        }
    }
    if count == 0 {
        return None;
    }
    let text = if (sum.round_ties_even() as i64) < 1000 {
        format!("{:.0}W", sum)
    } else {
        format!("{:.1}KW", (sum / 1000.0).min(9.9))
    };
    Some((text, WATT_C))
}

fn draw_summary(c: &mut Canvas, nodes: &[Node]) {
    let live = nodes.iter().take(4).any(|n| n.fresh());
    let gpu = average(nodes, |n| n.gpu);
    let cpu = average(nodes, |n| n.cpu);
    let mem = average(nodes, |n| n.mem);
    let cpu_part = cpu.map(|v| (format!("C{}", pct(Some(v))), CPU_C));
    let colours = if live {
        (GPU_C, mem_colour(mem))
    } else {
        (DIM, DIM)
    };
    let (dec_all, pre_all) = totals(nodes);

    let left = [
        Some((format!("G{}", pct(gpu)), colours.0)),
        cpu_part,
        Some((format!("M{}", pct(mem)), colours.1)),
        watts_total(nodes),
        Some(total_text(dec_all, DEC_C)),
    ];
    let prefill = total_text(pre_all, PRE_C);

    for (x, part) in SUMMARY_X.iter().zip(left.iter()) {
        if let Some((text, color)) = part {
            c.text(*x, 1, text, *color);
        }
    }
    c.text_right(126, 1, &prefill.0, prefill.1);
    c.rect(0, 7, W as i32, 1, RULE);
}

fn area(
    c: &mut Canvas,
    bounds: (i32, i32, i32, i32),
    samples: &[f64],
    peak: f64,
    color: Color,
) {
    let (x, y, w, h) = bounds;
    c.rect(x, y, w, h, (10, 10, 14));
    let start = samples.len().saturating_sub(w as usize);
    let slice = &samples[start..];
    for (k, &value) in slice.iter().enumerate() {
        let bar = ((h - 1) as f64 * (value / peak).min(1.0)).round_ties_even() as i32;
        if bar != 0 {
            c.rect(
                x + w - slice.len() as i32 + k as i32,
                y + h - bar,
                1,
                bar,
                dim(color, 0.6),
            );
        }
    }
}

pub fn rows(nodes: &[Node]) -> Canvas {
    let mut c = Canvas::new();
    for (i, n) in nodes.iter().take(4).enumerate() {
        let y = (i as i32) * 16;
        let (gc, mc) = bar_colors(n);
        c.text(1, y + 1, &n.tag(), if n.fresh() { FG } else { DIM });
        if n.fresh() {
            draw_stats(&mut c, 12, y + 1, &loads(n));
            let (dt, dc) = shown(n, RateKind::Dec, DEC_C);
            let (pt, pc) = shown(n, RateKind::Pre, PRE_C);
            c.text_right(94, y + 1, &format!("D{}", dt), dc);
            c.text_right(126, y + 1, &format!("P{}", pt), pc);
        } else {
            let st = status_text(n);
            c.text(
                14,
                y + 1,
                &st,
                if n.state == NodeState::Stale { BAD } else { DIM },
            );
        }
        c.hbar(1, y + 8, ROWS_BAR_W, 3, if n.fresh() { frac(n.gpu) } else { 0.0 }, gc);
        c.hbar(1, y + 12, ROWS_BAR_W, 3, if n.fresh() { frac(n.mem) } else { 0.0 }, mc);
        if n.fresh() {
            let parts = hardware(n);
            draw_stats(&mut c, 126 - stats_width(&parts), y + 9, &parts);
        }
    }
    c
}

pub fn cols(nodes: &[Node]) -> Canvas {
    let mut c = Canvas::new();
    draw_summary(&mut c, nodes);
    for (i, n) in nodes.iter().take(4).enumerate() {
        let x = (i as i32) * 32;
        let (gc, mc) = bar_colors(n);
        c.text_center(x + 16, 9, &n.tag(), if n.fresh() { FG } else { DIM });
        c.vbar(x + 4, 16, 10, 19, if n.fresh() { frac(n.gpu) } else { 0.0 }, gc);
        c.vbar(x + 18, 16, 10, 19, if n.fresh() { frac(n.mem) } else { 0.0 }, mc);
        if i > 0 {
            c.rect(x - 1, 8, 1, H as i32 - 8, RULE);
        }
        if !n.fresh() {
            let st = status_text(n);
            let col = if n.state == NodeState::Stale { BAD } else { DIM };
            for (k, part) in st.split_whitespace().enumerate() {
                c.text_center(x + 16, 44 + (k as i32) * 7, part, col);
            }
            continue;
        }
        let (dt, dc) = shown(n, RateKind::Dec, DEC_C);
        let (pt, pc) = shown(n, RateKind::Pre, PRE_C);
        c.text(x + 3, 37, &format!("G{}", pct(n.gpu)), gc);
        c.text(x + 3, 44, &format!("M{}", pct(n.mem)), mc);
        c.text(x + 3, 51, &format!("D{}", dt), dc);
        c.text(x + 3, 58, &format!("P{}", pt), pc);
    }
    c
}

pub fn quad(nodes: &[Node]) -> Canvas {
    let mut c = Canvas::new();
    draw_summary(&mut c, nodes);
    c.rect(63, 8, 1, H as i32 - 8, RULE);
    c.rect(0, 35, W as i32, 1, RULE);
    for (i, n) in nodes.iter().take(4).enumerate() {
        let x = ((i % 2) as i32) * 64;
        let y = 8 + ((i / 2) as i32) * 28;
        let (gc, mc) = bar_colors(n);
        c.text(x + 3, y + 1, &n.tag(), if n.fresh() { FG } else { DIM });
        if !n.fresh() {
            let st = status_text(n);
            c.text(
                x + 16,
                y + 1,
                &st,
                if n.state == NodeState::Stale { BAD } else { DIM },
            );
            continue;
        }
        draw_stats(&mut c, x + 13, y + 1, &hardware(n));
        let (dt, dc) = shown(n, RateKind::Dec, DEC_C);
        let (pt, pc) = shown(n, RateKind::Pre, PRE_C);
        c.big(x + 3, y + 8, &dt, dc, 2);
        let dt_chars = dt.chars().count() as i32;
        if dt_chars <= 4 {
            c.text(x + 5 + dt_chars * 2 * font46::ADVANCE, y + 8, "D", dim(dc, 0.6));
        }
        c.text_right(x + 62, y + 8, &format!("P{}", pt), pc);
        draw_stats(&mut c, x + 3, y + 21, &loads(n));
        c.vbar(x, y, 1, 27, frac(n.gpu), gc);
        c.vbar(x + 1, y, 1, 27, frac(n.mem), mc);
    }
    c
}

pub fn spark(nodes: &[Node]) -> Canvas {
    let mut c = Canvas::new();
    let x0 = 43;
    let wid = HIST as i32;
    draw_summary(&mut c, nodes);
    let mut shared = DEC_FULL / 2.0;
    for n in nodes.iter().take(4) {
        for &(dec, _, _) in &n.hist {
            if dec > shared {
                shared = dec;
            }
        }
    }
    for (i, n) in nodes.iter().take(4).enumerate() {
        let y = 8 + (i as i32) * 14;
        let (gc, mc) = bar_colors(n);
        c.text(1, y + 4, &n.tag(), if n.fresh() { FG } else { DIM });
        if !n.fresh() {
            let st = status_text(n);
            c.text(
                14,
                y + 4,
                &st,
                if n.state == NodeState::Stale { BAD } else { DIM },
            );
            continue;
        }
        c.text(14, y + 1, &format!("G{}", pct(n.gpu)), gc);
        c.text(14, y + 7, &format!("M{}", pct(n.mem)), mc);
        c.hbar(BAR_X, y + 2, BAR_W, 3, frac(n.gpu), gc);
        c.hbar(BAR_X, y + 8, BAR_W, 3, frac(n.mem), mc);
        let (pt, pc) = shown(n, RateKind::Pre, PRE_C);
        let (dt, dc) = shown(n, RateKind::Dec, DEC_C);
        let start = n.hist.len().saturating_sub(HIST);
        let samples = &n.hist[start..];
        let dec_samples: Vec<f64> = samples.iter().map(|s| s.0).collect();
        area(&mut c, (x0, y + 1, wid, 12), &dec_samples, shared, DEC_C);
        for (k, &(_, gpu, pre)) in samples.iter().enumerate() {
            let col = x0 + wid - samples.len() as i32 + k as i32;
            c.px(col, y + 12 - (11.0 * frac(Some(gpu))).round_ties_even() as i32, gc);
            if pre != 0.0 {
                c.rect(col, y + 11, 1, 2, PRE_C);
            }
        }
        draw_stats(&mut c, x0 + wid + 3, y + 1, &[watts_text(n.watts)]);
        draw_stats(&mut c, x0 + wid + 3, y + 7, &[cpu_text(n.cpu)]);
        c.text_right(126, y + 1, &format!("D{}", dt), dc);
        c.text_right(126, y + 7, &format!("P{}", pt), pc);
    }
    c
}

pub fn focus(nodes: &[Node]) -> Canvas {
    let mut c = Canvas::new();
    draw_summary(&mut c, nodes);
    if nodes.is_empty() {
        return c;
    }
    // Python max(live, key=lambda n: n.activity) picks the FIRST maximum on ties.
    let mut top: Option<&Node> = None;
    for n in nodes.iter().take(4) {
        if n.fresh() {
            match top {
                None => top = Some(n),
                Some(best) if n.activity() > best.activity() => top = Some(n),
                _ => {}
            }
        }
    }
    let top = top.unwrap_or(&nodes[0]);
    let (gc, mc) = bar_colors(top);
    c.text(1, 30, &top.tag(), if top.fresh() { FG } else { DIM });
    if top.fresh() {
        let (dt, dc) = shown(top, RateKind::Dec, DEC_C);
        let (pt, pc) = shown(top, RateKind::Pre, PRE_C);
        c.big(1, 10, &dt, dc, 3);
        c.text(13, 30, "DECODE TOK/S", DIM);
        c.big(66, 10, &pt, pc, 3);
        c.text(66, 30, "PREFILL TOK/S", DIM);
        let live_dec = top.dec.unwrap_or(0.0);
        let live_pre = top.pre.unwrap_or(0.0);
        c.hbar(1, 37, RATE_BAR_W, 2, live_dec / top.dec_peak.unwrap_or(DEC_FULL), DEC_C);
        c.hbar(66, 37, RATE_BAR_W, 2, live_pre / top.pre_peak.unwrap_or(PRE_FULL), PRE_C);
        c.hbar(1, 40, FOCUS_BAR_W, 2, frac(top.gpu), gc);
        c.hbar(1, 43, FOCUS_BAR_W, 2, frac(top.mem), mc);
        let parts = loads(top);
        draw_stats(&mut c, 126 - stats_width(&parts), 39, &parts);
    } else {
        let st = status_text(top);
        c.text(
            13,
            30,
            &st,
            if top.state == NodeState::Stale { BAD } else { DIM },
        );
    }
    c.rect(0, 45, W as i32, 1, RULE);
    for (i, n) in nodes.iter().take(4).enumerate() {
        let x = (i as i32) * 32;
        let (gcn, mcn) = bar_colors(n);
        c.text(x + 2, 48, &n.tag(), if n.fresh() { FG } else { DIM });
        if n.fresh() {
            let (dt, dc) = shown(n, RateKind::Dec, DEC_C);
            c.text_right(x + 30, 48, &dt, dc);
        }
        c.hbar(x + 2, 56, 28, 2, if n.fresh() { frac(n.gpu) } else { 0.0 }, gcn);
        c.hbar(x + 2, 60, 28, 2, if n.fresh() { frac(n.mem) } else { 0.0 }, mcn);
    }
    c
}

/// Render a named layout (`rows`, `cols`, `quad`, `spark`, `focus`) into a 128x64 Canvas.
pub fn render(name: &str, nodes: &[Node]) -> Result<Canvas, String> {
    match name {
        "rows" => Ok(rows(nodes)),
        "cols" => Ok(cols(nodes)),
        "quad" => Ok(quad(nodes)),
        "spark" => Ok(spark(nodes)),
        "focus" => Ok(focus(nodes)),
        _ => Err(format!("unknown layout: {:?}", name)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn hist(n: usize, dec_base: f64, gpu_base: f64, pre_every: usize) -> Vec<(f64, f64, f64)> {
        (0..n)
            .map(|i| {
                let dec = dec_base + ((i * 7) % 90) as f64;
                let gpu = 100.0f64.min(gpu_base + ((i * 5) % 65) as f64);
                let pre = if pre_every != 0 && i % pre_every == 0 {
                    800.0
                } else {
                    0.0
                };
                (dec, gpu, pre)
            })
            .collect()
    }

    fn node(name: &str, state: NodeState) -> Node {
        let mut n = Node::new(name);
        n.state = state;
        n
    }

    fn golden_cases() -> Vec<(&'static str, Vec<Node>)> {
        vec![
            (
                "01_all_live",
                vec![
                    Node {
                        name: "studio1".into(),
                        state: NodeState::Live,
                        gpu: Some(78.4),
                        mem: Some(64.2),
                        dec: Some(82.6),
                        pre: Some(1450.0),
                        temp: Some(65.0),
                        watts: Some(245.0),
                        cpu: Some(41.0),
                        dec_peak: Some(120.0),
                        pre_peak: Some(2500.0),
                        hist: hist(36, 40.0, 45.0, 5),
                        ..Node::new("studio1")
                    },
                    Node {
                        name: "studio2".into(),
                        state: NodeState::Live,
                        gpu: Some(95.2),
                        mem: Some(92.1),
                        dec: Some(8.4),
                        pre: Some(420.0),
                        temp: Some(74.0),
                        watts: Some(310.0),
                        cpu: Some(18.0),
                        hist: hist(36, 10.0, 70.0, 9),
                        ..Node::new("studio2")
                    },
                    Node {
                        name: "studio3".into(),
                        state: NodeState::Live,
                        gpu: Some(45.0),
                        mem: Some(50.0),
                        dec: Some(1250.0),
                        pre: Some(12400.0),
                        temp: Some(87.0),
                        watts: Some(190.0),
                        cpu: Some(88.0),
                        hist: hist(36, 95.0, 30.0, 4),
                        ..Node::new("studio3")
                    },
                    Node {
                        name: "studio4".into(),
                        state: NodeState::Live,
                        gpu: Some(12.3),
                        mem: Some(31.8),
                        dec: Some(14.9),
                        pre: Some(0.0),
                        temp: Some(52.0),
                        watts: Some(85.0),
                        cpu: Some(9.0),
                        hist: hist(36, 15.0, 10.0, 0),
                        ..Node::new("studio4")
                    },
                ],
            ),
            (
                "02_all_absent",
                vec![
                    node("studio1", NodeState::Absent),
                    node("studio2", NodeState::Absent),
                    node("studio3", NodeState::Absent),
                    node("studio4", NodeState::Absent),
                ],
            ),
            (
                "03_mixed_states",
                vec![
                    Node {
                        name: "studio1".into(),
                        state: NodeState::Live,
                        gpu: Some(62.0),
                        mem: Some(75.0),
                        dec: Some(48.2),
                        pre: Some(980.0),
                        temp: Some(69.5),
                        watts: Some(210.0),
                        cpu: Some(33.0),
                        hist: hist(20, 30.0, 50.0, 7),
                        ..Node::new("studio1")
                    },
                    Node {
                        name: "studio2".into(),
                        state: NodeState::Idle,
                        gpu: Some(4.0),
                        mem: Some(42.0),
                        dec: Some(0.0),
                        pre: Some(0.0),
                        dec_last: Some(55.3),
                        pre_last: Some(1820.0),
                        temp: Some(44.0),
                        watts: Some(48.0),
                        cpu: Some(6.0),
                        hist: hist(12, 0.0, 5.0, 0),
                        ..Node::new("studio2")
                    },
                    Node {
                        age: 15,
                        ..node("studio3", NodeState::Stale)
                    },
                    Node {
                        age: 120,
                        ..node("studio4", NodeState::Stale)
                    },
                ],
            ),
            (
                "04_two_nodes",
                vec![
                    Node {
                        name: "studio1".into(),
                        state: NodeState::Live,
                        gpu: Some(88.0),
                        mem: Some(81.0),
                        dec: Some(112.0),
                        pre: Some(2200.0),
                        temp: Some(71.0),
                        watts: Some(275.0),
                        cpu: Some(55.0),
                        hist: hist(36, 80.0, 60.0, 3),
                        ..Node::new("studio1")
                    },
                    Node {
                        name: "studio2".into(),
                        state: NodeState::Idle,
                        gpu: Some(2.0),
                        mem: Some(55.0),
                        dec: Some(0.0),
                        pre: Some(0.0),
                        dec_last: Some(96.4),
                        pre_last: None,
                        temp: Some(41.0),
                        watts: Some(42.0),
                        cpu: Some(4.0),
                        hist: hist(36, 0.0, 2.0, 0),
                        ..Node::new("studio2")
                    },
                ],
            ),
            (
                "05_one_node",
                vec![Node {
                    name: "studio1".into(),
                    state: NodeState::Live,
                    gpu: Some(99.0),
                    mem: Some(89.0),
                    dec: Some(1_500_000.0),
                    pre: Some(2_000_000.0),
                    temp: Some(85.0),
                    watts: Some(1200.0),
                    cpu: Some(99.0),
                    hist: hist(36, 140.0, 90.0, 2),
                    ..Node::new("studio1")
                }],
            ),
            (
                "06_tp_workers",
                vec![
                    Node {
                        name: "studio1".into(),
                        state: NodeState::Live,
                        gpu: Some(85.0),
                        mem: Some(72.0),
                        dec: Some(44.5),
                        pre: Some(640.0),
                        temp: Some(68.0),
                        watts: Some(320.0),
                        cpu: Some(40.0),
                        hist: hist(36, 44.5, 85.0, 6),
                        ..Node::new("studio1")
                    },
                    Node {
                        name: "studio2".into(),
                        state: NodeState::Live,
                        gpu: Some(83.0),
                        mem: Some(71.0),
                        dec: Some(44.5),
                        pre: Some(640.0),
                        tp: Some("studio1".into()),
                        temp: Some(66.0),
                        watts: Some(310.0),
                        cpu: Some(35.0),
                        hist: hist(36, 44.5, 83.0, 6),
                        ..Node::new("studio2")
                    },
                    Node {
                        name: "studio3".into(),
                        state: NodeState::Live,
                        gpu: Some(84.0),
                        mem: Some(70.0),
                        dec: Some(44.5),
                        pre: Some(640.0),
                        tp: Some("studio1".into()),
                        temp: Some(67.0),
                        watts: Some(305.0),
                        cpu: Some(34.0),
                        hist: hist(36, 44.5, 84.0, 6),
                        ..Node::new("studio3")
                    },
                    Node {
                        name: "studio4".into(),
                        state: NodeState::Live,
                        gpu: Some(82.0),
                        mem: Some(73.0),
                        dec: Some(44.5),
                        pre: Some(640.0),
                        tp: Some("studio1".into()),
                        temp: Some(65.0),
                        watts: Some(295.0),
                        cpu: Some(32.0),
                        hist: hist(36, 44.5, 82.0, 6),
                        ..Node::new("studio4")
                    },
                ],
            ),
            (
                "07_idle_last_avg",
                vec![
                    Node {
                        name: "studio1".into(),
                        state: NodeState::Idle,
                        gpu: Some(1.0),
                        mem: Some(30.0),
                        dec: Some(0.0),
                        pre: Some(0.0),
                        dec_last: Some(42.1),
                        pre_last: Some(1150.0),
                        ..Node::new("studio1")
                    },
                    Node {
                        name: "studio2".into(),
                        state: NodeState::Idle,
                        gpu: Some(0.0),
                        mem: Some(25.0),
                        dec: Some(0.0),
                        pre: Some(0.0),
                        dec_last: Some(0.0),
                        pre_last: Some(0.0),
                        ..Node::new("studio2")
                    },
                    Node {
                        name: "studio3".into(),
                        state: NodeState::Idle,
                        gpu: Some(3.0),
                        mem: Some(15.0),
                        dec: None,
                        pre: None,
                        ..Node::new("studio3")
                    },
                    node("studio4", NodeState::Absent),
                ],
            ),
            (
                "08_none_fields",
                vec![
                    Node {
                        dec: Some(23.4),
                        ..node("studio1", NodeState::Live)
                    },
                    Node {
                        gpu: Some(50.0),
                        pre: Some(512.0),
                        ..node("studio2", NodeState::Live)
                    },
                    Node {
                        mem: Some(40.0),
                        dec: Some(0.0),
                        pre: Some(0.0),
                        ..node("studio3", NodeState::Live)
                    },
                    node("studio4", NodeState::Idle),
                ],
            ),
            (
                "09_non_numeric_names",
                vec![
                    Node {
                        name: "alpha".into(),
                        state: NodeState::Live,
                        gpu: Some(55.0),
                        mem: Some(48.0),
                        dec: Some(31.2),
                        pre: Some(770.0),
                        temp: Some(58.0),
                        watts: Some(140.0),
                        cpu: Some(22.0),
                        hist: hist(24, 30.0, 50.0, 4),
                        ..Node::new("alpha")
                    },
                    Node {
                        name: "beta".into(),
                        state: NodeState::Live,
                        gpu: Some(77.0),
                        mem: Some(82.0),
                        dec: Some(64.0),
                        pre: Some(0.0),
                        temp: Some(70.0),
                        watts: Some(220.0),
                        cpu: Some(61.0),
                        hist: hist(24, 60.0, 70.0, 0),
                        ..Node::new("beta")
                    },
                    Node {
                        age: 99,
                        ..node("gamma", NodeState::Stale)
                    },
                    node("delta", NodeState::Absent),
                ],
            ),
            (
                "10_extreme_peaks",
                vec![
                    Node {
                        name: "studio1".into(),
                        state: NodeState::Live,
                        gpu: Some(91.0),
                        mem: Some(90.4),
                        dec: Some(180.0),
                        pre: Some(4500.0),
                        dec_peak: Some(200.0),
                        pre_peak: Some(5000.0),
                        temp: Some(84.9),
                        watts: Some(450.0),
                        cpu: Some(75.0),
                        hist: hist(36, 160.0, 80.0, 3),
                        ..Node::new("studio1")
                    },
                    Node {
                        name: "studio2".into(),
                        state: NodeState::Live,
                        gpu: Some(89.0),
                        mem: Some(90.6),
                        dec: Some(95.0),
                        pre: Some(1500.0),
                        dec_peak: Some(120.0),
                        pre_peak: Some(2000.0),
                        temp: Some(85.0),
                        watts: Some(400.0),
                        cpu: Some(65.0),
                        hist: hist(36, 90.0, 75.0, 5),
                        ..Node::new("studio2")
                    },
                    Node {
                        name: "studio3".into(),
                        state: NodeState::Live,
                        gpu: Some(40.0),
                        mem: Some(90.0),
                        dec: Some(999.4),
                        pre: Some(9999.0),
                        temp: Some(70.0),
                        watts: Some(250.0),
                        cpu: Some(50.0),
                        hist: hist(36, 200.0, 40.0, 2),
                        ..Node::new("studio3")
                    },
                    Node {
                        name: "studio4".into(),
                        state: NodeState::Live,
                        gpu: Some(10.0),
                        mem: Some(10.0),
                        dec: Some(9.96),
                        pre: Some(9.94),
                        temp: Some(69.9),
                        watts: Some(100.0),
                        cpu: Some(10.0),
                        hist: hist(36, 10.0, 10.0, 10),
                        ..Node::new("studio4")
                    },
                ],
            ),
            (
                "11_zero_and_100",
                vec![
                    Node {
                        name: "studio1".into(),
                        state: NodeState::Live,
                        gpu: Some(0.0),
                        mem: Some(0.0),
                        dec: Some(0.0),
                        pre: Some(0.0),
                        temp: Some(15.0),
                        watts: Some(1.0),
                        cpu: Some(0.0),
                        hist: vec![(0.0, 0.0, 0.0); 36],
                        ..Node::new("studio1")
                    },
                    Node {
                        name: "studio2".into(),
                        state: NodeState::Live,
                        gpu: Some(100.0),
                        mem: Some(100.0),
                        dec: Some(500.0),
                        pre: Some(50000.0),
                        temp: Some(120.0),
                        watts: Some(5000.0),
                        cpu: Some(100.0),
                        hist: vec![(500.0, 100.0, 50000.0); 36],
                        ..Node::new("studio2")
                    },
                    Node {
                        name: "studio3".into(),
                        state: NodeState::Live,
                        gpu: Some(50.0),
                        mem: Some(50.0),
                        dec: Some(50.0),
                        pre: Some(500.0),
                        watts: Some(5000.0),
                        cpu: Some(50.0),
                        ..Node::new("studio3")
                    },
                    Node {
                        name: "studio4".into(),
                        state: NodeState::Live,
                        gpu: Some(25.0),
                        mem: Some(25.0),
                        dec: Some(25.0),
                        pre: Some(250.0),
                        watts: Some(5000.0),
                        cpu: Some(25.0),
                        ..Node::new("studio4")
                    },
                ],
            ),
            (
                "12_spark_partial_hist",
                vec![
                    Node {
                        name: "studio1".into(),
                        state: NodeState::Live,
                        gpu: Some(60.0),
                        mem: Some(55.0),
                        dec: Some(45.0),
                        pre: Some(800.0),
                        temp: Some(60.0),
                        watts: Some(150.0),
                        cpu: Some(28.0),
                        hist: hist(5, 35.0, 55.0, 2),
                        ..Node::new("studio1")
                    },
                    Node {
                        name: "studio2".into(),
                        state: NodeState::Live,
                        gpu: Some(30.0),
                        mem: Some(40.0),
                        dec: Some(22.0),
                        pre: Some(0.0),
                        temp: Some(55.0),
                        watts: Some(110.0),
                        cpu: Some(14.0),
                        hist: vec![(22.0, 30.0, 0.0)],
                        ..Node::new("studio2")
                    },
                    Node {
                        name: "studio3".into(),
                        state: NodeState::Live,
                        gpu: Some(10.0),
                        mem: Some(20.0),
                        dec: Some(5.5),
                        pre: Some(120.0),
                        hist: vec![],
                        ..Node::new("studio3")
                    },
                    Node {
                        name: "studio4".into(),
                        state: NodeState::Idle,
                        gpu: Some(2.0),
                        mem: Some(15.0),
                        dec: Some(0.0),
                        pre: Some(0.0),
                        dec_last: Some(18.0),
                        pre_last: Some(300.0),
                        hist: hist(10, 12.0, 8.0, 5),
                        ..Node::new("studio4")
                    },
                ],
            ),
        ]
    }

    #[test]
    fn all_60_golden_fixtures_byte_for_byte() {
        let fixtures_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests")
            .join("fixtures")
            .join("display");
        let cases = golden_cases();
        assert_eq!(cases.len(), 12);

        let mut verified = 0usize;
        for (case_name, nodes) in &cases {
            for layout_name in LAYOUTS {
                let path = fixtures_dir.join(format!("{}_{}.rgb", case_name, layout_name));
                let expected = std::fs::read(&path)
                    .unwrap_or_else(|e| panic!("failed to read fixture {:?}: {}", path, e));
                assert_eq!(expected.len(), 128 * 64 * 3);
                let actual = render(layout_name, nodes)
                    .expect("render layout")
                    .into_bytes();
                assert_eq!(
                    actual, expected,
                    "byte-for-byte mismatch on {}_{}",
                    case_name, layout_name
                );
                verified += 1;
            }
        }
        assert_eq!(verified, 60);
    }

    #[test]
    fn node_tag_uses_first_letter_instead_of_hardcoding_s() {
        assert_eq!(Node::new("studio1").tag(), "S1");
        assert_eq!(Node::new("max1").tag(), "M1");
        assert_eq!(Node::new("mlx2").tag(), "M2");
        assert_eq!(Node::new("m4max").tag(), "M4");
        assert_eq!(Node::new("studio").tag(), "ST");
    }
}
