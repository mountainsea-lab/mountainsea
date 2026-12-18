//! Self-contained, zero-external-resource UTF-8 HTML5 backtest report renderer with inline SVG
//! equity curve and drawdown visualizations.
//!
//! Never emits external URLs (`http://` or `https://`), external scripts, web fonts, or CDN
//! stylesheets, and HTML-escapes all untrusted/dynamic fields.

use std::fmt::Write as _;

use crate::{
    BacktestReportV1, OrderSide,
    metrics::{EquityCurvePointV1, PerformanceMetricsV1, unix_ns_to_utc_date},
};

/// Renders a standalone, offline-viewable HTML5 report with inline SVG equity & drawdown charts,
/// KPI summary cards, daily slices, parameter provenance, per-fill execution table, and simulation
/// disclaimer.
#[must_use]
pub fn render_backtest_report_html(report: &BacktestReportV1) -> String {
    let mut html = String::with_capacity(16 * 1024);

    let run_id = escape_html(&report.run_id);
    let strategy = escape_html(&format!(
        "{}@{}",
        report.strategy_key, report.strategy_version
    ));
    let instrument = escape_html(&report.instrument_id);
    let venue_product = escape_html(&format!("{} / {}", report.venue, report.product));
    let spec_hash = escape_html(&report.spec_hash_hex);
    let digest = escape_html(&report.canonical_result_digest);
    let currency = escape_html(&report.base_currency);
    let starting_balance = escape_html(&report.starting_balance);
    let maker_bps = escape_html(&report.maker_fee_bps);
    let taker_bps = escape_html(&report.taker_fee_bps);
    let slippage_label = escape_html(report.slippage_bps.as_deref().unwrap_or("0"));
    let latency_label = report
        .latency_ms
        .map_or_else(|| "0 ms".to_owned(), |ms| format!("{ms} ms"));
    let leverage_label = escape_html(report.default_leverage.as_deref().unwrap_or("1"));
    let params_json = escape_html(
        &serde_json::to_string_pretty(&report.strategy_parameters)
            .unwrap_or_else(|_| "{}".to_owned()),
    );
    let notice = escape_html(&report.simulation_notice);

    let _ = writeln!(html, "<!DOCTYPE html>");
    let _ = writeln!(html, "<html lang=\"en\">");
    let _ = writeln!(html, "<head>");
    let _ = writeln!(html, "<meta charset=\"utf-8\">");
    let _ = writeln!(
        html,
        "<meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">"
    );
    let _ = writeln!(
        html,
        "<title>MountainSea Backtest Report - {run_id}</title>"
    );
    let _ = writeln!(html, "<style>{REPORT_CSS}</style>");
    let _ = writeln!(html, "</head>");
    let _ = writeln!(html, "<body>");
    let _ = writeln!(html, "<div class=\"container\">");

    // Header
    let _ = writeln!(html, "<header class=\"header\">");
    let _ = writeln!(html, "<div>");
    let _ = writeln!(
        html,
        "<div class=\"eyebrow\">MOUNTAINSEA OFFLINE BACKTEST REPORT v{}</div>",
        report.report_schema_version
    );
    let _ = writeln!(html, "<h1>{run_id}</h1>");
    let _ = writeln!(
        html,
        "<div class=\"subtitle\">Strategy <code>{strategy}</code> &middot; Instrument <code>{instrument}</code> ({venue_product})</div>"
    );
    let _ = writeln!(html, "</div>");
    let _ = writeln!(html, "<div class=\"meta-pills\">");
    let _ = writeln!(
        html,
        "<span class=\"pill\">Account: {starting_balance} {currency}</span>"
    );
    let _ = writeln!(
        html,
        "<span class=\"pill\">Fees: {maker_bps}/{taker_bps} bps</span>"
    );
    let _ = writeln!(
        html,
        "<span class=\"pill\">Slippage: {slippage_label} bps &middot; Latency: {} &middot; Leverage: {leverage_label}x</span>",
        escape_html(&latency_label)
    );
    let _ = writeln!(html, "</div>");
    let _ = writeln!(html, "</header>");

    // Simulation disclaimer banner
    let _ = writeln!(html, "<div class=\"disclaimer\">{notice}</div>");

    // Performance KPI cards + SVG charts
    if let Some(ref metrics) = report.performance {
        render_kpi_cards(&mut html, metrics, &currency, report.risk_denials);
        render_charts_section(&mut html, metrics, &currency);
        render_daily_table(&mut html, metrics);
    } else {
        let _ = writeln!(
            html,
            "<section class=\"card\"><h2>Execution Summary</h2><p>Quotes: {} &middot; Bars: {} &middot; Orders: {} &middot; Fills: {} &middot; Positions: {}</p></section>",
            report.quotes_processed,
            report.bars_processed,
            report.total_orders,
            report.fills_observed,
            report.total_positions
        );
    }

    // Provenance & Strategy parameters
    let _ = writeln!(html, "<section class=\"grid-2\">");
    let _ = writeln!(html, "<div class=\"card\">");
    let _ = writeln!(html, "<h2>Reproducibility &amp; Provenance</h2>");
    let _ = writeln!(html, "<dl class=\"kv-list\">");
    let _ = writeln!(
        html,
        "<dt>Spec SHA-256</dt><dd><code>{spec_hash}</code></dd>"
    );
    let _ = writeln!(
        html,
        "<dt>Canonical Digest</dt><dd><code>{digest}</code></dd>"
    );
    let _ = writeln!(
        html,
        "<dt>Data Processed</dt><dd>quotes={}, bars={}, iterations={}, events={}</dd>",
        report.quotes_processed, report.bars_processed, report.iterations, report.total_events
    );
    let _ = writeln!(
        html,
        "<dt>Execution Counts</dt><dd>orders={}, fills={}, positions={}, risk_denials={}</dd>",
        report.total_orders, report.fills_observed, report.total_positions, report.risk_denials
    );
    let _ = writeln!(html, "</dl>");
    let _ = writeln!(html, "</div>");

    let _ = writeln!(html, "<div class=\"card\">");
    let _ = writeln!(html, "<h2>Strategy Parameters</h2>");
    let _ = writeln!(html, "<pre class=\"code-block\">{params_json}</pre>");
    let _ = writeln!(html, "</div>");
    let _ = writeln!(html, "</section>");

    // Fills table
    render_fills_table(&mut html, report);

    let _ = writeln!(html, "</div>");
    let _ = writeln!(html, "</body>");
    let _ = writeln!(html, "</html>");
    html
}

fn render_kpi_cards(
    html: &mut String,
    m: &PerformanceMetricsV1,
    currency: &str,
    risk_denials: u64,
) {
    let pnl_class = if m.net_pnl > 0.0 {
        "pos"
    } else if m.net_pnl < 0.0 {
        "neg"
    } else {
        "neutral"
    };
    let dd_duration_label = format_duration_ns(m.max_drawdown_duration_ns);

    let _ = writeln!(html, "<section class=\"kpi-grid\">");
    render_kpi_card(
        html,
        "Net PnL",
        &format!("{:+.2} {currency}", m.net_pnl),
        &format!("Final Equity: {:.2} {currency}", m.final_equity),
        pnl_class,
    );
    render_kpi_card(
        html,
        "Total Return",
        &format!("{:+.2}%", m.total_return_pct),
        &format!(
            "Annualized: {}",
            m.annualized_return_pct
                .map_or_else(|| "N/A (<1d)".to_owned(), |v| format!("{v:+.2}%"))
        ),
        pnl_class,
    );
    render_kpi_card(
        html,
        "Max Drawdown",
        &format!("-{:.2}%", m.max_drawdown_pct),
        &format!(
            "-{:.2} {currency} ({dd_duration_label})",
            m.max_drawdown_amount
        ),
        if m.max_drawdown_pct > 0.0 {
            "neg"
        } else {
            "neutral"
        },
    );
    render_kpi_card(
        html,
        "Sharpe / Sortino",
        &format!(
            "{} / {}",
            fmt_opt_f64(m.sharpe_ratio, 2),
            fmt_opt_f64(m.sortino_ratio, 2)
        ),
        "Risk-adjusted return ratios",
        "neutral",
    );
    render_kpi_card(
        html,
        "Win Rate",
        &m.win_rate_pct
            .map_or_else(|| "N/A".to_owned(), |v| format!("{v:.2}%")),
        &format!(
            "{}W / {}L / {}BE ({} round-trips)",
            m.winning_trades, m.losing_trades, m.breakeven_trades, m.round_trip_trades
        ),
        "neutral",
    );
    render_kpi_card(
        html,
        "Profit Factor",
        &fmt_opt_f64(m.profit_factor, 2),
        &format!(
            "Avg Trade: {} {currency}",
            m.avg_trade_pnl
                .map_or_else(|| "N/A".to_owned(), |v| format!("{v:+.2}"))
        ),
        "neutral",
    );
    render_kpi_card(
        html,
        "Total Commission",
        &format!("{:.4} {currency}", m.total_commission),
        &format!("Gross +{:.2} / -{:.2}", m.gross_profit, m.gross_loss),
        "neutral",
    );
    render_kpi_card(
        html,
        "Risk Guard Denials",
        &risk_denials.to_string(),
        "PlatformRiskGuard blocked orders",
        if risk_denials > 0 { "warn" } else { "neutral" },
    );
    let _ = writeln!(html, "</section>");
}

fn render_kpi_card(html: &mut String, label: &str, value: &str, sub: &str, tone: &str) {
    let _ = writeln!(html, "<div class=\"kpi-card\">");
    let _ = writeln!(
        html,
        "<div class=\"kpi-label\">{}</div>",
        escape_html(label)
    );
    let _ = writeln!(
        html,
        "<div class=\"kpi-value {tone}\">{}</div>",
        escape_html(value)
    );
    let _ = writeln!(html, "<div class=\"kpi-sub\">{}</div>", escape_html(sub));
    let _ = writeln!(html, "</div>");
}

fn render_charts_section(html: &mut String, m: &PerformanceMetricsV1, currency: &str) {
    let _ = writeln!(html, "<section class=\"card\">");
    let _ = writeln!(html, "<h2>Equity Curve ({currency})</h2>");
    if m.equity_curve.len() >= 2 {
        let _ = writeln!(
            html,
            "{}",
            render_equity_svg(&m.equity_curve, m.starting_balance)
        );
    } else {
        let _ = writeln!(
            html,
            "<p class=\"muted\">Insufficient equity points ({}) to draw curve.</p>",
            m.equity_curve.len()
        );
    }
    let _ = writeln!(html, "</section>");

    let _ = writeln!(html, "<section class=\"card\">");
    let _ = writeln!(html, "<h2>Underwater Drawdown (%)</h2>");
    if m.equity_curve.len() >= 2 {
        let _ = writeln!(html, "{}", render_drawdown_svg(&m.equity_curve));
    } else {
        let _ = writeln!(
            html,
            "<p class=\"muted\">Insufficient equity points ({}) to draw drawdown.</p>",
            m.equity_curve.len()
        );
    }
    let _ = writeln!(html, "</section>");
}

fn render_equity_svg(points: &[EquityCurvePointV1], starting_balance: f64) -> String {
    const W: f64 = 960.0;
    const H: f64 = 260.0;
    const PAD_L: f64 = 76.0;
    const PAD_R: f64 = 20.0;
    const PAD_T: f64 = 18.0;
    const PAD_B: f64 = 34.0;
    let plot_w = W - PAD_L - PAD_R;
    let plot_h = H - PAD_T - PAD_B;

    let mut min_y = starting_balance;
    let mut max_y = starting_balance;
    for pt in points {
        if pt.equity < min_y {
            min_y = pt.equity;
        }
        if pt.equity > max_y {
            max_y = pt.equity;
        }
    }
    let span_y = (max_y - min_y).max(starting_balance.abs() * 0.001).max(1.0);
    let y_lo = min_y - span_y * 0.08;
    let y_hi = max_y + span_y * 0.08;
    let y_range = (y_hi - y_lo).max(1e-9);

    let n = points.len();
    let map_x = |idx: usize| -> f64 { PAD_L + (idx as f64 / (n - 1) as f64) * plot_w };
    let map_y = |val: f64| -> f64 { PAD_T + (1.0 - (val - y_lo) / y_range) * plot_h };

    let mut poly = String::new();
    for (idx, pt) in points.iter().enumerate() {
        let x = map_x(idx);
        let y = map_y(pt.equity);
        if idx > 0 {
            poly.push(' ');
        }
        let _ = write!(poly, "{x:.2},{y:.2}");
    }
    let base_y = PAD_T + plot_h;
    let area = format!(
        "{PAD_L:.2},{base_y:.2} {poly} {:.2},{base_y:.2}",
        PAD_L + plot_w
    );
    let start_line_y = map_y(starting_balance);
    let first_date = unix_ns_to_utc_date(points[0].ts_ns);
    let last_date = unix_ns_to_utc_date(points[n - 1].ts_ns);

    let mut svg = String::new();
    let _ = writeln!(
        svg,
        "<svg class=\"chart-svg\" viewBox=\"0 0 {W:.0} {H:.0}\" role=\"img\" aria-label=\"Equity Curve\">"
    );
    for step in 0..=4 {
        let frac = f64::from(step) / 4.0;
        let gy = PAD_T + frac * plot_h;
        let val = y_hi - frac * y_range;
        let _ = writeln!(
            svg,
            "<line x1=\"{PAD_L:.1}\" y1=\"{gy:.1}\" x2=\"{:.1}\" y2=\"{gy:.1}\" stroke=\"#2a3242\" stroke-width=\"1\"/>",
            PAD_L + plot_w
        );
        let _ = writeln!(
            svg,
            "<text x=\"{:.1}\" y=\"{:.1}\" fill=\"#94a3b8\" font-size=\"11\" text-anchor=\"end\">{val:.2}</text>",
            PAD_L - 8.0,
            gy + 4.0
        );
    }
    let _ = writeln!(
        svg,
        "<line x1=\"{PAD_L:.1}\" y1=\"{start_line_y:.2}\" x2=\"{:.1}\" y2=\"{start_line_y:.2}\" stroke=\"#64748b\" stroke-dasharray=\"4,4\" stroke-width=\"1\"/>",
        PAD_L + plot_w
    );
    let _ = writeln!(
        svg,
        "<polygon points=\"{area}\" fill=\"#38bdf8\" fill-opacity=\"0.14\"/>"
    );
    let _ = writeln!(
        svg,
        "<polyline points=\"{poly}\" fill=\"none\" stroke=\"#38bdf8\" stroke-width=\"2.2\" stroke-linejoin=\"round\"/>"
    );
    let _ = writeln!(
        svg,
        "<text x=\"{PAD_L:.1}\" y=\"{:.1}\" fill=\"#94a3b8\" font-size=\"11\" text-anchor=\"start\">{first_date}</text>",
        H - 8.0
    );
    let _ = writeln!(
        svg,
        "<text x=\"{:.1}\" y=\"{:.1}\" fill=\"#94a3b8\" font-size=\"11\" text-anchor=\"end\">{last_date}</text>",
        PAD_L + plot_w,
        H - 8.0
    );
    let _ = writeln!(svg, "</svg>");
    svg
}

fn render_drawdown_svg(points: &[EquityCurvePointV1]) -> String {
    const W: f64 = 960.0;
    const H: f64 = 180.0;
    const PAD_L: f64 = 76.0;
    const PAD_R: f64 = 20.0;
    const PAD_T: f64 = 16.0;
    const PAD_B: f64 = 30.0;
    let plot_w = W - PAD_L - PAD_R;
    let plot_h = H - PAD_T - PAD_B;

    let max_dd = points
        .iter()
        .map(|p| p.drawdown_pct)
        .fold(0.0_f64, f64::max)
        .max(0.1);
    let y_range = max_dd * 1.1;
    let n = points.len();
    let map_x = |idx: usize| -> f64 { PAD_L + (idx as f64 / (n - 1) as f64) * plot_w };
    let map_y = |dd_pct: f64| -> f64 { PAD_T + (dd_pct / y_range) * plot_h };

    let mut poly = String::new();
    for (idx, pt) in points.iter().enumerate() {
        let x = map_x(idx);
        let y = map_y(pt.drawdown_pct);
        if idx > 0 {
            poly.push(' ');
        }
        let _ = write!(poly, "{x:.2},{y:.2}");
    }
    let area = format!(
        "{PAD_L:.2},{PAD_T:.2} {poly} {:.2},{PAD_T:.2}",
        PAD_L + plot_w
    );

    let mut svg = String::new();
    let _ = writeln!(
        svg,
        "<svg class=\"chart-svg\" viewBox=\"0 0 {W:.0} {H:.0}\" role=\"img\" aria-label=\"Drawdown Curve\">"
    );
    for step in 0..=3 {
        let frac = f64::from(step) / 3.0;
        let gy = PAD_T + frac * plot_h;
        let val = frac * y_range;
        let _ = writeln!(
            svg,
            "<line x1=\"{PAD_L:.1}\" y1=\"{gy:.1}\" x2=\"{:.1}\" y2=\"{gy:.1}\" stroke=\"#2a3242\" stroke-width=\"1\"/>",
            PAD_L + plot_w
        );
        let _ = writeln!(
            svg,
            "<text x=\"{:.1}\" y=\"{:.1}\" fill=\"#94a3b8\" font-size=\"11\" text-anchor=\"end\">-{val:.2}%</text>",
            PAD_L - 8.0,
            gy + 4.0
        );
    }
    let _ = writeln!(
        svg,
        "<polygon points=\"{area}\" fill=\"#f87171\" fill-opacity=\"0.22\"/>"
    );
    let _ = writeln!(
        svg,
        "<polyline points=\"{poly}\" fill=\"none\" stroke=\"#f87171\" stroke-width=\"1.8\" stroke-linejoin=\"round\"/>"
    );
    let _ = writeln!(svg, "</svg>");
    svg
}

fn render_daily_table(html: &mut String, m: &PerformanceMetricsV1) {
    if m.daily_stats.is_empty() {
        return;
    }
    let _ = writeln!(html, "<section class=\"card\">");
    let _ = writeln!(html, "<h2>Daily Performance Slices (UTC)</h2>");
    let _ = writeln!(html, "<div class=\"table-wrap\"><table><thead><tr>");
    let _ = writeln!(
        html,
        "<th>Date (UTC)</th><th class=\"num\">Start Equity</th><th class=\"num\">End Equity</th><th class=\"num\">Daily PnL</th><th class=\"num\">Return %</th><th class=\"num\">Trades</th><th class=\"num\">Commission</th>"
    );
    let _ = writeln!(html, "</tr></thead><tbody>");
    for day in &m.daily_stats {
        let cls = if day.daily_pnl > 0.0 {
            "pos"
        } else if day.daily_pnl < 0.0 {
            "neg"
        } else {
            "neutral"
        };
        let _ = writeln!(
            html,
            "<tr><td>{}</td><td class=\"num\">{:.2}</td><td class=\"num\">{:.2}</td><td class=\"num {cls}\">{:+.2}</td><td class=\"num {cls}\">{:+.2}%</td><td class=\"num\">{}</td><td class=\"num\">{:.4}</td></tr>",
            escape_html(&day.date_utc),
            day.start_equity,
            day.end_equity,
            day.daily_pnl,
            day.daily_return_pct,
            day.trades_count,
            day.commission
        );
    }
    let _ = writeln!(html, "</tbody></table></div>");
    let _ = writeln!(html, "</section>");
}

fn render_fills_table(html: &mut String, report: &BacktestReportV1) {
    let _ = writeln!(html, "<section class=\"card\">");
    let _ = writeln!(html, "<h2>Execution Fills ({})</h2>", report.fills.len());
    if report.fills.is_empty() {
        let _ = writeln!(html, "<p class=\"muted\">No fills observed.</p>");
    } else {
        let _ = writeln!(html, "<div class=\"table-wrap\"><table><thead><tr>");
        let _ = writeln!(
            html,
            "<th>#</th><th>Timestamp (ns)</th><th>Instrument</th><th>Side</th><th class=\"num\">Qty</th><th class=\"num\">Price</th><th class=\"num\">Commission</th><th>Liquidity</th>"
        );
        let _ = writeln!(html, "</tr></thead><tbody>");
        for (idx, fill) in report.fills.iter().enumerate() {
            let (side_label, side_cls) = match fill.side {
                OrderSide::Buy => ("BUY", "pos"),
                OrderSide::Sell => ("SELL", "neg"),
            };
            let _ = writeln!(
                html,
                "<tr><td>{}</td><td><code>{}</code></td><td>{}</td><td class=\"{side_cls}\">{side_label}</td><td class=\"num\">{}</td><td class=\"num\">{}</td><td class=\"num\">{}</td><td>{}</td></tr>",
                idx + 1,
                fill.ts_event_ns,
                escape_html(&fill.instrument_id),
                escape_html(&fill.quantity),
                escape_html(&fill.price),
                escape_html(&fill.commission),
                escape_html(&fill.liquidity_side)
            );
        }
        let _ = writeln!(html, "</tbody></table></div>");
    }
    let _ = writeln!(html, "</section>");
}

fn fmt_opt_f64(value: Option<f64>, decimals: usize) -> String {
    value.map_or_else(|| "N/A".to_owned(), |v| format!("{v:.decimals$}"))
}

fn format_duration_ns(ns: u64) -> String {
    let secs = ns / 1_000_000_000;
    if secs >= 86_400 {
        format!("{:.1}d", secs as f64 / 86_400.0)
    } else if secs >= 3_600 {
        format!("{:.1}h", secs as f64 / 3_600.0)
    } else if secs >= 60 {
        format!("{:.1}m", secs as f64 / 60.0)
    } else {
        format!("{secs}s")
    }
}

fn escape_html(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            other => out.push(other),
        }
    }
    out
}

const REPORT_CSS: &str = r#"
:root { color-scheme: dark; }
* { box-sizing: border-box; }
body { margin: 0; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; background: #0b1120; color: #e2e8f0; line-height: 1.5; }
.container { max-width: 1180px; margin: 0 auto; padding: 28px 20px 56px; }
.header { display: flex; flex-wrap: wrap; justify-content: space-between; align-items: flex-end; gap: 16px; border-bottom: 1px solid #1e293b; padding-bottom: 18px; margin-bottom: 18px; }
.eyebrow { font-size: 11px; letter-spacing: 0.12em; color: #38bdf8; font-weight: 700; }
h1 { margin: 4px 0 6px; font-size: 26px; color: #f8fafc; }
h2 { margin: 0 0 12px; font-size: 16px; color: #f1f5f9; }
.subtitle { color: #94a3b8; font-size: 14px; }
.meta-pills { display: flex; flex-wrap: wrap; gap: 8px; }
.pill { background: #1e293b; border: 1px solid #334155; padding: 5px 10px; border-radius: 6px; font-size: 12px; color: #cbd5e1; }
.disclaimer { background: #172554; border: 1px solid #1d4ed8; color: #bfdbfe; padding: 10px 14px; border-radius: 8px; font-size: 13px; margin-bottom: 20px; }
.kpi-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap: 14px; margin-bottom: 20px; }
.kpi-card { background: #111827; border: 1px solid #1f2937; border-radius: 10px; padding: 14px 16px; }
.kpi-label { font-size: 12px; color: #94a3b8; text-transform: uppercase; letter-spacing: 0.05em; }
.kpi-value { font-size: 22px; font-weight: 700; margin: 6px 0 4px; }
.kpi-sub { font-size: 12px; color: #64748b; }
.pos { color: #34d399; }
.neg { color: #f87171; }
.warn { color: #fbbf24; }
.neutral { color: #f1f5f9; }
.card { background: #111827; border: 1px solid #1f2937; border-radius: 10px; padding: 18px; margin-bottom: 18px; }
.grid-2 { display: grid; grid-template-columns: repeat(auto-fit, minmax(340px, 1fr)); gap: 18px; margin-bottom: 18px; }
.chart-svg { width: 100%; height: auto; display: block; background: #0f172a; border-radius: 8px; border: 1px solid #1e293b; }
.kv-list { display: grid; grid-template-columns: 140px 1fr; gap: 8px 12px; margin: 0; font-size: 13px; }
.kv-list dt { color: #94a3b8; }
.kv-list dd { margin: 0; word-break: break-all; }
.code-block { background: #0f172a; border: 1px solid #1e293b; border-radius: 8px; padding: 12px; overflow-x: auto; font-size: 12px; color: #cbd5e1; margin: 0; }
.table-wrap { overflow-x: auto; }
table { width: 100%; border-collapse: collapse; font-size: 13px; }
th, td { padding: 8px 10px; border-bottom: 1px solid #1e293b; text-align: left; white-space: nowrap; }
th { color: #94a3b8; font-weight: 600; background: #0f172a; }
.num { text-align: right; font-variant-numeric: tabular-nums; }
code { font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; font-size: 12px; }
.muted { color: #94a3b8; font-size: 13px; }
"#;
