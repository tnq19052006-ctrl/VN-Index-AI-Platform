"""VN-Index AI Trading Platform — Streamlit Cloud & Web Entrypoint."""
from __future__ import annotations

import os
import sys
from pathlib import Path

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

ROOT = Path(__file__).resolve().parent
BACKEND_DIR = ROOT / "backend"
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

# Bridge Streamlit Secrets -> os.environ before importing backend modules
try:
    for _k in ("DEFAULT_ADMIN_USER", "DEFAULT_ADMIN_PASS", "AUTH_SECRET_KEY", "GEMINI_API_KEY", "OPENAI_API_KEY"):
        if _k in st.secrets and _k not in os.environ:
            os.environ[_k] = str(st.secrets[_k])
except Exception:
    pass

import auth
import excel_exporter
import vn_market

st.set_page_config(
    page_title="VN-Index AI | Trading & Quantitative Platform",
    page_icon="📈",
    layout="wide",
    initial_sidebar_state="expanded",
)

# Dark theme styling consistent with VN-Index AI Platform
st.markdown(
    """
    <style>
      .stApp { background-color: #080c14; color: #f1f5f9; }
      .block-container { padding-top: 1.5rem; padding-bottom: 2rem; }
      div[data-testid="stMetric"] {
        background: #0e1626;
        border: 1px solid #1c2a40;
        border-radius: 10px;
        padding: 12px 16px;
      }
      .login-box {
        max-width: 420px;
        margin: 4rem auto;
        padding: 2rem;
        background: linear-gradient(180deg, #10192b 0%, #0b1220 100%);
        border: 1px solid #22324d;
        border-radius: 14px;
      }
      .disclaimer-box {
        margin-top: 2rem;
        padding: 14px 18px;
        background: rgba(15, 23, 42, 0.7);
        border: 1px solid rgba(255,255,255,0.08);
        border-radius: 8px;
        font-size: 12px;
        color: #94a3b8;
      }
    </style>
    """,
    unsafe_allow_html=True,
)


def _check_authenticated() -> dict | None:
    token = st.session_state.get("auth_token")
    if not token:
        return None
    claims = auth.verify_access_token(token)
    if not claims:
        st.session_state.pop("auth_token", None)
        return None
    return claims


def render_login_screen() -> None:
    _, col, _ = st.columns([1, 1.3, 1])
    with col:
        st.markdown(
            """
            <div style="text-align:center; margin-top: 2rem; margin-bottom: 1.2rem;">
              <h2 style="margin-bottom:0.2rem;">📈 VN-INDEX <span style="color:#22c55e;">AI PLATFORM</span></h2>
              <p style="color:#94a3b8; font-size:13px;">Đăng nhập để truy cập hệ thống phân tích định lượng &amp; danh mục</p>
            </div>
            """,
            unsafe_allow_html=True,
        )
        with st.form("login_form"):
            username = st.text_input("Tài khoản", placeholder="Nhập tên tài khoản")
            password = st.text_input("Mật khẩu", type="password", placeholder="Nhập mật khẩu")
            submitted = st.form_submit_button("🔐 Đăng Nhập Hệ Thống", use_container_width=True, type="primary")
            if submitted:
                if not auth.has_any_user():
                    st.error(
                        "Hệ thống chưa có tài khoản nào. Vui lòng cấu hình `DEFAULT_ADMIN_USER` và "
                        "`DEFAULT_ADMIN_PASS` trong Streamlit Secrets hoặc `.env`."
                    )
                    return
                user = auth.authenticate_user(username.strip(), password.strip())
                if not user:
                    st.error("Sai tên đăng nhập hoặc mật khẩu.")
                else:
                    st.session_state["auth_token"] = auth.create_access_token(user)
                    st.rerun()
        st.caption("Phiên đăng nhập được bảo vệ bằng mã hóa PBKDF2 & chữ ký HMAC-SHA256.")


@st.cache_data(ttl=180, show_spinner=False)
def _cached_overview(refresh_key: int):
    return vn_market.get_market_overview(refresh=(refresh_key > 0))


@st.cache_data(ttl=180, show_spinner=False)
def _cached_screener(refresh_key: int):
    return vn_market.get_stock_screener(limit=150, refresh=(refresh_key > 0))


@st.cache_data(ttl=300, show_spinner=False)
def _cached_signals_perf():
    return vn_market.get_signals_performance(refresh=False)


def main_app(user_claims: dict) -> None:
    if "refresh_nonce" not in st.session_state:
        st.session_state["refresh_nonce"] = 0

    with st.sidebar:
        st.markdown(f"### 👤 {user_claims.get('sub', 'admin1')}")
        try:
            sess = vn_market.session_status()
            st.caption(f"Trạng thái: **{sess.get('session_label', sess.get('status', 'HOSE'))}**")
        except Exception:
            pass

        if st.button("⚡ Làm mới dữ liệu", use_container_width=True):
            st.session_state["refresh_nonce"] += 1
            st.cache_data.clear()
            st.rerun()

        try:
            recs = vn_market.stock_ranking(refresh=False, limit=30).get("stocks", [])
            hist = vn_market.get_history("VNINDEX", "6M", refresh=False)
            track = vn_market.get_signals_history()
            excel_bytes = excel_exporter.generate_vnstock_excel(recs, hist, track)
            st.download_button(
                "📥 Xuất Báo Cáo Excel",
                data=excel_bytes,
                file_name="VNIndex_AI_Quant_Report.xlsx",
                mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                use_container_width=True,
            )
        except Exception:
            pass

        st.divider()
        if st.button("🚪 Đăng xuất", use_container_width=True):
            st.session_state.pop("auth_token", None)
            st.rerun()

    st.title("📈 VN-INDEX AI TRADING PLATFORM")

    tabs = st.tabs([
        "🌐 Tổng Quan",
        "🎯 Screener & Tín Hiệu",
        "📈 Biểu Đồ & Dự Báo AI",
        "🧪 Backtesting (T+2.5)",
        "💼 Danh Mục & Watchlist",
        "🤖 AI Copilot & Tin Tức",
    ])

    # TAB 1: MARKET OVERVIEW
    with tabs[0]:
        try:
            with st.spinner("Đang tải tổng quan thị trường..."):
                ov = _cached_overview(st.session_state["refresh_nonce"])
            vn = ov.get("vnindex", {})
            c1, c2, c3, c4 = st.columns(4)
            c1.metric("VN-Index", f"{vn.get('close', '—')}", f"{vn.get('change_pct', 0):+.2f}%")
            c2.metric("Tăng / Giảm", f"{ov.get('advances', 0)} / {ov.get('declines', 0)}", f"Trần: {ov.get('ceilings', 0)} | Sàn: {ov.get('floors', 0)}")
            c3.metric("Thanh khoản (tỷ)", f"{ov.get('total_turnover_billion', 0):,.1f}", f"So với TB 20P: {ov.get('vol_vs_20d_pct', 0):+.1f}%")
            c4.metric("Điểm Thị Trường", f"{ov.get('market_score', '—')}/100", ov.get("market_status", ""))

            if ov.get("ai_outlook"):
                st.info(ov["ai_outlook"])

            col_g, col_l = st.columns(2)
            with col_g:
                st.subheader("🔥 Top Tăng Giá")
                g_df = pd.DataFrame(ov.get("top_gainers", []))
                if not g_df.empty:
                    st.dataframe(g_df[["symbol", "exchange", "close", "change_day_pct", "vol_ratio", "tier"]], use_container_width=True, hide_index=True)
            with col_l:
                st.subheader("❄️ Top Giảm Giá")
                l_df = pd.DataFrame(ov.get("top_losers", []))
                if not l_df.empty:
                    st.dataframe(l_df[["symbol", "exchange", "close", "change_day_pct", "vol_ratio", "tier"]], use_container_width=True, hide_index=True)
        except Exception as e:
            st.error(f"Không tải được Market Overview: {e}")

    # TAB 2: SCREENER & SIGNAL TRACK RECORD
    with tabs[1]:
        st.subheader("🎯 Bộ Lọc Cổ Phiếu Thông Minh")
        try:
            sc_data = _cached_screener(st.session_state["refresh_nonce"])
            stocks = sc_data.get("stocks", [])
            df_sc = pd.DataFrame(stocks)
            if not df_sc.empty:
                f1, f2, f3 = st.columns(3)
                ex_opt = f1.selectbox("Sàn", ["ALL", "HOSE", "HNX", "UPCOM"])
                tier_opt = f2.selectbox("Phân hạng", ["ALL", "STRONG_BUY", "BUY", "WATCHLIST", "NEUTRAL", "AVOID"])
                kw = f3.text_input("Tìm mã CP").strip().upper()
                if ex_opt != "ALL":
                    df_sc = df_sc[df_sc["exchange"] == ex_opt]
                if tier_opt != "ALL":
                    df_sc = df_sc[df_sc["tier"] == tier_opt]
                if kw:
                    df_sc = df_sc[df_sc["symbol"].str.contains(kw, na=False)]
                cols = [c for c in ["symbol", "exchange", "sector", "close", "change_day_pct", "score", "tier", "pattern", "rsi", "entry_low", "entry_high", "stop_loss", "take_profit_1"] if c in df_sc.columns]
                st.dataframe(df_sc[cols], use_container_width=True, hide_index=True)
        except Exception as e:
            st.error(f"Lỗi Screener: {e}")

        st.divider()
        st.subheader("📊 Hiệu Suất Thực Tế Tín Hiệu vs VN-Index")
        try:
            perf = _cached_signals_perf()
            t5, t10, t20 = perf.get("t5_stats", {}), perf.get("t10_stats", {}), perf.get("t20_stats", {})
            vn_b = perf.get("benchmark_vnindex", {})
            p1, p2, p3 = st.columns(3)
            p1.metric("T+5 Win Rate", f"{t5.get('win_rate', 0)}%", f"TB: {t5.get('avg_return', 0):+.2f}% (VNIDX: {vn_b.get('vn_t5_avg', 0):+.2f}%)")
            p2.metric("T+10 Win Rate", f"{t10.get('win_rate', 0)}%", f"TB: {t10.get('avg_return', 0):+.2f}% (VNIDX: {vn_b.get('vn_t10_avg', 0):+.2f}%)")
            p3.metric("T+20 Win Rate", f"{t20.get('win_rate', 0)}%", f"TB: {t20.get('avg_return', 0):+.2f}% (VNIDX: {vn_b.get('vn_t20_avg', 0):+.2f}%)")
        except Exception as e:
            st.warning(f"Chưa tải được thống kê tín hiệu: {e}")

    # TAB 3: CHART & AI FORECAST
    with tabs[2]:
        c_sym, c_per, c_mod = st.columns(3)
        sym = c_sym.selectbox("Chỉ số / Mã CP", ["VNINDEX", "VN30", "HNX", "UPCOM", "VCB", "FPT", "SSI", "HPG", "MBB"])
        per = c_per.selectbox("Khung thời gian", ["3M", "6M", "1Y", "2Y"], index=2)
        mod = c_mod.selectbox("Mô hình AI Dự báo VN-Index", ["prophet", "gradient_boosting"])

        try:
            hist = vn_market.get_history(sym, per) if sym in vn_market.INDEXES else vn_market.get_stock_history(sym, per)
            df_h = pd.DataFrame(hist)
            if not df_h.empty:
                fig = go.Figure(data=[go.Candlestick(
                    x=df_h["time"], open=df_h["open"], high=df_h["high"], low=df_h["low"], close=df_h["close"], name=sym
                )])
                fig.update_layout(template="plotly_dark", height=420, margin=dict(l=10, r=10, t=30, b=10), xaxis_rangeslider_visible=False)
                st.plotly_chart(fig, use_container_width=True)
        except Exception as e:
            st.error(f"Lỗi biểu đồ {sym}: {e}")

        st.subheader("🤖 Dự Báo VN-Index Phiên Tiếp Theo (Walk-Forward)")
        try:
            fc = vn_market.forecast_index(refresh=False, model_type=mod)
            f1, f2, f3, f4 = st.columns(4)
            f1.metric("Dự báo Đóng cửa", f"{fc.get('forecast_close', '—')}", f"{fc.get('predicted_return_pct', 0):+.2f}%")
            f2.metric("Biên độ 95%", f"{fc.get('range_low', '—')} – {fc.get('range_high', '—')}")
            f3.metric("Độ chính xác hướng (Walk-Forward)", f"{fc.get('confidence_score', '—')}%")
            f4.metric("MAE kiểm định", f"{fc.get('metrics', {}).get('validation_mae_points', '—')} điểm")
            st.caption(f"Mô hình thực thi: **{fc.get('model')}** | Xác suất: Tăng {fc['probabilities']['up']}% • Đi ngang {fc['probabilities']['sideway']}% • Giảm {fc['probabilities']['down']}%")
            if fc.get("market_scenario"):
                st.info(fc["market_scenario"])
        except Exception as e:
            st.error(f"Lỗi dự báo AI: {e}")

    # TAB 4: BACKTESTING
    with tabs[3]:
        st.subheader("🧪 Kiểm Thử Chiến Lược (Tuân thủ T+2.5, Lô 100, Biên độ trần/sàn)")
        b1, b2, b3, b4 = st.columns(4)
        bt_strat = b1.selectbox("Chiến lược", ["AI_MULTI_FACTOR", "EMA_GOLDEN_CROSS", "BOLLINGER_REVERSION", "BREAKOUT_VOL_SURGE"])
        bt_sym = b2.text_input("Mã cổ phiếu", value="SSI").strip().upper()
        bt_per = b3.selectbox("Chu kỳ", ["1Y", "2Y", "5Y"], index=1)
        bt_cap = b4.number_input("Vốn ban đầu (VND)", min_value=10_000_000, value=100_000_000, step=10_000_000)
        if st.button("▶️ Chạy Backtest", type="primary"):
            try:
                with st.spinner("Đang mô phỏng khớp lệnh..."):
                    res = vn_market.run_backtest(bt_strat, bt_sym, bt_per, float(bt_cap))
                m1, m2, m3, m4 = st.columns(4)
                m1.metric("Lợi nhuận Chiến lược", f"{res.get('total_return_pct', 0):+.2f}%", f"Buy&Hold: {res.get('benchmark_return_pct', 0):+.2f}%")
                m2.metric("Win Rate", f"{res.get('win_rate', 0)}%", f"Tổng lệnh: {res.get('total_trades', 0)}")
                m3.metric("Profit Factor", f"{res.get('profit_factor', 0)}", f"Max DD: {res.get('max_drawdown_pct', 0)}%")
                m4.metric("Alpha vs VN-Index", f"{res.get('alpha_vs_vnindex', '—')}%")
                eq_df = pd.DataFrame(res.get("equity_curve", []))
                if not eq_df.empty:
                    st.line_chart(eq_df.set_index("time")["equity"])
                tr_df = pd.DataFrame(res.get("recent_trades", []))
                if not tr_df.empty:
                    st.dataframe(tr_df, use_container_width=True, hide_index=True)
            except Exception as e:
                st.error(f"Lỗi Backtesting: {e}")

    # TAB 5: PORTFOLIO & WATCHLIST
    with tabs[4]:
        col_p, col_w = st.columns([1.4, 1])
        with col_p:
            st.subheader("💼 Danh Mục Đầu Tư")
            with st.form("add_port_form", clear_on_submit=True):
                pa, pb, pc = st.columns(3)
                p_sym = pa.text_input("Mã CP", placeholder="VD: FPT").strip().upper()
                p_sh = pb.number_input("Khối lượng", min_value=100, step=100, value=100)
                p_pr = pc.number_input("Giá vốn (nghìn đ)", min_value=0.1, step=0.5, value=20.0)
                if st.form_submit_button("➕ Thêm vào danh mục"):
                    if p_sym:
                        vn_market.add_portfolio_item(p_sym, int(p_sh), float(p_pr))
                        st.rerun()
            try:
                port = vn_market.get_portfolio()
                items = port.get("items", [])
                if items:
                    df_p = pd.DataFrame(items)
                    st.dataframe(df_p, use_container_width=True, hide_index=True)
                    del_id = st.number_input("Nhập ID muốn xóa", min_value=1, step=1)
                    if st.button("🗑️ Xóa mã khỏi danh mục"):
                        vn_market.delete_portfolio_item(int(del_id))
                        st.rerun()
                else:
                    st.info("Danh mục hiện đang trống.")
            except Exception as e:
                st.error(f"Lỗi danh mục: {e}")

        with col_w:
            st.subheader("⭐ Watchlist")
            w_sym = st.text_input("Thêm mã theo dõi", placeholder="VD: VCB").strip().upper()
            if st.button("➕ Theo dõi"):
                if w_sym:
                    vn_market.add_watchlist(w_sym)
                    st.rerun()
            try:
                wl = vn_market.get_watchlist()
                if wl:
                    df_w = pd.DataFrame(wl)
                    cols_w = [c for c in ["symbol", "close", "change_day_pct", "score", "tier"] if c in df_w.columns]
                    st.dataframe(df_w[cols_w], use_container_width=True, hide_index=True)
                else:
                    st.info("Watchlist trống.")
            except Exception as e:
                st.error(f"Lỗi Watchlist: {e}")

    # TAB 6: AI COPILOT & NEWS
    with tabs[5]:
        st.subheader("🤖 Chuyên Gia AI Copilot")
        api_key = st.text_input("Google Gemini API Key (tùy chọn)", type="password")
        query = st.text_area("Đặt câu hỏi về thị trường hoặc mã cổ phiếu (VD: Phân tích SSI ngắn hạn)")
        if st.button("💬 Gửi câu hỏi", type="primary") and query.strip():
            with st.spinner("AI đang phân tích..."):
                ans = vn_market.answer_ai_copilot(query.strip(), api_key=api_key.strip() or None, provider="gemini")
                st.markdown(ans.get("answer", ""))

        st.divider()
        st.subheader("📰 Tin Tức Thị Trường & Sentiment AI")
        try:
            news_res = vn_market.get_ai_news(refresh=False)
            for art in news_res.get("items", [])[:10]:
                st.markdown(f"- **[{art.get('sentiment', 'NEUTRAL')}]** [{art.get('title')}]({art.get('link', '#')}) *({art.get('published', '')})*")
        except Exception as e:
            st.warning(f"Chưa tải được tin tức: {e}")

    st.markdown(
        """
        <div class="disclaimer-box">
          <strong>⚠️ TUYÊN BỐ MIỄN TRỪ TRÁCH NHIỆM:</strong> Nền tảng này là công cụ hỗ trợ nghiên cứu định lượng độc lập.
          Mọi tín hiệu (BUY / STRONG_BUY), điểm số định lượng và kịch bản dự báo không cấu thành lời khuyên đầu tư tài chính hay khuyến nghị mua bán chứng khoán.
        </div>
        """,
        unsafe_allow_html=True,
    )


claims = _check_authenticated()
if not claims:
    render_login_screen()
else:
    main_app(claims)
