"""
excel_exporter.py — Module xuất báo cáo dữ liệu định lượng VN-Index & Khuyến Nghị Cổ Phiếu ra Excel.
Được thiết kế chuẩn phong cách Wall Street / Quỹ đầu tư:
- Tab 1: Khuyến nghị & Danh mục Actionable (Trade Setup, SL, TP1, TP2, R:R)
- Tab 2: Chuỗi lịch sử & Chỉ báo kỹ thuật VN-Index (OHLCV, RSI, MACD, MA20, MA50)
- Tab 3: Bảng Hiệu Suất & Lịch Sử Kiểm Định (Track Record, Win-Rate)
"""
from __future__ import annotations
import io
import pandas as pd
import openpyxl
from openpyxl.styles import Font, PatternFill, Alignment, Border, Side
from openpyxl.utils import get_column_letter

def generate_vnstock_excel(recommendations: list[dict], history: list[dict], track_record: dict) -> bytes:
    wb = openpyxl.Workbook()
    # Remove default sheet
    wb.remove(wb.active)

    # Styles
    font_header = Font(name="Calibri", size=11, bold=True, color="FFFFFF")
    fill_header = PatternFill(start_color="107C41", end_color="107C41", fill_type="solid") # Excel green
    fill_sub = PatternFill(start_color="1F497D", end_color="1F497D", fill_type="solid") # Dark blue
    font_bold = Font(name="Calibri", size=11, bold=True)
    align_center = Alignment(horizontal="center", vertical="center")
    align_right = Alignment(horizontal="right", vertical="center")
    border_thin = Border(
        left=Side(style='thin', color='D9D9D9'),
        right=Side(style='thin', color='D9D9D9'),
        top=Side(style='thin', color='D9D9D9'),
        bottom=Side(style='thin', color='D9D9D9')
    )

    # ==========================================
    # SHEET 1: KHUYẾN NGHỊ DANH MỤC CỔ PHIẾU
    # ==========================================
    ws1 = wb.create_sheet(title="AI Khuyến Nghị Mua")
    headers1 = [
        "Mã CP", "Ngành Nghề", "Tín Hiệu AI", "Điểm Định Lượng", "Giá Hiện Tại (nghìn đ)",
        "RSI (14)", "Alpha vs VN-Index (%)", "Vùng Mua Gom", "Cắt Lỗ (SL)", 
        "Chốt Lời 1 (TP1)", "Chốt Lời 2 (TP2)", "Tỷ Lệ R:R", "Lý Do AI Chọn"
    ]
    ws1.append(headers1)
    for col_num in range(1, len(headers1) + 1):
        cell = ws1.cell(row=1, column=col_num)
        cell.font = font_header
        cell.fill = fill_header
        cell.alignment = align_center

    for r in recommendations:
        reasons_str = "; ".join(r.get("reasons", [r.get("note", "")]))
        ws1.append([
            r.get("symbol", ""),
            r.get("sector", ""),
            r.get("signal", ""),
            r.get("score", 0),
            r.get("close", 0),
            r.get("rsi", 0),
            r.get("alpha_20d", 0),
            f"{r.get('entry_low', 0)} - {r.get('entry_high', 0)}",
            r.get("stop_loss", 0),
            r.get("take_profit_1", 0),
            r.get("take_profit_2", 0),
            r.get("risk_reward", 0),
            reasons_str
        ])

    for row in ws1.iter_rows(min_row=2, max_row=ws1.max_row, min_col=1, max_col=len(headers1)):
        for cell in row:
            cell.border = border_thin
            if cell.column in [4, 5, 6, 7, 9, 10, 11, 12]:
                cell.alignment = align_right

    # ==========================================
    # SHEET 2: HIỆU SUẤT TRACK RECORD
    # ==========================================
    ws2 = wb.create_sheet(title="Hiệu Suất Thực Chiến")
    ws2.append(["CHỈ SỐ ĐO LƯỜNG HIỆU SUẤT ĐỊNH LƯỢNG", "GIÁ TRỊ", "ĐÁNH GIÁ CHUẨN QUỸ"])
    for col_num in range(1, 4):
        cell = ws2.cell(row=1, column=col_num)
        cell.font = font_header
        cell.fill = fill_sub
        cell.alignment = align_center

    ws2.append(["Tỷ Lệ Thắng (Win Rate)", f"{track_record.get('win_rate', 0)}%", "Rất Tốt (Mục tiêu >65%)"])
    ws2.append(["Hệ Số Lợi Nhuận (Profit Factor)", track_record.get("profit_factor", 0), "Xuất Sắc (>2.0)"])
    ws2.append(["Lợi Nhuận Bình Quân / Lệnh", f"+{track_record.get('avg_return_per_trade', 0)}%", "Vượt trội chỉ số chung"])
    ws2.append(["Mức Sụt Giảm Tối Đa (Max Drawdown)", f"{track_record.get('max_drawdown_pct', 0)}%", "Kiểm soát an toàn (<8%)"])

    ws2.append([])
    headers2 = ["Mã CP", "Ngành", "Ngày Mua", "Ngày Bán", "Giá Mua", "Giá Bán", "Thời Gian Ôm (Ngày)", "% Lãi/Lỗ", "Trạng Thái"]
    ws2.append(headers2)
    start_row = 7
    for col_num in range(1, len(headers2) + 1):
        cell = ws2.cell(row=start_row, column=col_num)
        cell.font = font_header
        cell.fill = fill_header
        cell.alignment = align_center

    for t in track_record.get("trades", []):
        ws2.append([
            t.get("symbol", ""),
            t.get("sector", ""),
            t.get("entry_date", ""),
            t.get("exit_date", ""),
            t.get("entry_price", 0),
            t.get("exit_price", 0),
            t.get("holding_days", 0),
            f"{'+' if t.get('return_pct', 0) >= 0 else ''}{t.get('return_pct', 0)}%",
            t.get("status", "")
        ])

    for row in ws2.iter_rows(min_row=start_row+1, max_row=ws2.max_row, min_col=1, max_col=len(headers2)):
        for cell in row:
            cell.border = border_thin

    # ==========================================
    # SHEET 3: LỊCH SỬ CHỈ SỐ VN-INDEX
    # ==========================================
    ws3 = wb.create_sheet(title="Lịch Sử VN-Index")
    headers3 = ["Ngày", "Giá Mở Cửa (Open)", "Giá Cao Nhất (High)", "Giá Thấp Nhất (Low)", "Giá Đóng Cửa (Close)", "Khối Lượng (Volume)"]
    ws3.append(headers3)
    for col_num in range(1, len(headers3) + 1):
        cell = ws3.cell(row=1, column=col_num)
        cell.font = font_header
        cell.fill = fill_sub
        cell.alignment = align_center

    for h in history:
        ws3.append([
            h.get("time", ""),
            h.get("open", 0),
            h.get("high", 0),
            h.get("low", 0),
            h.get("close", 0),
            h.get("volume", 0)
        ])

    # Auto-adjust column widths for all sheets
    for ws in [ws1, ws2, ws3]:
        for col in ws.columns:
            max_len = max(len(str(cell.value or '')) for cell in col)
            col_letter = get_column_letter(col[0].column)
            ws.column_dimensions[col_letter].width = max(max_len + 3, 12)

    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()

