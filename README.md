# VN-Index AI | Professional Financial Trading Platform (v4.1.0 Institutional Grade)

Hệ thống phân tích & hỗ trợ ra quyết định đầu tư chứng khoán chuyên nghiệp chuẩn **FiinTrade & FireAnt**, ứng dụng học máy nâng cao (**HistGradientBoostingRegressor**), kiểm định định lượng không thiên lệch (**Zero Look-Ahead Bias Backtesting**) và dữ liệu thị trường trực tiếp đã xác thực từ Yahoo Finance kết hợp VNDirect DChart API cho TTCK Việt Nam.

---

## 🌟 Tính Năng Nổi Bật (9 Phân Hệ Chuyên Nghiệp)

1. **🌐 Tổng Quan Thị Trường & AI Market Outlook**:
   - Độ rộng thị trường: Số mã Tăng (Xanh), Giảm (Đỏ), Đứng giá (Vàng), Trần (Tím), Sàn (Xanh lơ).
   - Thanh khoản toàn thị trường (Tỷ đồng) so với trung bình 20 phiên (% chênh lệch thanh khoản thực tế).
   - Top 10 Cổ phiếu Tăng mạnh nhất, Top 10 Cổ phiếu Giảm sâu nhất, Top Cổ phiếu Thanh khoản đột biến (Volume Surge).
   - Bảng Nhóm ngành dẫn dắt thị trường (Sector Leadership: số mã, % tăng trung bình, GTGD).
   - **AI Market Outlook**: Tự động nhận định xu hướng thị trường (Uptrend/Downtrend/Sideway), vùng hỗ trợ (Support), kháng cự (Resistance) và khuyến nghị chiến lược dựa trên dữ liệu thực tế.
   - **Minh bạch Dữ liệu Tổ chức**: Khối ngoại & Tự doanh hiển thị trạng thái yêu cầu feed Level 2 (thông báo rõ ràng khi chưa có API miễn phí xác minh thay vì bịa đặt số liệu ảo).

2. **🗺️ Bản Đồ Nhiệt (Stock Heatmap) & Luân Chuyển Ngành (Sector Rotation)**:
   - **Heatmap thị trường**: Trực quan hóa toàn bộ thị trường theo ngành và sàn giao dịch. Kích thước ô tỷ lệ với giá trị giao dịch, màu sắc chuẩn xanh/đỏ/tím/lơ.
   - **Sector Rotation Matrix**: Phân loại các nhóm ngành vào 4 góc phần tư dựa trên Momentum 5 phiên, Trend 20 phiên và Alpha thực tế của từng mã thành phần:
     - 🚀 *Dẫn dắt (Leading)*: Động lượng mạnh & Xu hướng trung hạn tích cực.
     - 🌱 *Cải thiện (Improving)*: Dòng tiền bắt đầu quay lại tích lũy tạo đáy.
     - ⚠️ *Suy yếu (Weakening)*: Động lượng ngắn hạn suy giảm.
     - ❄️ *Tụt hậu (Lagging)*: Dòng tiền rút lui, cần kiên nhẫn quan sát.

3. **🎯 Bộ Lọc Cổ Phiếu Thông Minh & Biểu Đồ Kỹ Thuật SSI iBoard Style**:
   - Sàng lọc đa tiêu chí: P/E thực tế (< 10x, 10-16x), ROE thực tế (> 15%, > 20%), Điểm định lượng AI (0-100), Sức mạnh tương đối (Alpha 20D), Ngành nghề.
   - **Cửa Sổ Biểu Đồ Tương Tác Chuẩn SSI iBoard (Popup Chart)** khi nhấp chuột vào bất kỳ mã cổ phiếu nào:
     - Header thông tin: Mã CK, Sàn (HOSE/HNX/UPCoM), Tên đầy đủ doanh nghiệp, Tín hiệu AI.
     - Thanh thống kê phiên: Thị giá lớn, +/- %, Giá Trần (Tím), Sàn (Xanh lơ), Tham chiếu (Vàng), Mở cửa, Thấp/Cao, Tổng KL, GTGD.
     - Biểu đồ nến/đường kỹ thuật với các khung thời gian 1T, 3T, 6T, 1N, 2N.
     - Tích hợp 2 đường trung bình động MA20 (Vàng), MA50 (Xanh) và khối lượng phân bổ màu theo phiên tăng/giảm.
     - Bảng kế hoạch giao dịch chuẩn quỹ: Vùng mua gom, Cắt lỗ kỷ luật, Chốt lời mục tiêu TP1 & TP2, Tỷ lệ R:R và chỉ báo xung lực (RSI, MACD, Dòng tiền CLV).

4. **📈 Biểu Đồ Kỹ Thuật Thị Trường & Dự Báo Học Máy AI T+1**:
   - Biểu đồ nến/đường VN-Index tương tác với các khung thời gian 1M, 6M, 1Y, 2Y.
   - Thước đo sức khỏe thị trường (Market Health Score 0-100) phân rã 5 trụ cột kỹ thuật & dòng tiền.
   - Mô hình học máy AI T+1 (**HistGradientBoostingRegressor**) dự báo biên độ kỳ vọng, hướng đi và độ tin cậy được hiệu chuẩn theo sai số thực nghiệm validation MAE/σ.

5. **💼 Quản Lý Danh Mục Cá Nhân & AI Portfolio Advisor**:
   - Thêm/Xóa vị thế cổ phiếu, số lượng nắm giữ, giá vốn mua. Không chèn vị thế giả lập.
   - Tự động tính giá trị thị trường, Lãi/Lỗ thực tế (Net PnL số tiền và %), Tỷ trọng từng mã (Weight %).
   - Biểu đồ tròn phân bổ tỷ trọng theo ngành (Sector Allocation).
   - **AI Portfolio Advisor**: Đánh giá điểm đa dạng hóa (Diversification Score 0-100), cảnh báo rủi ro tập trung mã (>30%) hoặc ngành (>40%), đề xuất phương án cơ cấu tái cân bằng.

7. **🤖 Chuyên Gia AI Copilot (Interactive Assistant)**:
   - Trợ lý AI hỏi đáp trực tiếp về từng mã cổ phiếu (ví dụ: *"Phân tích HPG"*, *"Có nên mua FPT?"*, *"Dòng tiền SSI"*).
   - Bóc tách kỹ thuật (RSI, MACD, Bollinger, Fibo), sức khỏe cơ bản từ Yahoo Finance (P/E, P/B, ROE, EPS, Vốn hóa), dòng tiền chủ động CLV và kế hoạch giao dịch chi tiết.

8. **🏆 Kiểm Chứng AI & Hệ Thống Backtesting Chiến Lược (Zero Look-Ahead Bias)**:
   - Bảng lịch sử tín hiệu AI ghi nhận thực tế từ các vị thế chốt lời/cắt lỗ thực, không sinh lệnh ảo.
   - **Công cụ Backtesting Chuẩn Định Lượng Quỹ**: Kiểm thử 4 chiến lược trên dữ liệu lịch sử quá khứ:
     1. *AI Multi-Factor Alpha* (Trend + RSI + Alpha)
     2. *EMA Golden Cross* (EMA20 cắt lên EMA50)
     3. *Bollinger Mean Reversion* (Bắt đáy dải dưới)
     4. *Breakout 20-Day High & Volume Surge*
   - Khớp lệnh tại **Giá Mở Cửa phiên T+1 (Next Open)** loại trừ 100% thiên lệch nhìn trước (Zero Look-Ahead Bias).
   - Tuân thủ **Chu kỳ thanh toán T+2.5 Việt Nam**: Chỉ được bán sau tối thiểu 2 phiên giao dịch hoàn tất chuyển giao cổ phiếu.
   - Làm tròn **Lô chuẩn 100 cổ phiếu** và tôn trọng **Biên độ trần/sàn** (HOSE ±7%, HNX ±10%, UPCoM ±15%).
   - Khấu trừ **0.35% chi phí thực tế/vòng** (0.15% phí giao dịch 2 chiều + 0.10% thuế TNCN bán + 0.10% trượt giá slippage).
   - Đo lường phân tách **In-Sample (Train 70%)** và **Out-of-Sample (Test 30%)**, so sánh trực tiếp với Benchmark VN-Index Buy & Hold.

9. **🔔 Cảnh Báo Tự Động & Trung Tâm Tin Tức AI**:
   - Thiết lập quy tắc cảnh báo: Giá chạm mục tiêu, RSI quá mua/quá bán, Khối lượng bùng nổ (>1.5x MA20).
   - Nút kiểm tra quét nhanh cảnh báo thời gian thực (`POST /api/alerts/check`).
   - Tin tức chứng khoán thời sự cập nhật liên tục từ CafeF RSS, AI tự động đánh giá Sentiment (Tích cực / Tiêu cực / Trung lập), gắn thẻ mã CP và ngành liên quan.

10. **⭐ Watchlist Cá Nhân (Danh Sách Theo Dõi)**:
    - Theo dõi các mã quan tâm, tìm kiếm nhanh và mở modal chi tiết 1-click.

---

## 🚀 Hướng Dẫn Cài Đặt & Chạy Trực Tiếp

### 1. Yêu cầu môi trường
* Python 3.9 - 3.12 (Khuyến nghị 3.10 hoặc 3.11)

### 2. Cài đặt thư viện
```bash
pip install -r requirements.txt
```

### 3. Cấu hình biến môi trường & tài khoản đăng nhập
Sao chép tệp mẫu `.env.example` thành `.env` và thiết lập tài khoản đăng nhập quản trị (`DEFAULT_ADMIN_USER`, `DEFAULT_ADMIN_PASS`):
```bash
cp .env.example .env
```
*(Trên Windows PowerShell: `Copy-Item .env.example .env`)*

### 4. Khởi động nền tảng
* **Windows (1-click):** Nhấp đúp vào file `start.bat`
* **Linux / macOS:** Chạy file `./start.sh`
* **Dòng lệnh thông thường:**
```bash
python run.py
```

Trình duyệt sẽ tự động mở tại địa chỉ: **`http://127.0.0.1:8000`** (hoặc port cấu hình trong `.env`). Đăng nhập bằng tài khoản đã thiết lập trong `.env`.

---

## 🏛️ Cấu Trúc Mã Nguồn

```text
VN-Index-AI/
├── backend/
│   ├── auth.py             # Xác thực đăng nhập PBKDF2 & Token HMAC-SHA256
│   ├── main.py             # FastAPI Server & REST APIs (bảo vệ bởi Auth Middleware)
│   ├── vn_market.py        # Core Engine: Yahoo Finance + VNDirect Data, Indicators, AI Models, Portfolio, Screener, Backtesting
│   ├── rl_strategy.py      # Q-Learning Agent cho phái sinh VN30F1M
│   ├── excel_exporter.py   # Xuất báo cáo định lượng Excel 3 sheet (.xlsx)
│   └── __init__.py
├── frontend/
│   └── index.html          # Professional Trading Dashboard (Dark Mode FiinTrade Style, 10 Tabs, Chart.js)
├── data/
│   └── vnindex_cache.sqlite3 # CSDL SQLite lưu trữ Cache, Portfolio, Alerts, Signals, Watchlist
├── run.py                  # Script khởi động tự động dò port & mở trình duyệt
├── start.bat               # Trình khởi động 1-click cho Windows
├── start.sh                # Trình khởi động cho Linux/macOS
├── .env.example            # Bản mẫu cấu hình biến môi trường
├── requirements.txt        # Danh sách thư viện phụ thuộc
└── README.md               # Tài liệu hướng dẫn chi tiết
```

---

## 🔒 Cam Kết Tính Minh Bạch Dữ Liệu
* **Nguồn dữ liệu:** Yahoo Finance làm nguồn ưu tiên miễn phí kết hợp VNDirect DChart API dự phòng chính thức.
* **Thời gian & Xác minh:** Mọi phản hồi dữ liệu đều đi kèm `source`, `updated_at` và `verified=True`.
* **Tuyệt đối không giả lập:** Không sử dụng các phép tính băm `ord(c)` tạo số giả, không sinh dữ liệu khớp lệnh/độ sâu ảo, không chèn giao dịch danh mục khống. Các trường dữ liệu yêu cầu cổng trả phí chuyên nghiệp (L2 Depth, Khối ngoại realtime, Báo cáo tài chính F-Score/Z-Score 3 năm) được thông báo rõ ràng về trạng thái và nguồn cung cấp.
