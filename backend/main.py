from __future__ import annotations
import logging, os, sys
from pathlib import Path
from fastapi import FastAPI, HTTPException, Query, Request, Response, Body
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, Response
from pydantic import BaseModel
from typing import Optional

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))
import vn_market
import rl_strategy
import excel_exporter
import auth

logging.basicConfig(level=os.getenv('LOG_LEVEL', 'INFO'))
log = logging.getLogger('vnindex-ai')

app = FastAPI(
    title='VN-Index AI | Professional Financial Trading Platform',
    version='4.0.0',
    description='Hệ thống phân tích & hỗ trợ ra quyết định đầu tư chứng khoán chuyên nghiệp chuẩn FiinTrade & FireAnt cho TTCK Việt Nam.'
)

PUBLIC_API_PATHS = {'/api/health', '/api/auth/login', '/api/auth/logout'}

@app.middleware('http')
async def require_api_auth(request: Request, call_next):
    path = request.url.path
    if request.method == 'OPTIONS' or not path.startswith('/api/') or path in PUBLIC_API_PATHS:
        return await call_next(request)

    token = auth.extract_token_from_request(request)
    claims = auth.verify_access_token(token) if token else None
    if not claims:
        return JSONResponse(
            status_code=401,
            content={'detail': 'Phiên đăng nhập không hợp lệ hoặc đã hết hạn. Vui lòng đăng nhập.'}
        )
    request.state.user = claims
    return await call_next(request)

app.add_middleware(
    CORSMiddleware,
    allow_origins=os.getenv('CORS_ORIGINS', '*').split(','),
    allow_methods=['*'],
    allow_headers=['*']
)

class LoginRequest(BaseModel):
    username: str
    password: str

class CopilotQuery(BaseModel):
    query: str
    api_key: Optional[str] = None
    provider: Optional[str] = "gemini"

class AlertRule(BaseModel):
    symbol: str
    target_value: float
    alert_type: str = "PRICE"
    condition: str = "GREATER_THAN" # GREATER_THAN or LESS_THAN
    note: Optional[str] = ""

class PortfolioItemCreate(BaseModel):
    symbol: str
    shares: int
    buy_price: float
    buy_date: Optional[str] = ""
    notes: Optional[str] = ""

@app.get('/')
def home():
    return FileResponse(ROOT / 'frontend' / 'index.html', headers={'Cache-Control': 'no-cache'})

@app.get('/favicon.ico', include_in_schema=False)
def favicon():
    svg = '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 32 32"><rect width="32" height="32" rx="6" fill="#0e1626"/><path d="M6 22 L13 14 L19 18 L26 8" stroke="#10b981" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round" fill="none"/><circle cx="26" cy="8" r="2" fill="#10b981"/></svg>'
    return Response(content=svg, media_type='image/svg+xml')

@app.get('/api/health')
def health():
    return {
        'status': 'ok',
        'app': 'VN-Index AI Institutional Platform (FiinTrade & FireAnt Grade)',
        'version': app.version,
        'supported_indexes': list(vn_market.INDEXES.keys()),
        'total_stocks_universe': len(vn_market.VN_STOCKS_UNIVERSE),
        'data_sources': ['Yahoo Finance (Primary Free Feed)', 'VNDirect DChart API (Real-time Backup)']
    }

@app.post('/api/auth/login')
def auth_login(payload: LoginRequest, response: Response):
    if not auth.has_any_user():
        raise HTTPException(
            status_code=503,
            detail='Hệ thống chưa có tài khoản nào. Vui lòng cấu hình DEFAULT_ADMIN_USER và DEFAULT_ADMIN_PASS trong Environment Variables (Render / .env).'
        )
    user = auth.authenticate_user(payload.username, payload.password)
    if not user:
        raise HTTPException(status_code=401, detail='Sai tên đăng nhập hoặc mật khẩu.')
    token = auth.create_access_token(user)
    response.set_cookie(
        key=auth.TOKEN_COOKIE_NAME,
        value=token,
        httponly=True,
        samesite='lax',
        max_age=auth.TOKEN_TTL_SECONDS,
        path='/'
    )
    return {
        'status': 'ok',
        'access_token': token,
        'token_type': 'bearer',
        'expires_in': auth.TOKEN_TTL_SECONDS,
        'user': {
            'username': user['username'],
            'role': user['role']
        }
    }

@app.post('/api/auth/logout')
def auth_logout(response: Response):
    response.delete_cookie(key=auth.TOKEN_COOKIE_NAME, path='/')
    return {'status': 'ok', 'message': 'Đã đăng xuất thành công.'}

@app.get('/api/auth/me')
def auth_me(request: Request):
    claims = getattr(request.state, 'user', None)
    if not claims:
        raise HTTPException(status_code=401, detail='Chưa đăng nhập.')
    return {
        'authenticated': True,
        'username': claims.get('sub'),
        'role': claims.get('role', 'user')
    }

@app.get('/api/market/session')
def market_session():
    return vn_market.session_status()

@app.get('/api/market/overview')
def market_overview(refresh: bool = False):
    """Market Breadth, Liquidity vs 20D MA, Top Gainers/Losers/Surge, Sector Leadership, AI Market Outlook."""
    try:
        return vn_market.get_market_overview(refresh)
    except Exception as e:
        cached = vn_market._cache_get('market_overview_snapshot', allow_stale=True)
        if cached:
            return cached
        raise HTTPException(503, detail=f'Chưa tải được Market Overview: {e}')

@app.get('/api/market/history')
def market_history(symbol: str = 'VNINDEX', period: str = '2Y', refresh: bool = False):
    symbol = symbol.upper()
    if symbol not in vn_market.INDEXES and not (symbol.isalnum() and len(symbol) <= 6):
        raise HTTPException(400, 'Mã chỉ số hoặc cổ phiếu không hợp lệ')
    try:
        data = vn_market.get_history(symbol, period, refresh)
        name = vn_market.INDEXES.get(symbol, f'Cổ phiếu {symbol}')
        return {'symbol': symbol, 'name': name, 'data': data, 'count': len(data)}
    except Exception as e:
        raise HTTPException(503, detail=str(e))

@app.get('/api/market/realtime-board')
def realtime_board():
    try:
        return vn_market.get_realtime_board()
    except Exception as e:
        cached = vn_market._cache_get('realtime_board_snapshot', allow_stale=True)
        if cached:
            return cached
        raise HTTPException(503, detail=f'Chưa tải được bảng giá Real-time: {e}')

@app.get('/api/market/heatmap')
def market_heatmap(exchange: str = Query('ALL'), sector: str = Query('ALL')):
    try:
        return vn_market.get_market_heatmap(exchange, sector)
    except Exception as e:
        cached = vn_market._cache_get(f'market_heatmap_{exchange}_{sector}_v3', allow_stale=True)
        if cached:
            return cached
        return {
            'timestamp': '',
            'count': 0,
            'stocks': [],
            'exchanges': ['ALL', 'HOSE', 'HNX', 'UPCOM'],
            'sectors': sorted(list(set(vn_market.SECTOR_MAP.values())))
        }

@app.get('/api/market/sector-rotation')
def sector_rotation():
    try:
        return vn_market.get_sector_rotation()
    except Exception as e:
        cached = vn_market._cache_get('sector_rotation_snapshot_v3', allow_stale=True)
        if cached:
            return cached
        return {
            'timestamp': '',
            'benchmark_vnindex': {'return_5d': 0.0, 'return_20d': 0.0},
            'sectors': [],
            'leading_sectors': [],
            'improving_sectors': [],
            'weakening_sectors': [],
            'lagging_sectors': []
        }

@app.get('/api/market/health-score')
def health_score(refresh: bool = False):
    try:
        return vn_market.market_health(refresh)
    except Exception as e:
        cached = vn_market._cache_get('market_health_snapshot', allow_stale=True)
        if cached:
            return cached
        raise HTTPException(503, detail=f'Chưa tính được Market Health Score: {e}')

@app.get('/api/market/regime')
def market_regime(refresh: bool = False):
    try:
        return vn_market.get_market_regime(refresh=refresh)
    except Exception as e:
        cached = vn_market._cache_get('market_regime_vnindex_v4', allow_stale=True)
        if cached:
            return cached
        raise HTTPException(503, detail=f'Chưa phân tích được Market Regime: {e}')

@app.get('/api/forecast')
def forecast(refresh: bool = False, model: str = Query('prophet')):
    try:
        return vn_market.forecast_index(refresh=refresh, model_type=model)
    except Exception as e:
        cached = vn_market._cache_get(f'forecast_index_{model}_v4', allow_stale=True)
        if cached:
            return cached
        raise HTTPException(503, detail=f'Chưa tạo được dự báo AI: {e}')

@app.get('/api/stocks/recommendations')
def recommendations(
    refresh: bool = False,
    limit: int = Query(30, ge=1, le=80),
    sector: str = Query('ALL')
):
    try:
        return vn_market.stock_ranking(refresh, limit, sector_filter=sector)
    except Exception as e:
        cached = vn_market._cache_get('stock_ranking_all_v4', allow_stale=True)
        if cached:
            return cached
        raise HTTPException(503, detail=f'Chưa thể xếp hạng cổ phiếu: {e}')
    except Exception as e:
        raise HTTPException(503, detail=f'Chưa thể xếp hạng cổ phiếu: {e}')

@app.get('/api/screener')
def screener(
    sector: str = Query('ALL'),
    exchange: str = Query('ALL'),
    tier: str = Query('ALL'),
    pattern: str = Query('ALL'),
    style: str = Query('ALL'),
    min_score: float = Query(0.0),
    search: str = Query(''),
    limit: int = Query(100, ge=1, le=200),
    refresh: bool = False
):
    try:
        return vn_market.get_stock_screener(
            sector=sector,
            exchange=exchange,
            tier=tier,
            pattern=pattern,
            style=style,
            min_score=min_score,
            search=search,
            limit=limit,
            refresh=refresh
        )
    except Exception as e:
        raise HTTPException(503, detail=f'Lỗi lọc cổ phiếu: {e}')

@app.get('/api/screener/signals-performance')
@app.get('/api/signals/performance')
def screener_signals_performance(refresh: bool = False):
    try:
        return vn_market.get_signals_performance(refresh=refresh)
    except Exception as e:
        raise HTTPException(503, detail=f'Chưa tải được thống kê hiệu suất tín hiệu: {e}')

@app.get('/api/stocks/{symbol}/detail')
def stock_detail(symbol: str):
    """Full detail view for a specific stock: technical, fundamental, peer comparison, multi-timeframe, trade plan."""
    if not symbol.isalnum() or len(symbol) > 6:
        raise HTTPException(400, 'Mã cổ phiếu không hợp lệ')
    try:
        return vn_market.get_stock_detail(symbol)
    except Exception as e:
        raise HTTPException(503, detail=str(e))

@app.get('/api/stocks/{symbol}/history')
def stock_history(symbol: str, period: str = '1Y', refresh: bool = False):
    if not symbol.isalnum() or len(symbol) > 6:
        raise HTTPException(400, 'Mã cổ phiếu không hợp lệ')
    try:
        return {'symbol': symbol.upper(), 'data': vn_market.get_stock_history(symbol, period, refresh)}
    except Exception as e:
        raise HTTPException(503, detail=str(e))

# -------------------------------------------------------------
# PORTFOLIO MANAGEMENT & ADVISOR
# -------------------------------------------------------------
@app.get('/api/portfolio')
def get_user_portfolio():
    try:
        return vn_market.get_portfolio()
    except Exception as e:
        raise HTTPException(503, detail=f'Không tải được danh mục: {e}')

@app.post('/api/portfolio/add')
def add_user_portfolio(item: PortfolioItemCreate):
    try:
        return vn_market.add_portfolio_item(item.symbol, item.shares, item.buy_price, item.buy_date or "", item.notes or "")
    except Exception as e:
        raise HTTPException(500, detail=f'Lỗi thêm cổ phiếu: {e}')

@app.delete('/api/portfolio/{item_id}')
def delete_user_portfolio(item_id: int):
    try:
        return vn_market.delete_portfolio_item(item_id)
    except Exception as e:
        raise HTTPException(500, detail=f'Lỗi xóa cổ phiếu: {e}')

@app.get('/api/portfolio/advisor')
def portfolio_advisor():
    try:
        return vn_market.get_portfolio_advisor()
    except Exception as e:
        raise HTTPException(503, detail=f'Lỗi phân tích Portfolio Advisor: {e}')

# -------------------------------------------------------------
# AI COPILOT & BRIEFING
# -------------------------------------------------------------
@app.post('/api/ai-copilot')
def ai_copilot(payload: CopilotQuery):
    try:
        return vn_market.answer_ai_copilot(payload.query, api_key=payload.api_key, provider=payload.provider)
    except Exception as e:
        raise HTTPException(500, detail=f'Lỗi xử lý AI Copilot: {e}')

@app.get('/api/ai-briefing')
def ai_briefing():
    try:
        return vn_market.get_ai_daily_briefing()
    except Exception as e:
        raise HTTPException(503, detail=f'Chưa tải được bản tin AI: {e}')

@app.get('/api/institutional-flow')
def institutional_flow():
    try:
        return vn_market.get_institutional_flow()
    except Exception as e:
        raise HTTPException(503, detail=f'Chưa tải được dòng tiền định chế: {e}')

@app.get('/api/rl/futures-strategy')
def rl_futures_strategy(refresh: bool = False):
    try:
        data = vn_market.get_history('VN30', '1Y', refresh)
        return rl_strategy.run_q_learning_vn30f(data)
    except Exception as e:
        raise HTTPException(503, detail=f'Lỗi chạy mô hình học tăng cường: {e}')

# -------------------------------------------------------------
# AI NEWS & SENTIMENT
# -------------------------------------------------------------
@app.get('/api/news/ai')
def news_ai(refresh: bool = False):
    try:
        return vn_market.get_ai_news(refresh=refresh)
    except Exception as e:
        raise HTTPException(503, detail=f'Lỗi tải tin tức AI: {e}')

@app.get('/api/news')
def news():
    try:
        items = vn_market.get_market_news()
        return {'items': items, 'status': 'ok', 'count': len(items)}
    except Exception as e:
        return {'items': [], 'status': 'error', 'message': str(e)}

# -------------------------------------------------------------
# ALERTS ENGINE
# -------------------------------------------------------------
@app.get('/api/alerts')
def get_alerts():
    try:
        alerts = vn_market.get_alerts()
        return {'alerts': alerts, 'count': len(alerts)}
    except Exception as e:
        raise HTTPException(503, detail=str(e))

@app.post('/api/alerts')
def create_alert(alert: AlertRule):
    try:
        return vn_market.create_alert(alert.symbol, alert.alert_type, alert.target_value, alert.condition, alert.note or "")
    except Exception as e:
        raise HTTPException(500, detail=str(e))

@app.delete('/api/alerts/{alert_id}')
def delete_alert(alert_id: int):
    try:
        return vn_market.delete_alert(alert_id)
    except Exception as e:
        raise HTTPException(500, detail=str(e))

@app.post('/api/alerts/check')
def check_alerts_now():
    """Evaluate all active alerts against current prices and return triggered rules."""
    try:
        triggered = vn_market.check_alerts()
        return {'status': 'ok', 'triggered_count': len(triggered), 'triggered': triggered}
    except Exception as e:
        raise HTTPException(500, detail=str(e))

# -------------------------------------------------------------
# SIGNALS HISTORY & BACKTESTING ENGINE
# -------------------------------------------------------------
@app.get('/api/track-record')
@app.get('/api/signals/history')
def track_record():
    try:
        return vn_market.get_signals_performance()
    except Exception as e:
        raise HTTPException(503, detail=f'Chưa tải được bảng hiệu suất: {e}')

@app.get('/api/backtest')
def backtest(
    strategy: str = Query('AI_MULTI_FACTOR'),
    symbol: str = Query('VNINDEX'),
    period: str = Query('2Y'),
    initial_capital: float = Query(100000000.0)
):
    try:
        return vn_market.run_backtest(strategy, symbol, period, initial_capital)
    except Exception as e:
        raise HTTPException(503, detail=f'Lỗi chạy Backtesting: {e}')

# -------------------------------------------------------------
# WATCHLIST
# -------------------------------------------------------------
@app.get('/api/watchlist')
def get_watchlist():
    try:
        items = vn_market.get_watchlist()
        return {'watchlist': items, 'count': len(items)}
    except Exception as e:
        raise HTTPException(503, detail=str(e))

@app.post('/api/watchlist/{symbol}')
def add_to_watchlist(symbol: str):
    try:
        return vn_market.add_watchlist(symbol)
    except Exception as e:
        raise HTTPException(500, detail=str(e))

@app.delete('/api/watchlist/{symbol}')
def delete_from_watchlist(symbol: str):
    try:
        return vn_market.remove_watchlist(symbol)
    except Exception as e:
        raise HTTPException(500, detail=str(e))

# -------------------------------------------------------------
# EXPORT EXCEL & MACRO
# -------------------------------------------------------------
@app.get('/api/export/excel')
def export_excel():
    try:
        recs = vn_market.stock_ranking(refresh=False, limit=30).get('stocks', [])
        hist = vn_market.get_history('VNINDEX', '6M', refresh=False)
        track = vn_market.get_signals_history()
        excel_bytes = excel_exporter.generate_vnstock_excel(recs, hist, track)
        return Response(
            content=excel_bytes,
            media_type='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
            headers={'Content-Disposition': 'attachment; filename=VNIndex_AI_Quant_Report.xlsx'}
        )
    except Exception as e:
        raise HTTPException(503, detail=f'Lỗi tạo file Excel: {e}')

@app.get('/api/macro')
def macro():
    try:
        data = vn_market.get_macro_indicators()
        return {'status': 'ok', 'items': data}
    except Exception as e:
        return {'status': 'error', 'message': str(e)}
