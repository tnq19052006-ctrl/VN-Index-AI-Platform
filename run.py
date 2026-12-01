"""Local launcher for VN-Index AI."""
import os, sys, socket, threading, time, webbrowser
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / 'backend'))
os.environ.setdefault('PYTHONPATH', str(ROOT / 'backend'))

def free_port(start=8000):
    for p in range(start, start + 30):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            try:
                s.bind(('0.0.0.0', p))
                return p
            except OSError:
                pass
    return start

if __name__ == '__main__':
    import uvicorn
    port = int(os.getenv('PORT') or free_port())
    if os.getenv('OPEN_BROWSER', '1') == '1':
        threading.Thread(
            target=lambda: (time.sleep(1.2), webbrowser.open(f'http://127.0.0.1:{port}')),
            daemon=True
        ).start()
    print(f"\n🚀 Đang khởi động VN-Index AI Platform tại http://127.0.0.1:{port} ...\n")
    uvicorn.run('backend.main:app', host='0.0.0.0', port=port, reload=False)
