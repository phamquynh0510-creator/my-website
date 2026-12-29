import http.server
import urllib.request
import urllib.error
import socket

HOST = "127.0.0.1"
PORT = 8787

# tien to -> (may chu, giu tien to khi chuyen tiep?, header them)
ROUTES = {
    "/dchart/": ("https://dchart-api.vndirect.com.vn", True, {}),
    "/v4/": ("https://api-finfo.vndirect.com.vn", True, {}),
    "/ssi/": ("https://iboard-api.ssi.com.vn", False,
              {"Origin": "https://iboard.ssi.com.vn", "Referer": "https://iboard.ssi.com.vn/"}),
    "/tcbs/": ("https://apipubaws.tcbs.com.vn", False,
               {"Origin": "https://tcinvest.tcbs.com.vn", "Referer": "https://tcinvest.tcbs.com.vn/"}),
    # Vietcap (VCI): API cong khai cua bang gia, can POST cho nen xem do_POST
    "/vci/": ("https://trading.vietcap.com.vn", False,
              {"Origin": "https://trading.vietcap.com.vn", "Referer": "https://trading.vietcap.com.vn/"}),
}


class H(http.server.BaseHTTPRequestHandler):
    def cors(self):
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Headers", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")

    def do_OPTIONS(self):
        self.send_response(204)
        self.cors()
        self.end_headers()

    def do_POST(self):
        # chi cho phep POST toi /vci/ (nen bieu do gap-chart); cac nguon khac chi GET
        if not self.path.startswith("/vci/"):
            self.send_error(405, "POST chi dung cho /vci/")
            return
        n = int(self.headers.get("Content-Length") or 0)
        data = self.rfile.read(n) if n else b""
        self.relay(data)

    def do_GET(self):
        self.relay(None)

    def relay(self, data):
        route = None
        for prefix, cfg in ROUTES.items():
            if self.path.startswith(prefix):
                route = (prefix, cfg)
                break
        if not route:
            self.send_error(404, "Dung /dchart/, /v4/, /ssi/, /tcbs/ hoac /vci/")
            return
        prefix, (upstream, keep, extra) = route
        path = self.path if keep else self.path[len(prefix) - 1:]
        headers = {"User-Agent": "Mozilla/5.0", "Accept": "application/json, text/plain, */*"}
        headers.update(extra)
        if data is not None:
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(upstream + path, data=data, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=30) as response:
                body = response.read()
                code = response.status
                content_type = response.headers.get("Content-Type", "application/json")
        except urllib.error.HTTPError as e:
            body = e.read() or str(e).encode("utf-8", errors="replace")
            code = e.code
            content_type = e.headers.get("Content-Type", "text/plain; charset=utf-8")
            print(f"Upstream HTTP {e.code}: {upstream + path}")
        except Exception as e:
            print(f"Loi upstream: {type(e).__name__}: {e}")
            body = str(e).encode("utf-8", errors="replace")
            code = 502
            content_type = "text/plain; charset=utf-8"
        try:
            self.send_response(code)
            self.cors()
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except (ConnectionAbortedError, BrokenPipeError, ConnectionResetError, socket.error) as e:
            print(f"Client da dong ket noi: {e}")

    def log_message(self, fmt, *args):
        print(f"{self.address_string()} - {fmt % args}")


if __name__ == "__main__":
    server = http.server.ThreadingHTTPServer((HOST, PORT), H)
    server.daemon_threads = True
    print(f"Proxy tai http://localhost:{PORT}  (dchart, v4, ssi, tcbs, vci)")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nDa dung proxy")
        server.server_close()
