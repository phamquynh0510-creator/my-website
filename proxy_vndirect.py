
import http.server
import urllib.request
import urllib.error
import socket

HOST = "127.0.0.1"
PORT = 8787

class H(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path.startswith("/dchart/"):
            upstream = "https://dchart-api.vndirect.com.vn"
        elif self.path.startswith("/v4/"):
            upstream = "https://api-finfo.vndirect.com.vn"
        else:
            self.send_error(404, "Dung endpoint /dchart/ hoac /v4/")
            return

        url = upstream + self.path
        req = urllib.request.Request(
            url,
            headers={"User-Agent": "Mozilla/5.0"}
        )

        try:
            with urllib.request.urlopen(req, timeout=30) as response:
                body = response.read()
                code = response.status
                content_type = response.headers.get(
                    "Content-Type", "application/json"
                )
        except Exception as e:
            print(f"Loi upstream: {type(e).__name__}: {e}")
            body = str(e).encode("utf-8", errors="replace")
            code = 502
            content_type = "text/plain; charset=utf-8"

        try:
            self.send_response(code)
            self.send_header("Access-Control-Allow-Origin", "*")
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
    print(f"Proxy tai http://localhost:{PORT}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nDa dung proxy")
        server.server_close()