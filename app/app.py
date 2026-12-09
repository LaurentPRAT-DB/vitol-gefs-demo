#!/usr/bin/env python3
"""Minimal HTTP server — zero external deps, used to debug Databricks Apps proxy."""

import os, sys, json
from http.server import HTTPServer, BaseHTTPRequestHandler

PORT = int(os.getenv("PORT", "8050"))
ENV_DUMP = {k: v for k, v in os.environ.items()
            if not any(s in k.lower() for s in ["secret", "token", "password", "key"])}

class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        # Route all access logs to stdout (captured as [APP])
        print(f"[ACCESS] {self.address_string()} {fmt % args}", flush=True)

    def do_GET(self):
        print(f"[REQUEST] {self.command} {self.path}", flush=True)
        body = json.dumps({
            "status": "ok",
            "path": self.path,
            "port": PORT,
            "env": ENV_DUMP,
        }, indent=2).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        self.do_GET()

print(f"Starting minimal server on 0.0.0.0:{PORT}", flush=True)
print(f"Env PORT={os.getenv('PORT')}", flush=True)
HTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
