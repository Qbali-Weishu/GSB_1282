import http.server
import socketserver
import json
import time
import random
from urllib.parse import urlparse, parse_qs

class UpstreamHandler(http.server.BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'
    
    def log_message(self, format, *args):
        print(f"[Upstream] {args[0]}")
    
    def do_GET(self):
        self.handle_request()
    
    def do_POST(self):
        self.handle_request()
    
    def handle_request(self):
        parsed_path = urlparse(self.path)
        query_params = parse_qs(parsed_path.query)
        
        # 获取生成的记录数量，默认为 1000000（约 100MB）
        try:
            count = int(query_params.get('count', ['1000000'])[0])
        except ValueError:
            count = 1000000
        
        # 设置响应头
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.send_header('X-Upstream-Server', 'Test-Stream-Server')
        self.send_header('Connection', 'close')
        self.end_headers()
        
        # 生成并流式发送 JSON 数组
        self.wfile.write(b'[')
        
        first_item = True
        for i in range(count):
            if not first_item:
                self.wfile.write(b',')
            else:
                first_item = False
            
            # 生成一个数据行
            item = {
                'id': i + 1,
                'name': f'User_{i + 1}',
                'email': f'user{i + 1}@example.com',
                'age': random.randint(18, 70),
                'department': random.choice(['Engineering', 'Marketing', 'Sales', 'HR', 'Finance']),
                'salary': random.randint(50000, 150000),
                'join_date': f'202{random.randint(0, 5)}-{random.randint(1, 12):02d}-{random.randint(1, 28):02d}',
                'status': random.choice(['active', 'inactive', 'pending']),
                'score': round(random.uniform(0, 100), 2)
            }
            
            json_bytes = json.dumps(item, ensure_ascii=False).encode('utf-8')
            self.wfile.write(json_bytes)
            
            # 每 10000 条刷新一次缓冲区
            if (i + 1) % 10000 == 0:
                self.wfile.flush()
        
        self.wfile.write(b']')
        self.wfile.flush()

def run_upstream_server(port=8080):
    with socketserver.TCPServer(('', port), UpstreamHandler) as httpd:
        print(f"Upstream server running on port {port}")
        httpd.serve_forever()

if __name__ == '__main__':
    run_upstream_server()
