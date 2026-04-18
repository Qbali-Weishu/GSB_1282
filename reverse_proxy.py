import http.server
import socketserver
import http.client
import json
import io
from urllib.parse import urlparse

class StreamingJSONParser:
    """流式 JSON 数组解析器，用于逐个解析 JSON 数组中的对象"""
    
    def __init__(self):
        self.buffer = ''
        self.in_string = False
        self.escape_next = False
        self.depth = 0
        self.object_start = None
    
    def feed(self, data):
        """接收新数据并尝试解析对象"""
        self.buffer += data
        objects = []
        
        i = 0
        while i < len(self.buffer):
            char = self.buffer[i]
            
            if self.escape_next:
                self.escape_next = False
                i += 1
                continue
            
            if char == '\\' and self.in_string:
                self.escape_next = True
                i += 1
                continue
            
            if char == '"' and not self.escape_next:
                self.in_string = not self.in_string
                i += 1
                continue
            
            if not self.in_string:
                if char == '{' or char == '[':
                    if self.depth == 1 and char == '{':
                        self.object_start = i
                    self.depth += 1
                elif char == '}' or char == ']':
                    self.depth -= 1
                    if self.depth == 1 and char == '}' and self.object_start is not None:
                        obj_str = self.buffer[self.object_start:i+1]
                        try:
                            obj = json.loads(obj_str)
                            objects.append(obj)
                        except json.JSONDecodeError:
                            pass
                        self.object_start = None
            
            i += 1
        
        if len(objects) > 0:
            self.buffer = self.buffer[i:]
        
        return objects

class CSVStreamConverter:
    """流式 CSV 转换器，将 JSON 对象转换为 CSV 行"""
    
    def __init__(self):
        self.headers_written = False
        self.fieldnames = None
    
    def convert(self, obj):
        """将 JSON 对象转换为 CSV 行字符串"""
        lines = []
        
        if not self.headers_written:
            self.fieldnames = list(obj.keys())
            header_line = ','.join(self._escape_csv_field(name) for name in self.fieldnames)
            lines.append(header_line)
            self.headers_written = True
        
        if self.fieldnames:
            row = []
            for field in self.fieldnames:
                value = obj.get(field, '')
                row.append(self._escape_csv_field(str(value)))
            lines.append(','.join(row))
        
        return '\n'.join(lines) + '\n' if lines else ''
    
    def _escape_csv_field(self, field):
        """转义 CSV 字段"""
        if ',' in field or '"' in field or '\n' in field:
            field = field.replace('"', '""')
            return f'"{field}"'
        return field

class ProxyHandler(http.server.BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'
    
    def log_message(self, format, *args):
        print(f"[Proxy] {args[0]}")
    
    def do_GET(self):
        self.handle_request()
    
    def do_POST(self):
        self.handle_request()
    
    def handle_request(self):
        upstream_host = 'localhost'
        upstream_port = 8080
        
        # 解析请求路径
        parsed_path = urlparse(self.path)
        upstream_path = parsed_path.path
        if parsed_path.query:
            upstream_path += '?' + parsed_path.query
        
        # 读取请求体
        content_length = int(self.headers.get('Content-Length', 0))
        body = self.rfile.read(content_length) if content_length > 0 else b''
        
        try:
            # 连接到上游服务器
            conn = http.client.HTTPConnection(upstream_host, upstream_port)
            
            # 转发请求头
            headers = {}
            for key, value in self.headers.items():
                if key.lower() not in ['host', 'content-length']:
                    headers[key] = value
            if content_length > 0:
                headers['Content-Length'] = str(content_length)
            
            # 发送请求到上游
            method = self.command
            conn.request(method, upstream_path, body=body, headers=headers)
            
            # 获取上游响应
            response = conn.getresponse()
            
            # 设置响应头
            self.send_response(response.status)
            
            # 转发上游响应头并追加 X-Transform-Stream 头
            for key, value in response.getheaders():
                if key.lower() not in ['content-length', 'content-type', 'transfer-encoding']:
                    self.send_header(key, value)
            
            # 添加自定义头
            self.send_header('Content-Type', 'text/csv')
            self.send_header('X-Transform-Stream', 'json-to-csv')
            self.send_header('Connection', 'close')
            self.end_headers()
            
            # 流式处理 JSON 到 CSV 转换
            json_parser = StreamingJSONParser()
            csv_converter = CSVStreamConverter()
            
            buffer_size = 8192
            total_processed = 0
            
            while True:
                chunk = response.read(buffer_size)
                if not chunk:
                    break
                
                total_processed += len(chunk)
                
                try:
                    text = chunk.decode('utf-8')
                except UnicodeDecodeError:
                    try:
                        text = chunk.decode('latin-1')
                    except:
                        continue
                
                objects = json_parser.feed(text)
                
                for obj in objects:
                    csv_line = csv_converter.convert(obj)
                    if csv_line:
                        self.wfile.write(csv_line.encode('utf-8'))
                        self.wfile.flush()
            
            conn.close()
            
        except Exception as e:
            print(f"Error: {e}")
            import traceback
            traceback.print_exc()
            try:
                self.send_error(500, f"Internal Server Error: {str(e)}")
            except:
                pass

def run_proxy_server(port=8000):
    socketserver.TCPServer.allow_reuse_address = True
    with socketserver.TCPServer(('', port), ProxyHandler) as httpd:
        print(f"Reverse proxy running on port {port}")
        print(f"Upstream server: localhost:8080")
        httpd.serve_forever()

if __name__ == '__main__':
    run_proxy_server()
