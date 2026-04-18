"""
HTTP 反向代理 - JSON 到 CSV 流式转换
"""

import http.server
import socketserver
import http.client
import json
import codecs
from urllib.parse import urlparse
from typing import Optional, Dict, Any, List, Tuple


# ============================================================================
# 常量配置
# ============================================================================

DEFAULT_UPSTREAM_HOST = 'localhost'
DEFAULT_UPSTREAM_PORT = 8080
DEFAULT_PROXY_PORT = 8000

# 缓冲区大小
BUFFER_SIZE = 8192  # 8KB

# 转换配置
TRANSFORM_HEADER_NAME = 'X-Transform-Stream'
TRANSFORM_HEADER_VALUE = 'json-to-csv'
CONTENT_TYPE_CSV = 'text/csv'

# 编码检测顺序（尝试解码的编码列表）
COMMON_ENCODINGS = ['utf-8', 'gbk', 'gb2312', 'gb18030', 'big5', 'shift_jis', 'euc-jp']

# 错误消息
ERROR_NETWORK = "上游服务器连接失败"
ERROR_JSON_PARSE = "JSON 解析错误"
ERROR_NESTED_OBJECT = "不支持嵌套对象/数组"
ERROR_EMPTY_ARRAY = "JSON 数组为空或格式错误"
ERROR_UPSTREAM_DISCONNECT = "上游服务器连接中断"


# ============================================================================
# 异常类
# ============================================================================

class ProxyError(Exception):
    status_code = 500
    
    def __init__(self, message: str, details: Optional[str] = None):
        self.message = message
        self.details = details


class NetworkError(ProxyError):
    status_code = 502


class JSONParseError(ProxyError):
    status_code = 400
    
    def __init__(self, message: str, position: int, line: int, column: int):
        self.message = message
        self.position = position
        self.line = line
        self.column = column
        self.details = f"位置 {position} (行 {line}, 列 {column})"


class DataFormatError(ProxyError):
    status_code = 400


# ============================================================================
# CSV 布尔值格式配置
# ============================================================================

class CSVBooleanFormat:
    """CSV 布尔值格式配置"""
    TRUE_LOWER = 'true'
    FALSE_LOWER = 'false'
    TRUE_UPPER = 'True'
    FALSE_UPPER = 'False'
    TRUE_INT = '1'
    FALSE_INT = '0'


# ============================================================================
# JSON 流式解析器
# ============================================================================

class StreamingJSONArrayParser:
    """
    流式 JSON 数组解析器
    
    使用标准库 json.JSONDecoder.raw_decode 进行增量解析。
    无硬性缓冲区大小限制，按对象流式处理。
    """
    
    def __init__(self):
        self._buffer = ''
        self._decoder = json.JSONDecoder()
        self._state = 'expecting_array_start'
        self._total_parsed = 0
        self._object_count = 0
    
    def _get_line_column(self, position: int) -> Tuple[int, int]:
        text_upto = self._buffer[:position]
        lines = text_upto.split('\n')
        return len(lines), len(lines[-1]) + 1
    
    def _skip_whitespace(self, start: int) -> int:
        i = start
        buf_len = len(self._buffer)
        while i < buf_len:
            char = self._buffer[i]
            if char not in ' \t\n\r':
                break
            i += 1
        return i
    
    def feed(self, data: str) -> List[Any]:
        self._buffer += data
        parsed_objects = []
        
        while True:
            if self._state == 'expecting_array_start':
                pos = self._skip_whitespace(0)
                if pos >= len(self._buffer):
                    break
                
                if self._buffer[pos] != '[':
                    line, col = self._get_line_column(pos)
                    raise JSONParseError(
                        f"期望 '[' 但找到 '{self._buffer[pos]}'",
                        self._total_parsed + pos, line, col
                    )
                
                self._total_parsed += pos + 1
                self._buffer = self._buffer[pos + 1:]
                self._state = 'expecting_object_or_end'
            
            elif self._state == 'expecting_object_or_end':
                pos = self._skip_whitespace(0)
                if pos >= len(self._buffer):
                    break
                
                char = self._buffer[pos]
                
                if char == ']':
                    self._total_parsed += pos + 1
                    self._buffer = self._buffer[pos + 1:]
                    self._state = 'done'
                    break
                
                elif char == '{':
                    try:
                        obj, consumed = self._decoder.raw_decode(self._buffer[pos:])
                        
                        if not isinstance(obj, dict):
                            line, col = self._get_line_column(pos)
                            raise JSONParseError(
                                f"期望对象但找到 {type(obj).__name__}",
                                self._total_parsed + pos, line, col
                            )
                        
                        parsed_objects.append(obj)
                        self._object_count += 1
                        
                        total_consumed = pos + consumed
                        self._total_parsed += total_consumed
                        self._buffer = self._buffer[total_consumed:]
                        self._state = 'expecting_comma_or_end'
                        
                    except json.JSONDecodeError as e:
                        error_pos_in_buf = pos + e.pos
                        remaining_after = len(self._buffer) - error_pos_in_buf
                        error_msg = str(e)
                        
                        # 判断是否是数据不完整
                        is_incomplete = False
                        
                        if 'Unterminated string' in error_msg:
                            # 未终止的字符串，判断是否是数据不完整
                            # 注意：对于这种错误，错误位置是字符串开始的位置
                            # 字符串内部的字符不应该被视为"有效数据"
                            # 所以不需要检查 has_valid_after
                            buf_len = len(self._buffer)
                            # 条件：
                            # 1. buffer 长度 < 100 字节（很小，很可能是数据不完整）
                            # 2. 或者错误位置在 buffer 最后 20 个字节内
                            is_incomplete = (buf_len < 100 or error_pos_in_buf > buf_len - 20)
                        else:
                            # 检查错误位置后是否有有效数据
                            has_valid_after = False
                            if remaining_after > 0:
                                for i in range(error_pos_in_buf, len(self._buffer)):
                                    if self._buffer[i] not in ' \t\n\r':
                                        has_valid_after = True
                                        break
                            
                            is_likely_incomplete = (
                                'Expecting value' in error_msg or
                                'Expecting property name' in error_msg or
                                'Expecting \',\' delimiter' in error_msg
                            )
                            
                            is_incomplete = (
                                is_likely_incomplete and 
                                remaining_after < 50 and 
                                not has_valid_after
                            )
                        
                        if is_incomplete:
                            break
                        else:
                            line, col = self._get_line_column(error_pos_in_buf)
                            raise JSONParseError(
                                error_msg,
                                self._total_parsed + error_pos_in_buf, line, col
                            ) from e
                
                else:
                    line, col = self._get_line_column(pos)
                    raise JSONParseError(
                        f"期望 '{{' 或 ']' 但找到 '{char}'",
                        self._total_parsed + pos, line, col
                    )
            
            elif self._state == 'expecting_comma_or_end':
                pos = self._skip_whitespace(0)
                if pos >= len(self._buffer):
                    break
                
                char = self._buffer[pos]
                
                if char == ',':
                    self._total_parsed += pos + 1
                    self._buffer = self._buffer[pos + 1:]
                    self._state = 'expecting_object_or_end'
                
                elif char == ']':
                    self._total_parsed += pos + 1
                    self._buffer = self._buffer[pos + 1:]
                    self._state = 'done'
                    break
                
                else:
                    line, col = self._get_line_column(pos)
                    raise JSONParseError(
                        f"期望 ',' 或 ']' 但找到 '{char}'",
                        self._total_parsed + pos, line, col
                    )
            
            elif self._state == 'done':
                break
        
        return parsed_objects
    
    def is_done(self) -> bool:
        return self._state == 'done'
    
    def get_object_count(self) -> int:
        return self._object_count
    
    def finalize(self):
        """标记解析完成，检查是否有未完成的解析"""
        if self._state == 'done':
            return
        
        # 检查解析状态
        if self._state == 'expecting_array_start':
            raise JSONParseError("JSON 格式错误：期望数组开始符 '['", self._total_parsed, 1, 1)
        elif self._state == 'expecting_object_or_end':
            raise JSONParseError("JSON 数据不完整：数组未正确关闭", self._total_parsed, 1, 1)
        elif self._state == 'expecting_comma_or_end':
            raise JSONParseError("JSON 格式错误：期望逗号或数组结束符", self._total_parsed, 1, 1)


# ============================================================================
# CSV 流式转换器
# ============================================================================

class CSVStreamConverter:
    """
    流式 CSV 转换器
    
    特性：
    - 固定字段顺序
    - RFC 4180 转义规则
    - 可配置布尔值格式
    - 嵌套对象检测
    """
    
    def __init__(
        self,
        flatten_nested: bool = False,
        bool_format: Tuple[str, str] = (CSVBooleanFormat.TRUE_LOWER, CSVBooleanFormat.FALSE_LOWER)
    ):
        self._fieldnames: Optional[List[str]] = None
        self._headers_written = False
        self._flatten_nested = flatten_nested
        self._row_count = 0
        self._bool_true, self._bool_false = bool_format
    
    def _needs_escape(self, value: str) -> bool:
        """检查是否需要转义（内联检查，避免正则开销）"""
        for char in value:
            if char in (',', '"', '\n', '\r'):
                return True
        return False
    
    def _flatten_object(self, obj: Dict[str, Any], prefix: str = '') -> Dict[str, Any]:
        """展开嵌套对象"""
        result = {}
        
        for key, value in obj.items():
            full_key = f"{prefix}.{key}" if prefix else key
            
            if isinstance(value, dict):
                nested = self._flatten_object(value, full_key)
                result.update(nested)
            elif isinstance(value, list):
                if self._flatten_nested:
                    for i, item in enumerate(value):
                        if isinstance(item, dict):
                            nested = self._flatten_object(item, f"{full_key}.{i}")
                            result.update(nested)
                        else:
                            result[f"{full_key}.{i}"] = item
                else:
                    raise DataFormatError(f"字段 '{full_key}' 是数组类型，不支持嵌套数组")
            else:
                result[full_key] = value
        
        return result
    
    def _validate_and_prepare(self, obj: Dict[str, Any]) -> Dict[str, Any]:
        """验证对象并准备转换"""
        for key, value in obj.items():
            if isinstance(value, (dict, list)):
                if self._flatten_nested:
                    return self._flatten_object(obj)
                else:
                    raise DataFormatError(
                        f"字段 '{key}' 是 {type(value).__name__} 类型，不支持嵌套对象/数组"
                    )
        return obj
    
    def _escape_field(self, value: str) -> str:
        """RFC 4180 转义"""
        if not self._needs_escape(value):
            return value
        
        escaped = value.replace('"', '""')
        return f'"{escaped}"'
    
    def _value_to_string(self, value: Any) -> str:
        """值转换为字符串"""
        if value is None:
            return ''
        elif isinstance(value, bool):
            return self._bool_true if value else self._bool_false
        elif isinstance(value, (int, float)):
            return str(value)
        elif isinstance(value, str):
            return value
        else:
            return str(value)
    
    def convert(self, obj: Dict[str, Any]) -> str:
        """将 JSON 对象转换为 CSV 行"""
        prepared_obj = self._validate_and_prepare(obj)
        lines = []
        
        if not self._headers_written:
            self._fieldnames = list(prepared_obj.keys())
            
            header_fields = [
                self._escape_field(self._value_to_string(name))
                for name in self._fieldnames
            ]
            header_line = ','.join(header_fields)
            lines.append(header_line)
            self._headers_written = True
        
        if self._fieldnames:
            data_fields = []
            for field in self._fieldnames:
                value = prepared_obj.get(field)
                str_value = self._value_to_string(value)
                escaped = self._escape_field(str_value)
                data_fields.append(escaped)
            
            data_line = ','.join(data_fields)
            lines.append(data_line)
            self._row_count += 1
        
        return '\n'.join(lines) + '\n' if lines else ''
    
    def get_row_count(self) -> int:
        return self._row_count
    
    def get_fieldnames(self) -> Optional[List[str]]:
        return self._fieldnames


# ============================================================================
# 编码检测与解码
# ============================================================================

def decode_bytes(data: bytes) -> str:
    """
    尝试使用常见编码解码字节数据
    
    按顺序尝试：UTF-8, GBK, GB2312, GB18030, BIG5, Shift_JIS, EUC-JP
    如果都失败，使用 latin-1 作为最后手段
    """
    for encoding in COMMON_ENCODINGS:
        try:
            return data.decode(encoding)
        except (UnicodeDecodeError, LookupError):
            continue
    
    # 最后尝试 latin-1（永远不会失败，但可能乱码）
    return data.decode('latin-1')


def decode_bytes_with_buffer(data: bytes, final: bool = False) -> Tuple[str, bytes]:
    """
    增量解码字节数据，处理不完整的多字节字符
    
    Args:
        data: 要解码的字节数据
        final: 是否是最后一次解码（如果是，会强制解码剩余数据）
        
    Returns:
        (已解码的文本, 剩余的不完整字节)
    """
    if not data:
        return '', b''
    
    # 按顺序尝试每种编码
    for encoding in COMMON_ENCODINGS:
        try:
            # 尝试增量解码
            decoder = codecs.getincrementaldecoder(encoding)(errors='strict')
            result = ''
            remaining = b''
            
            # 尝试完整解码
            if final:
                # 最后一次解码，强制解码所有数据
                result = decoder.decode(data, final=True)
                remaining = b''
            else:
                # 非最后一次解码，处理不完整字符
                try:
                    result = decoder.decode(data, final=False)
                    remaining = b''
                except UnicodeDecodeError as e:
                    # 如果解码失败，尝试解码到错误位置之前
                    if e.start > 0:
                        try:
                            result = decoder.decode(data[:e.start], final=True)
                            remaining = data[e.start:]
                        except:
                            # 如果还是失败，回退到检查不完整的多字节字符
                            result = ''
                            remaining = data
                    else:
                        result = ''
                        remaining = data
            
            return result, remaining
            
        except (UnicodeDecodeError, LookupError, Exception):
            # 尝试下一种编码
            continue
    
    # 所有编码都失败，使用 latin-1 作为最后手段
    try:
        return data.decode('latin-1'), b''
    except:
        # 极端情况，返回空和原始数据
        return '', data


# ============================================================================
# HTTP 反向代理处理器
# ============================================================================

class ReverseProxyHandler(http.server.BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'
    
    def log_message(self, format, *args):
        print(f"[Proxy] {self.client_address[0]} - {args[0]}")
    
    # HTTP 方法
    def do_GET(self):
        self._handle_request()
    
    def do_POST(self):
        self._handle_request()
    
    def do_PUT(self):
        self._handle_request()
    
    def do_DELETE(self):
        self._handle_request()
    
    def do_HEAD(self):
        self._handle_request()
    
    def do_OPTIONS(self):
        self._handle_request()
    
    def do_PATCH(self):
        self._handle_request()
    
    # 核心处理逻辑
    def _handle_request(self):
        upstream_host = DEFAULT_UPSTREAM_HOST
        upstream_port = DEFAULT_UPSTREAM_PORT
        
        try:
            parsed_path = urlparse(self.path)
            upstream_path = parsed_path.path
            if parsed_path.query:
                upstream_path += '?' + parsed_path.query
            
            # 流式转发请求
            try:
                upstream_response = self._stream_forward_to_upstream(
                    upstream_host, upstream_port, upstream_path
                )
            except (http.client.HTTPException, OSError, ConnectionRefusedError) as e:
                raise NetworkError(ERROR_NETWORK, str(e)) from e
            
            self._process_upstream_response(upstream_response)
            
        except ProxyError as e:
            self._send_error_response(e.status_code, e.message, e.details)
        except Exception as e:
            import traceback
            traceback.print_exc()
            self._send_error_response(500, "内部服务器错误", str(e))
    
    def _stream_forward_to_upstream(
        self,
        host: str,
        port: int,
        path: str
    ) -> http.client.HTTPResponse:
        """
        流式转发请求到上游服务器
        
        策略：
        1. 有 Content-Length：按块读发，保留 Content-Length
        2. 有 Transfer-Encoding: chunked：用 chunked 转发
        3. 其他情况：读取整个 body
        """
        conn = http.client.HTTPConnection(host, port)
        
        # 准备请求头
        headers = {}
        content_length = 0
        has_content_length = False
        is_chunked = False
        
        for key, value in self.headers.items():
            key_lower = key.lower()
            
            if key_lower == 'content-length':
                try:
                    content_length = int(value)
                    has_content_length = content_length > 0
                except ValueError:
                    pass
                continue  # 稍后处理
            
            if key_lower == 'transfer-encoding':
                if 'chunked' in value.lower():
                    is_chunked = True
                continue  # 稍后处理
            
            if key_lower in ['host', 'connection']:
                continue
            
            headers[key] = value
        
        # 处理请求体
        body = None
        
        # 情况 1：有 Content-Length，按块流式转发
        if has_content_length and self.command in ('POST', 'PUT', 'PATCH'):
            # 保留 Content-Length，按块读发
            headers['Content-Length'] = str(content_length)
            
            # 发送请求头
            conn.putrequest(self.command, path, skip_host=True, skip_accept_encoding=True)
            for key, value in headers.items():
                conn.putheader(key, value)
            conn.endheaders()
            
            # 流式发送请求体（按块读发，不转 chunked）
            remaining = content_length
            while remaining > 0:
                chunk_size = min(BUFFER_SIZE, remaining)
                chunk = self.rfile.read(chunk_size)
                if not chunk:
                    break
                
                # 直接发送，不转 chunked 格式
                conn.send(chunk)
                
                remaining -= len(chunk)
            
            return conn.getresponse()
        
        # 情况 2：客户端是 chunked 编码
        elif is_chunked and self.command in ('POST', 'PUT', 'PATCH'):
            # 用 chunked 转发
            headers['Transfer-Encoding'] = 'chunked'
            
            # 发送请求头
            conn.putrequest(self.command, path, skip_host=True, skip_accept_encoding=True)
            for key, value in headers.items():
                conn.putheader(key, value)
            conn.endheaders()
            
            # 读取并转发 chunked 编码的请求体
            # 注意：BaseHTTPRequestHandler 会自动解码 chunked，所以我们需要按流读取
            # 这里简化处理：读取直到 EOF，用 chunked 转发
            while True:
                chunk = self.rfile.read(BUFFER_SIZE)
                if not chunk:
                    break
                
                # 发送 chunked 格式
                conn.send(f"{len(chunk):X}\r\n".encode('ascii'))
                conn.send(chunk)
                conn.send(b"\r\n")
            
            # 发送结束标记
            conn.send(b"0\r\n\r\n")
            
            return conn.getresponse()
        
        # 情况 3：其他情况
        else:
            # 有 Content-Length 但不是 POST/PUT/PATCH，或者没有请求体
            if has_content_length:
                headers['Content-Length'] = str(content_length)
                # 读取请求体
                body = self.rfile.read(content_length)
            
            conn.request(
                method=self.command,
                url=path,
                body=body,
                headers=headers
            )
            
            return conn.getresponse()
    
    def _process_upstream_response(self, response: http.client.HTTPResponse):
        """处理上游响应"""
        if response.status >= 400:
            self._forward_error_response(response)
            return
        
        self.send_response(200)
        
        # 转发响应头（过滤掉会与 send_response 冲突的头）
        for key, value in response.getheaders():
            key_lower = key.lower()
            # 过滤掉：
            # - content-type, content-length, transfer-encoding: 我们自己设置
            # - connection: 我们自己设置
            # - server, date: send_response 会自动设置，避免冲突
            if key_lower in [
                'content-type',
                'content-length',
                'transfer-encoding',
                'connection',
                'server',
                'date'
            ]:
                continue
            self.send_header(key, value)
        
        # 添加转换头
        self.send_header('Content-Type', CONTENT_TYPE_CSV)
        self.send_header(TRANSFORM_HEADER_NAME, TRANSFORM_HEADER_VALUE)
        self.send_header('Connection', 'close')
        self.end_headers()
        
        # 流式转换
        try:
            self._streaming_transform(response)
        except JSONParseError as e:
            raise DataFormatError(f"{ERROR_JSON_PARSE}: {e.message}", e.details) from e
    
    def _streaming_transform(self, response: http.client.HTTPResponse):
        """流式转换 JSON 到 CSV"""
        json_parser = StreamingJSONArrayParser()
        csv_converter = CSVStreamConverter(flatten_nested=False)
        
        total_received = 0
        bytes_buffer = b''  # 用于处理不完整的 UTF-8 多字节字符
        
        while True:
            try:
                chunk = response.read(BUFFER_SIZE)
            except (http.client.IncompleteRead, ConnectionError) as e:
                # 上游断连，返回 502
                raise NetworkError(ERROR_UPSTREAM_DISCONNECT, str(e)) from e
            
            if not chunk:
                break
            
            total_received += len(chunk)
            
            # 将新数据追加到 bytes 缓冲区
            bytes_buffer += chunk
            
            # 尝试解码
            text, bytes_buffer = decode_bytes_with_buffer(bytes_buffer)
            
            if text:
                # 增量解析
                try:
                    objects = json_parser.feed(text)
                except JSONParseError as e:
                    raise DataFormatError(f"{ERROR_JSON_PARSE}: {e.message}", e.details) from e
                
                # 转换并发送
                for obj in objects:
                    csv_line = csv_converter.convert(obj)
                    if csv_line:
                        self.wfile.write(csv_line.encode('utf-8'))
                        self.wfile.flush()
        
        # 处理剩余的 bytes 缓冲区（尝试解码剩余数据）
        if bytes_buffer:
            text, _ = decode_bytes_with_buffer(bytes_buffer, final=True)
            if text:
                try:
                    objects = json_parser.feed(text)
                except JSONParseError as e:
                    raise DataFormatError(f"{ERROR_JSON_PARSE}: {e.message}", e.details) from e
                
                for obj in objects:
                    csv_line = csv_converter.convert(obj)
                    if csv_line:
                        self.wfile.write(csv_line.encode('utf-8'))
                        self.wfile.flush()
        
        # 检查解析完成状态
        if total_received > 0:
            try:
                json_parser.finalize()
            except JSONParseError as e:
                raise DataFormatError(f"{ERROR_JSON_PARSE}: {e.message}", e.details) from e
            
            if json_parser.get_object_count() == 0:
                raise DataFormatError(
                    ERROR_EMPTY_ARRAY,
                    "未解析到任何 JSON 对象，可能是空数组或格式错误"
                )
    
    def _forward_error_response(self, response: http.client.HTTPResponse):
        """转发上游错误响应"""
        self.send_response(response.status)
        
        for key, value in response.getheaders():
            self.send_header(key, value)
        self.send_header('Connection', 'close')
        self.end_headers()
        
        while True:
            try:
                chunk = response.read(BUFFER_SIZE)
            except (http.client.IncompleteRead, ConnectionError):
                break
            
            if not chunk:
                break
            self.wfile.write(chunk)
            self.wfile.flush()
    
    def _send_error_response(
        self,
        status_code: int,
        message: str,
        details: Optional[str] = None
    ):
        """发送错误响应"""
        try:
            error_info = {
                'error': message,
                'status': status_code,
            }
            if details:
                error_info['details'] = details
            
            error_body = json.dumps(error_info, ensure_ascii=False, indent=2)
            error_bytes = error_body.encode('utf-8')
            
            self.send_response(status_code)
            self.send_header('Content-Type', 'application/json; charset=utf-8')
            self.send_header('Content-Length', str(len(error_bytes)))
            self.send_header('Connection', 'close')
            self.end_headers()
            
            self.wfile.write(error_bytes)
            self.wfile.flush()
            
        except Exception:
            import traceback
            traceback.print_exc()


# ============================================================================
# 服务器运行函数
# ============================================================================

def run_proxy_server(
    port: int = DEFAULT_PROXY_PORT,
    upstream_host: str = DEFAULT_UPSTREAM_HOST,
    upstream_port: int = DEFAULT_UPSTREAM_PORT
):
    """运行反向代理服务器"""
    socketserver.TCPServer.allow_reuse_address = True
    
    global DEFAULT_UPSTREAM_HOST, DEFAULT_UPSTREAM_PORT
    DEFAULT_UPSTREAM_HOST = upstream_host
    DEFAULT_UPSTREAM_PORT = upstream_port
    
    with socketserver.TCPServer(('', port), ReverseProxyHandler) as httpd:
        print("=" * 60)
        print("HTTP 反向代理 - JSON 到 CSV 流式转换")
        print("=" * 60)
        print(f"代理: http://localhost:{port}")
        print(f"上游: http://{upstream_host}:{upstream_port}")
        print("=" * 60)
        print("按 Ctrl+C 停止")
        print()
        
        try:
            httpd.serve_forever()
        except KeyboardInterrupt:
            print("\n服务器已停止")


# ============================================================================
# 主程序入口
# ============================================================================

if __name__ == '__main__':
    import sys
    
    port = DEFAULT_PROXY_PORT
    upstream_host = DEFAULT_UPSTREAM_HOST
    upstream_port = DEFAULT_UPSTREAM_PORT
    
    if len(sys.argv) > 1:
        try:
            port = int(sys.argv[1])
        except ValueError:
            print(f"警告: 无效端口 '{sys.argv[1]}'")
    
    if len(sys.argv) > 2:
        upstream = sys.argv[2]
        if ':' in upstream:
            upstream_host, upstream_port_str = upstream.rsplit(':', 1)
            try:
                upstream_port = int(upstream_port_str)
            except ValueError:
                print(f"警告: 无效上游端口 '{upstream_port_str}'")
        else:
            upstream_host = upstream
    
    run_proxy_server(port, upstream_host, upstream_port)
