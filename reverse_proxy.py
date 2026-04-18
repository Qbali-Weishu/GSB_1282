"""
HTTP 反向代理 - JSON 到 CSV 流式转换
========================================

功能特性：
- 使用 Python 标准库实现（无外部依赖）
- 实时流式转换 JSON 数组为 CSV
- 内存占用极低（不积压整个文件）
- 转发所有响应头并追加 X-Transform-Stream
- 完善的错误处理和异常报告

作者：GSB 1282 项目
"""

import http.server
import socketserver
import http.client
import json
import re
from urllib.parse import urlparse
from typing import Optional, Dict, Any, List, Tuple


# ============================================================================
# 常量配置
# ============================================================================

# 网络配置
DEFAULT_UPSTREAM_HOST = 'localhost'
DEFAULT_UPSTREAM_PORT = 8080
DEFAULT_PROXY_PORT = 8000

# 缓冲区大小
BUFFER_SIZE = 8192  # 8KB 网络读取缓冲区
MAX_BUFFER_SIZE = 1024 * 1024  # 1MB 最大解析缓冲区（防止内存泄漏）

# 转换配置
TRANSFORM_HEADER_NAME = 'X-Transform-Stream'
TRANSFORM_HEADER_VALUE = 'json-to-csv'
CONTENT_TYPE_CSV = 'text/csv'

# 错误消息
ERROR_NETWORK = "无法连接到上游服务器"
ERROR_JSON_PARSE = "JSON 解析错误"
ERROR_NESTED_OBJECT = "不支持嵌套对象/数组"
ERROR_EMPTY_ARRAY = "JSON 数组为空或格式错误"


# ============================================================================
# 异常类定义
# ============================================================================

class ProxyError(Exception):
    """代理基础异常类"""
    status_code = 500
    
    def __init__(self, message: str, details: Optional[str] = None):
        super().__init__(message)
        self.message = message
        self.details = details


class NetworkError(ProxyError):
    """网络异常 - 返回 502"""
    status_code = 502


class JSONParseError(ProxyError):
    """JSON 解析异常 - 返回 400"""
    status_code = 400
    
    def __init__(self, message: str, position: int, line: int, column: int):
        super().__init__(message)
        self.position = position
        self.line = line
        self.column = column
    
    def get_details(self) -> str:
        return f"位置 {self.position} (行 {self.line}, 列 {self.column})"


class DataFormatError(ProxyError):
    """数据格式异常 - 返回 400"""
    status_code = 400


# ============================================================================
# JSON 流式解析器
# ============================================================================

class StreamingJSONArrayParser:
    """
    流式 JSON 数组解析器
    
    使用标准库 json.JSONDecoder.raw_decode 进行增量解析。
    专门用于解析 JSON 数组 [obj1, obj2, ..., objN] 格式。
    
    特性：
    - 增量解析，不加载整个文档到内存
    - 处理 Unicode 转义、字符串内的特殊字符
    - 提供精确的错误位置信息
    """
    
    def __init__(self):
        self._buffer = ''
        self._buffer_length = 0
        self._decoder = json.JSONDecoder()
        self._state = 'expecting_array_start'  # 状态机状态
        self._total_parsed = 0  # 已解析的总字符数（用于错误定位）
        self._object_count = 0  # 已解析的对象数量
    
    def _get_line_column(self, position: int) -> Tuple[int, int]:
        """根据位置计算行号和列号"""
        text_upto = self._buffer[:position]
        lines = text_upto.split('\n')
        line = len(lines)
        column = len(lines[-1]) + 1  # 列从 1 开始
        return line, column
    
    def _skip_whitespace(self, start: int) -> int:
        """跳过空白字符，返回新的位置"""
        i = start
        while i < self._buffer_length:
            char = self._buffer[i]
            if char not in ' \t\n\r':
                break
            i += 1
        return i
    
    def feed(self, data: str) -> List[Any]:
        """
        接收新数据并尝试解析 JSON 对象
        
        Args:
            data: 新的文本数据块
            
        Returns:
            解析出的 JSON 对象列表
            
        Raises:
            JSONParseError: 解析错误时抛出，包含位置信息
        """
        self._buffer += data
        self._buffer_length = len(self._buffer)
        
        parsed_objects = []
        
        while True:
            if self._state == 'expecting_array_start':
                # 状态：期望数组开始符 '['
                pos = self._skip_whitespace(0)
                if pos >= self._buffer_length:
                    break  # 数据不足，等待更多
                
                if self._buffer[pos] != '[':
                    line, col = self._get_line_column(pos)
                    raise JSONParseError(
                        f"期望 '[' 但找到 '{self._buffer[pos]}'",
                        self._total_parsed + pos, line, col
                    )
                
                # 消耗掉 '['
                self._total_parsed += pos + 1
                self._buffer = self._buffer[pos + 1:]
                self._buffer_length = len(self._buffer)
                self._state = 'expecting_object_or_end'
            
            elif self._state == 'expecting_object_or_end':
                # 状态：期望对象或数组结束符 ']'
                pos = self._skip_whitespace(0)
                if pos >= self._buffer_length:
                    break  # 数据不足，等待更多
                
                char = self._buffer[pos]
                
                if char == ']':
                    # 数组结束
                    self._total_parsed += pos + 1
                    self._buffer = self._buffer[pos + 1:]
                    self._buffer_length = len(self._buffer)
                    self._state = 'done'
                    break
                
                elif char == '{':
                    # 尝试解析对象
                    try:
                        # 使用 raw_decode 从位置 pos 开始解析
                        obj, consumed = self._decoder.raw_decode(self._buffer[pos:])
                        
                        # 验证是对象类型
                        if not isinstance(obj, dict):
                            line, col = self._get_line_column(pos)
                            raise JSONParseError(
                                f"期望对象但找到 {type(obj).__name__}",
                                self._total_parsed + pos, line, col
                            )
                        
                        parsed_objects.append(obj)
                        self._object_count += 1
                        
                        # 更新缓冲区和状态
                        total_consumed = pos + consumed
                        self._total_parsed += total_consumed
                        self._buffer = self._buffer[total_consumed:]
                        self._buffer_length = len(self._buffer)
                        self._state = 'expecting_comma_or_end'
                        
                    except json.JSONDecodeError as e:
                        # 检查是否是数据不完整导致的错误
                        error_pos_in_buffer = pos + e.pos
                        remaining_after_error = self._buffer_length - error_pos_in_buffer
                        
                        error_msg = str(e)
                        
                        # 对于不同类型的错误，采用不同的判断策略
                        
                        # 策略 1：未终止的字符串 (Unterminated string)
                        # 这种错误的位置是字符串开始的位置，不是结束的位置
                        # 如果缓冲区剩余空间不大，很可能是数据不完整
                        if 'Unterminated string' in error_msg:
                            # 对于未终止的字符串，如果缓冲区长度 < 100，
                            # 或者错误位置在缓冲区后半部分，认为是数据不完整
                            is_incomplete_data = (
                                self._buffer_length < 100 or
                                error_pos_in_buffer > self._buffer_length * 0.5
                            )
                            if is_incomplete_data:
                                break
                        
                        # 策略 2：其他可能是数据不完整的错误
                        # 检查错误位置后是否有有效数据
                        has_valid_data_after = False
                        if remaining_after_error > 0:
                            # 检查错误位置后是否有非空白字符
                            for i in range(error_pos_in_buffer, self._buffer_length):
                                char = self._buffer[i]
                                if char not in ' \t\n\r':
                                    has_valid_data_after = True
                                    break
                        
                        is_likely_incomplete = (
                            'Expecting value' in error_msg or
                            'Expecting property name' in error_msg or
                            'Expecting \',\' delimiter' in error_msg or
                            'Expecting \':\' delimiter' in error_msg or
                            'Expecting object' in error_msg
                        )
                        
                        is_incomplete_data = (
                            is_likely_incomplete and
                            remaining_after_error < 30 and
                            not has_valid_data_after
                        )
                        
                        if is_incomplete_data:
                            # 数据不完整，等待更多数据
                            break
                        else:
                            # 明确的语法错误，抛出异常
                            error_pos = pos + e.pos
                            line, col = self._get_line_column(error_pos)
                            raise JSONParseError(
                                str(e),
                                self._total_parsed + error_pos, line, col
                            ) from e
                
                else:
                    # 无效字符
                    line, col = self._get_line_column(pos)
                    raise JSONParseError(
                        f"期望 '{{' 或 ']' 但找到 '{char}'",
                        self._total_parsed + pos, line, col
                    )
            
            elif self._state == 'expecting_comma_or_end':
                # 状态：期望逗号或数组结束符
                pos = self._skip_whitespace(0)
                if pos >= self._buffer_length:
                    break  # 数据不足，等待更多
                
                char = self._buffer[pos]
                
                if char == ',':
                    # 逗号，继续解析下一个对象
                    self._total_parsed += pos + 1
                    self._buffer = self._buffer[pos + 1:]
                    self._buffer_length = len(self._buffer)
                    self._state = 'expecting_object_or_end'
                
                elif char == ']':
                    # 数组结束
                    self._total_parsed += pos + 1
                    self._buffer = self._buffer[pos + 1:]
                    self._buffer_length = len(self._buffer)
                    self._state = 'done'
                    break
                
                else:
                    # 无效字符
                    line, col = self._get_line_column(pos)
                    raise JSONParseError(
                        f"期望 ',' 或 ']' 但找到 '{char}'",
                        self._total_parsed + pos, line, col
                    )
            
            elif self._state == 'done':
                # 解析完成，跳过剩余空白
                pos = self._skip_whitespace(0)
                if pos < self._buffer_length:
                    # 数组结束后还有数据，警告但不报错
                    pass
                break
        
        # 防止缓冲区无限增长
        if self._buffer_length > MAX_BUFFER_SIZE and self._state != 'done':
            # 尝试压缩缓冲区（移除已解析的部分）
            # 实际上我们的状态机应该不会出现这种情况
            # 但作为防护，我们抛出错误
            line, col = self._get_line_column(0)
            raise JSONParseError(
                "解析缓冲区溢出，可能是无效的 JSON 格式",
                self._total_parsed, line, col
            )
        
        return parsed_objects
    
    def is_done(self) -> bool:
        """检查解析是否完成"""
        return self._state == 'done'
    
    def get_object_count(self) -> int:
        """获取已解析的对象数量"""
        return self._object_count
    
    def finalize(self):
        """
        标记解析完成，检查是否有未完成的解析
        
        在所有数据接收完毕后调用此方法。
        如果解析未完成（数据不完整或格式错误），则抛出异常。
        
        Raises:
            JSONParseError: 如果解析未完成
        """
        if self._state == 'done':
            return
        
        # 尝试最后一次解析（可能有完整的对象在缓冲区中）
        if self._state == 'expecting_object_or_end' and self._buffer_length > 0:
            try:
                # 检查是否有完整的对象
                pos = self._skip_whitespace(0)
                if pos < self._buffer_length and self._buffer[pos] == '{':
                    # 尝试解析
                    obj, consumed = self._decoder.raw_decode(self._buffer[pos:])
                    # 如果成功解析了一个完整的对象
                    # 但我们已经在流式处理中，这不应该发生
                    # 因为 feed() 应该已经处理了
                    pass
            except json.JSONDecodeError:
                # 解析失败，继续检查状态
                pass
        
        # 检查解析状态
        if self._state == 'expecting_array_start':
            raise JSONParseError(
                "JSON 格式错误：期望数组开始符 '['",
                self._total_parsed, 1, 1
            )
        elif self._state == 'expecting_object_or_end':
            if self._buffer_length > 0:
                # 有剩余数据但解析未完成
                raise JSONParseError(
                    "JSON 数据不完整或格式错误",
                    self._total_parsed, 1, 1
                )
            else:
                # 缓冲区为空但状态不是 done
                raise JSONParseError(
                    "JSON 数据不完整：数组未正确关闭",
                    self._total_parsed, 1, 1
                )
        elif self._state == 'expecting_comma_or_end':
            raise JSONParseError(
                "JSON 格式错误：期望逗号或数组结束符",
                self._total_parsed, 1, 1
            )


# ============================================================================
# CSV 流式转换器
# ============================================================================

class CSVStreamConverter:
    """
    流式 CSV 转换器
    
    特性：
    - 固定字段顺序（基于第一个对象的键）
    - 完整实现 RFC 4180 转义规则
    - 嵌套对象/数组检测和处理
    - 增量转换，不保留历史数据
    """
    
    # RFC 4180 中需要转义的字符模式
    _NEEDS_ESCAPE_PATTERN = re.compile(r'[,"\n\r]')
    
    def __init__(self, flatten_nested: bool = False):
        """
        初始化 CSV 转换器
        
        Args:
            flatten_nested: 是否展开嵌套对象为扁平字段（如 "address.city"）
                           为 False 时遇到嵌套对象会抛出 DataFormatError
        """
        self._fieldnames: Optional[List[str]] = None
        self._headers_written = False
        self._flatten_nested = flatten_nested
        self._row_count = 0
    
    def _flatten_object(self, obj: Dict[str, Any], prefix: str = '') -> Dict[str, Any]:
        """
        展开嵌套对象为扁平字典
        
        例如：
        {'a': {'b': 1, 'c': 2}} -> {'a.b': 1, 'a.c': 2}
        """
        result = {}
        
        for key, value in obj.items():
            full_key = f"{prefix}.{key}" if prefix else key
            
            if isinstance(value, dict):
                # 递归展开嵌套字典
                nested = self._flatten_object(value, full_key)
                result.update(nested)
            elif isinstance(value, list):
                # 数组处理
                if self._flatten_nested:
                    # 展开为索引字段
                    for i, item in enumerate(value):
                        if isinstance(item, dict):
                            nested = self._flatten_object(item, f"{full_key}.{i}")
                            result.update(nested)
                        else:
                            result[f"{full_key}.{i}"] = item
                else:
                    raise DataFormatError(
                        f"字段 '{full_key}' 是数组类型，不支持嵌套数组"
                    )
            else:
                result[full_key] = value
        
        return result
    
    def _validate_and_prepare(self, obj: Dict[str, Any]) -> Dict[str, Any]:
        """
        验证对象并准备转换
        
        - 检查是否有嵌套对象/数组
        - 如果允许展开则展开，否则抛出错误
        """
        # 检查第一层是否有嵌套
        for key, value in obj.items():
            if isinstance(value, (dict, list)):
                if self._flatten_nested:
                    return self._flatten_object(obj)
                else:
                    raise DataFormatError(
                        f"字段 '{key}' 是 {type(value).__name__} 类型，"
                        f"不支持嵌套对象/数组。如需展开嵌套对象，请设置 flatten_nested=True"
                    )
        
        return obj
    
    def _escape_field(self, value: str) -> str:
        """
        根据 RFC 4180 转义 CSV 字段
        
        RFC 4180 规则：
        1. 包含逗号、双引号、换行符的字段必须用双引号包裹
        2. 字段内的双引号必须转义为两个双引号
        """
        # 快速检查是否需要转义
        if not self._NEEDS_ESCAPE_PATTERN.search(value):
            return value
        
        # 转义双引号（两个双引号表示一个双引号）
        escaped = value.replace('"', '""')
        
        # 用双引号包裹整个字段
        return f'"{escaped}"'
    
    def _value_to_string(self, value: Any) -> str:
        """
        将各种类型的值转换为 CSV 字符串
        
        处理：None, bool, int, float, str
        """
        if value is None:
            return ''
        elif isinstance(value, bool):
            # JSON 布尔值：true/false
            return 'true' if value else 'false'
        elif isinstance(value, (int, float)):
            return str(value)
        elif isinstance(value, str):
            return value
        else:
            # 不应该到达这里（validate_and_prepare 应该已经检查过）
            return str(value)
    
    def convert(self, obj: Dict[str, Any]) -> str:
        """
        将 JSON 对象转换为 CSV 行
        
        Args:
            obj: 要转换的 JSON 对象（字典）
            
        Returns:
            CSV 行字符串（包含换行符）
            
        Raises:
            DataFormatError: 遇到嵌套对象/数组且不允许展开时
        """
        # 验证和准备对象
        prepared_obj = self._validate_and_prepare(obj)
        
        lines = []
        
        if not self._headers_written:
            # 第一个对象：确定字段顺序并写入表头
            # 固定字段顺序：按字典插入顺序（Python 3.7+ 字典有序）
            self._fieldnames = list(prepared_obj.keys())
            
            # 生成表头行
            header_fields = [
                self._escape_field(self._value_to_string(name))
                for name in self._fieldnames
            ]
            header_line = ','.join(header_fields)
            lines.append(header_line)
            self._headers_written = True
        
        # 生成数据行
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
        
        # RFC 4180：每行以 CRLF 结尾（这里用 LF，大多数系统兼容）
        return '\n'.join(lines) + '\n' if lines else ''
    
    def get_row_count(self) -> int:
        """获取已转换的数据行数（不包括表头）"""
        return self._row_count
    
    def get_fieldnames(self) -> Optional[List[str]]:
        """获取字段名列表（表头）"""
        return self._fieldnames


# ============================================================================
# HTTP 反向代理处理器
# ============================================================================

class ReverseProxyHandler(http.server.BaseHTTPRequestHandler):
    """
    HTTP 反向代理请求处理器
    
    特性：
    - 转发 HTTP 请求到上游服务器
    - 流式转换 JSON 响应为 CSV
    - 转发响应头并追加 X-Transform-Stream
    - 完善的错误处理
    """
    
    # 使用 HTTP/1.1 支持持久连接
    protocol_version = 'HTTP/1.1'
    
    # 日志格式
    def log_message(self, format: str, *args):
        """自定义日志格式"""
        client_ip = self.client_address[0]
        request_line = args[0]
        print(f"[Proxy] {client_ip} - {request_line}")
    
    # ========================================================================
    # HTTP 方法处理
    # ========================================================================
    
    def do_GET(self):
        """处理 GET 请求"""
        self._handle_request()
    
    def do_POST(self):
        """处理 POST 请求"""
        self._handle_request()
    
    def do_PUT(self):
        """处理 PUT 请求"""
        self._handle_request()
    
    def do_DELETE(self):
        """处理 DELETE 请求"""
        self._handle_request()
    
    def do_HEAD(self):
        """处理 HEAD 请求"""
        self._handle_request()
    
    def do_OPTIONS(self):
        """处理 OPTIONS 请求"""
        self._handle_request()
    
    def do_PATCH(self):
        """处理 PATCH 请求"""
        self._handle_request()
    
    # ========================================================================
    # 核心处理逻辑
    # ========================================================================
    
    def _handle_request(self):
        """
        处理 HTTP 请求的核心逻辑
        
        流程：
        1. 读取客户端请求
        2. 转发到上游服务器
        3. 接收上游响应
        4. 流式转换 JSON -> CSV
        5. 发送转换后的响应给客户端
        """
        upstream_host = DEFAULT_UPSTREAM_HOST
        upstream_port = DEFAULT_UPSTREAM_PORT
        
        try:
            # 解析请求路径
            parsed_path = urlparse(self.path)
            upstream_path = parsed_path.path
            if parsed_path.query:
                upstream_path += '?' + parsed_path.query
            
            # 读取请求体
            body = self._read_request_body()
            
            # 连接到上游服务器并转发请求
            try:
                upstream_response = self._forward_to_upstream(
                    upstream_host, upstream_port, upstream_path, body
                )
            except (http.client.HTTPException, OSError, ConnectionRefusedError) as e:
                raise NetworkError(ERROR_NETWORK, str(e)) from e
            
            # 处理上游响应
            self._process_upstream_response(upstream_response)
            
        except ProxyError as e:
            # 代理已知错误
            self._send_error_response(e.status_code, e.message, e.details)
        except Exception as e:
            # 未知错误
            import traceback
            traceback.print_exc()
            self._send_error_response(500, "内部服务器错误", str(e))
    
    def _read_request_body(self) -> bytes:
        """读取客户端请求体"""
        content_length = int(self.headers.get('Content-Length', 0))
        if content_length == 0:
            return b''
        
        # 分块读取请求体
        chunks = []
        remaining = content_length
        
        while remaining > 0:
            chunk_size = min(BUFFER_SIZE, remaining)
            chunk = self.rfile.read(chunk_size)
            if not chunk:
                break
            chunks.append(chunk)
            remaining -= len(chunk)
        
        return b''.join(chunks)
    
    def _forward_to_upstream(
        self,
        host: str,
        port: int,
        path: str,
        body: bytes
    ) -> http.client.HTTPResponse:
        """
        转发请求到上游服务器
        
        Args:
            host: 上游服务器主机
            port: 上游服务器端口
            path: 请求路径
            body: 请求体
            
        Returns:
            上游服务器的响应对象
        """
        # 创建连接
        conn = http.client.HTTPConnection(host, port)
        
        # 准备请求头
        headers = self._prepare_forward_headers(len(body))
        
        # 发送请求
        conn.request(
            method=self.command,
            url=path,
            body=body if body else None,
            headers=headers
        )
        
        # 获取响应
        return conn.getresponse()
    
    def _prepare_forward_headers(self, body_length: int) -> Dict[str, str]:
        """
        准备要转发到上游的请求头
        
        - 过滤掉不适合转发的头（Host, Content-Length 等）
        - 重新设置正确的 Content-Length
        """
        headers = {}
        
        for key, value in self.headers.items():
            key_lower = key.lower()
            
            # 跳过需要特殊处理的头
            if key_lower in ['host', 'content-length', 'connection']:
                continue
            
            headers[key] = value
        
        # 设置 Content-Length（如果有请求体）
        if body_length > 0:
            headers['Content-Length'] = str(body_length)
        
        return headers
    
    def _process_upstream_response(self, response: http.client.HTTPResponse):
        """
        处理上游服务器的响应
        
        - 检查响应状态
        - 转发响应头
        - 流式转换并转发响应体
        """
        # 检查上游响应状态
        if response.status >= 400:
            # 上游返回错误，直接转发给客户端
            self._forward_error_response(response)
            return
        
        # 准备响应头
        self.send_response(200)
        
        # 转发上游响应头（过滤掉不适合的）
        self._forward_response_headers(response)
        
        # 添加转换相关的头
        self.send_header('Content-Type', CONTENT_TYPE_CSV)
        self.send_header(TRANSFORM_HEADER_NAME, TRANSFORM_HEADER_VALUE)
        self.send_header('Connection', 'close')
        self.end_headers()
        
        # 流式转换和转发响应体
        try:
            self._streaming_transform(response)
        except JSONParseError as e:
            # JSON 解析错误已经在上游处理，但在这里也捕获以防万一
            raise DataFormatError(f"{ERROR_JSON_PARSE}: {e.message}", e.get_details()) from e
    
    def _forward_response_headers(self, response: http.client.HTTPResponse):
        """
        转发上游服务器的响应头
        
        - 跳过会被我们修改的头（Content-Type, Content-Length 等）
        - 保留其他所有头
        """
        for key, value in response.getheaders():
            key_lower = key.lower()
            
            # 跳过需要我们自己处理的头
            if key_lower in [
                'content-type',
                'content-length',
                'transfer-encoding',
                'connection'
            ]:
                continue
            
            self.send_header(key, value)
    
    def _streaming_transform(self, response: http.client.HTTPResponse):
        """
        流式转换 JSON 数组为 CSV
        
        核心逻辑：
        1. 分块读取上游响应
        2. 增量解析 JSON 对象
        3. 实时转换为 CSV 行
        4. 立即发送给客户端
        
        内存使用：
        - 仅保留必要的解析缓冲区（最大 1MB）
        - 解析后的对象立即转换并发送，不保留
        """
        # 初始化解析器和转换器
        json_parser = StreamingJSONArrayParser()
        csv_converter = CSVStreamConverter(flatten_nested=False)
        
        total_bytes_received = 0
        
        while True:
            # 分块读取上游数据
            chunk = response.read(BUFFER_SIZE)
            if not chunk:
                break
            
            total_bytes_received += len(chunk)
            
            # 解码为文本（尝试 UTF-8，失败则用 Latin-1）
            try:
                text = chunk.decode('utf-8')
            except UnicodeDecodeError:
                text = chunk.decode('latin-1')
            
            # 增量解析 JSON 对象
            try:
                objects = json_parser.feed(text)
            except JSONParseError as e:
                raise DataFormatError(
                    f"{ERROR_JSON_PARSE}: {e.message}",
                    e.get_details()
                ) from e
            
            # 转换为 CSV 并发送
            for obj in objects:
                csv_line = csv_converter.convert(obj)
                if csv_line:
                    self.wfile.write(csv_line.encode('utf-8'))
                    self.wfile.flush()
        
        # 调用 finalize() 检查解析是否完成
        if total_bytes_received > 0:
            try:
                json_parser.finalize()
            except JSONParseError as e:
                raise DataFormatError(
                    f"{ERROR_JSON_PARSE}: {e.message}",
                    e.get_details()
                ) from e
        
        # 检查是否解析到任何对象
        if json_parser.get_object_count() == 0 and total_bytes_received > 0:
            # 没有解析到任何对象
            raise DataFormatError(
                ERROR_EMPTY_ARRAY,
                "未解析到任何 JSON 对象，可能是空数组或格式错误"
            )
    
    def _forward_error_response(self, response: http.client.HTTPResponse):
        """
        直接转发上游服务器的错误响应
        
        当上游返回 4xx 或 5xx 错误时，不进行转换，直接转发给客户端
        """
        # 转发状态码
        self.send_response(response.status)
        
        # 转发响应头
        for key, value in response.getheaders():
            self.send_header(key, value)
        self.send_header('Connection', 'close')
        self.end_headers()
        
        # 转发响应体
        while True:
            chunk = response.read(BUFFER_SIZE)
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
        """
        发送错误响应给客户端
        
        Args:
            status_code: HTTP 状态码
            message: 错误消息
            details: 详细信息（可选）
        """
        import traceback
        try:
            # 准备错误消息
            error_info = {
                'error': message,
                'status': status_code,
            }
            if details:
                error_info['details'] = details
            
            error_body = json.dumps(error_info, ensure_ascii=False, indent=2)
            error_bytes = error_body.encode('utf-8')
            
            # 发送响应
            self.send_response(status_code)
            self.send_header('Content-Type', 'application/json; charset=utf-8')
            self.send_header('Content-Length', str(len(error_bytes)))
            self.send_header('Connection', 'close')
            self.end_headers()
            
            self.wfile.write(error_bytes)
            self.wfile.flush()
            
        except Exception:
            # 如果发送错误响应时又出错，至少记录日志
            traceback.print_exc()


# ============================================================================
# 服务器运行函数
# ============================================================================

def run_proxy_server(
    port: int = DEFAULT_PROXY_PORT,
    upstream_host: str = DEFAULT_UPSTREAM_HOST,
    upstream_port: int = DEFAULT_UPSTREAM_PORT
):
    """
    运行反向代理服务器
    
    Args:
        port: 代理服务器监听端口
        upstream_host: 上游服务器主机
        upstream_port: 上游服务器端口
    """
    # 允许地址复用（便于快速重启）
    socketserver.TCPServer.allow_reuse_address = True
    
    # 全局设置上游配置（供处理器使用）
    global DEFAULT_UPSTREAM_HOST, DEFAULT_UPSTREAM_PORT
    DEFAULT_UPSTREAM_HOST = upstream_host
    DEFAULT_UPSTREAM_PORT = upstream_port
    
    # 创建并启动服务器
    with socketserver.TCPServer(('', port), ReverseProxyHandler) as httpd:
        print("=" * 60)
        print("HTTP 反向代理服务器 - JSON 到 CSV 流式转换")
        print("=" * 60)
        print(f"代理服务器地址: http://localhost:{port}")
        print(f"上游服务器地址: http://{upstream_host}:{upstream_port}")
        print("=" * 60)
        print("按 Ctrl+C 停止服务器")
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
    
    # 解析命令行参数
    port = DEFAULT_PROXY_PORT
    upstream_host = DEFAULT_UPSTREAM_HOST
    upstream_port = DEFAULT_UPSTREAM_PORT
    
    if len(sys.argv) > 1:
        try:
            port = int(sys.argv[1])
        except ValueError:
            print(f"警告: 无效的端口号 '{sys.argv[1]}'，使用默认端口 {DEFAULT_PROXY_PORT}")
    
    if len(sys.argv) > 2:
        upstream = sys.argv[2]
        if ':' in upstream:
            upstream_host, upstream_port_str = upstream.rsplit(':', 1)
            try:
                upstream_port = int(upstream_port_str)
            except ValueError:
                print(f"警告: 无效的上游端口 '{upstream_port_str}'，使用默认端口 {DEFAULT_UPSTREAM_PORT}")
        else:
            upstream_host = upstream
    
    # 运行服务器
    run_proxy_server(port, upstream_host, upstream_port)
