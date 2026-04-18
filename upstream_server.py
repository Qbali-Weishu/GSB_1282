"""
上游测试服务器
=============

用于测试反向代理的各种场景：
- 正常 JSON 数组流
- 特殊字符数据
- 嵌套对象数据
- 错误 JSON 格式
- 断连模拟
"""

import http.server
import socketserver
import json
import time
import random
from urllib.parse import urlparse, parse_qs
from typing import Optional, Dict, Any


# ============================================================================
# 常量配置
# ============================================================================

DEFAULT_PORT = 8080

# 测试场景类型
SCENARIO_NORMAL = 'normal'           # 正常 JSON 数组
SCENARIO_SPECIAL_CHARS = 'special'   # 特殊字符数据
SCENARIO_NESTED = 'nested'           # 嵌套对象数据
SCENARIO_INVALID_JSON = 'invalid'    # 无效 JSON 格式
SCENARIO_TRUNCATED = 'truncated'     # 截断的 JSON
SCENARIO_DISCONNECT = 'disconnect'   # 模拟断连

# 生成的特殊字符
SPECIAL_CHARS = [
    ',', '"', '\n', '\r', '\t',      # CSV 特殊字符
    '\\', '/', '?', '=', '&',        # URL 特殊字符
    '<', '>', '&', "'",              # HTML 特殊字符
    '中文', '日本語', '한국어',        # 非 ASCII 字符
    'emoji😀🎉',                      # Emoji
    ' space ', ' leading', 'trailing ',  # 空格
]


# ============================================================================
# 测试数据生成器
# ============================================================================

class TestDataGenerator:
    """测试数据生成器"""
    
    def generate_normal_object(self, index: int) -> Dict[str, Any]:
        """生成正常的 JSON 对象"""
        return {
            'id': index + 1,
            'name': f'User_{index + 1}',
            'email': f'user{index + 1}@example.com',
            'age': random.randint(18, 70),
            'department': random.choice(['Engineering', 'Marketing', 'Sales', 'HR', 'Finance']),
            'salary': random.randint(50000, 150000),
            'is_active': random.choice([True, False]),
            'score': round(random.uniform(0, 100), 2),
            'nullable': random.choice([None, 'has_value'])
        }
    
    def generate_special_chars_object(self, index: int) -> Dict[str, Any]:
        """生成包含特殊字符的 JSON 对象"""
        special_char = random.choice(SPECIAL_CHARS)
        
        return {
            'id': index + 1,
            'name_with_comma': f'Last, First {index + 1}',
            'name_with_quote': f'User "{index + 1}" Name',
            'name_with_newline': f'Line1\nLine2_{index + 1}',
            'special_field': f'Test {special_char} Value',
            'chinese_name': f'用户{index + 1}',
            'emoji_field': f'😀 User {index + 1} 🎉',
            'field_with_space': f' Value With Spaces {index + 1} ',
            'empty_string': '',
            'normal_field': f'Normal value {index + 1}'
        }
    
    def generate_nested_object(self, index: int) -> Dict[str, Any]:
        """生成嵌套的 JSON 对象"""
        return {
            'id': index + 1,
            'name': f'User_{index + 1}',
            'address': {
                'street': f'{index + 1} Main St',
                'city': random.choice(['Beijing', 'Shanghai', 'Guangzhou']),
                'zipcode': f'{100000 + index}',
                'geo': {
                    'lat': round(random.uniform(-90, 90), 6),
                    'lng': round(random.uniform(-180, 180), 6)
                }
            },
            'contacts': [
                {'type': 'email', 'value': f'user{index + 1}@example.com'},
                {'type': 'phone', 'value': f'138{10000000 + index}'}
            ],
            'tags': [f'tag_{index}_1', f'tag_{index}_2', f'tag_{index}_3'],
            'simple_array': [index, index + 1, index + 2]
        }


# ============================================================================
# HTTP 请求处理器
# ============================================================================

class UpstreamHandler(http.server.BaseHTTPRequestHandler):
    """上游测试服务器请求处理器"""
    
    protocol_version = 'HTTP/1.1'
    
    def log_message(self, format, *args):
        """自定义日志格式"""
        print(f"[Upstream] {args[0]}")
    
    def do_GET(self):
        self.handle_request()
    
    def do_POST(self):
        self.handle_request()
    
    def handle_request(self):
        """处理 HTTP 请求"""
        parsed_path = urlparse(self.path)
        query_params = parse_qs(parsed_path.query)
        
        # 获取测试场景
        scenario = query_params.get('scenario', [SCENARIO_NORMAL])[0]
        
        # 获取生成的记录数量
        try:
            count = int(query_params.get('count', ['1000'])[0])
        except ValueError:
            count = 1000
        
        # 获取延迟（用于测试）
        try:
            delay = float(query_params.get('delay', ['0'])[0])
        except ValueError:
            delay = 0
        
        # 数据生成器
        generator = TestDataGenerator()
        
        try:
            # 根据场景处理
            if scenario == SCENARIO_SPECIAL_CHARS:
                self._handle_special_chars_scenario(count, generator, delay)
            elif scenario == SCENARIO_NESTED:
                self._handle_nested_scenario(count, generator, delay)
            elif scenario == SCENARIO_INVALID_JSON:
                self._handle_invalid_json_scenario()
            elif scenario == SCENARIO_TRUNCATED:
                self._handle_truncated_scenario(count, generator, delay)
            elif scenario == SCENARIO_DISCONNECT:
                self._handle_disconnect_scenario(count, generator)
            else:
                # 默认：正常场景
                self._handle_normal_scenario(count, generator, delay)
        
        except BrokenPipeError:
            # 客户端断开连接是正常的
            pass
        except Exception as e:
            import traceback
            traceback.print_exc()
            try:
                self.send_error(500, str(e))
            except:
                pass
    
    def _send_headers(self, content_type: str = 'application/json'):
        """发送响应头"""
        self.send_response(200)
        self.send_header('Content-Type', content_type)
        self.send_header('X-Upstream-Server', 'Test-Stream-Server')
        self.send_header('Connection', 'close')
        self.end_headers()
    
    def _handle_normal_scenario(self, count: int, generator: TestDataGenerator, delay: float):
        """处理正常场景：流式发送 JSON 数组"""
        self._send_headers()
        
        # 发送数组开始
        self.wfile.write(b'[')
        self.wfile.flush()
        
        first_item = True
        for i in range(count):
            if not first_item:
                self.wfile.write(b',')
            else:
                first_item = False
            
            # 生成对象
            obj = generator.generate_normal_object(i)
            json_bytes = json.dumps(obj, ensure_ascii=False).encode('utf-8')
            self.wfile.write(json_bytes)
            
            # 定期刷新
            if (i + 1) % 100 == 0:
                self.wfile.flush()
                if delay > 0:
                    time.sleep(delay)
        
        # 发送数组结束
        self.wfile.write(b']')
        self.wfile.flush()
    
    def _handle_special_chars_scenario(self, count: int, generator: TestDataGenerator, delay: float):
        """处理特殊字符场景"""
        self._send_headers()
        
        self.wfile.write(b'[')
        self.wfile.flush()
        
        first_item = True
        for i in range(count):
            if not first_item:
                self.wfile.write(b',')
            else:
                first_item = False
            
            obj = generator.generate_special_chars_object(i)
            json_bytes = json.dumps(obj, ensure_ascii=False).encode('utf-8')
            self.wfile.write(json_bytes)
            
            if (i + 1) % 50 == 0:
                self.wfile.flush()
                if delay > 0:
                    time.sleep(delay)
        
        self.wfile.write(b']')
        self.wfile.flush()
    
    def _handle_nested_scenario(self, count: int, generator: TestDataGenerator, delay: float):
        """处理嵌套对象场景"""
        self._send_headers()
        
        self.wfile.write(b'[')
        self.wfile.flush()
        
        first_item = True
        for i in range(count):
            if not first_item:
                self.wfile.write(b',')
            else:
                first_item = False
            
            obj = generator.generate_nested_object(i)
            json_bytes = json.dumps(obj, ensure_ascii=False).encode('utf-8')
            self.wfile.write(json_bytes)
            
            if (i + 1) % 50 == 0:
                self.wfile.flush()
                if delay > 0:
                    time.sleep(delay)
        
        self.wfile.write(b']')
        self.wfile.flush()
    
    def _handle_invalid_json_scenario(self):
        """处理无效 JSON 场景"""
        self._send_headers()
        
        # 发送无效的 JSON：缺少闭合括号，或有语法错误
        invalid_json = b'[{"id": 1, "name": "test"}, {"id": 2, "name": "broken'
        self.wfile.write(invalid_json)
        self.wfile.flush()
        
        # 等待一下然后断开
        time.sleep(0.1)
    
    def _handle_truncated_scenario(self, count: int, generator: TestDataGenerator, delay: float):
        """处理截断 JSON 场景"""
        self._send_headers()
        
        self.wfile.write(b'[')
        self.wfile.flush()
        
        first_item = True
        for i in range(count):
            if not first_item:
                self.wfile.write(b',')
            else:
                first_item = False
            
            obj = generator.generate_normal_object(i)
            json_bytes = json.dumps(obj, ensure_ascii=False).encode('utf-8')
            self.wfile.write(json_bytes)
            
            if (i + 1) % 50 == 0:
                self.wfile.flush()
                if delay > 0:
                    time.sleep(delay)
        
        # 不发送闭合的 ']'，模拟截断
        self.wfile.flush()
        time.sleep(0.1)
    
    def _handle_disconnect_scenario(self, count: int, generator: TestDataGenerator):
        """处理断连场景：发送部分数据后突然断开"""
        self._send_headers()
        
        self.wfile.write(b'[')
        self.wfile.flush()
        
        # 发送一半数据
        half_count = count // 2
        first_item = True
        for i in range(half_count):
            if not first_item:
                self.wfile.write(b',')
            else:
                first_item = False
            
            obj = generator.generate_normal_object(i)
            json_bytes = json.dumps(obj, ensure_ascii=False).encode('utf-8')
            self.wfile.write(json_bytes)
            
            if (i + 1) % 100 == 0:
                self.wfile.flush()
        
        self.wfile.flush()
        
        # 不发送剩余数据，也不发送闭合括号
        # 模拟服务器崩溃或网络中断
        time.sleep(0.1)


# ============================================================================
# 服务器运行函数
# ============================================================================

def run_upstream_server(port: int = DEFAULT_PORT):
    """运行上游测试服务器"""
    socketserver.TCPServer.allow_reuse_address = True
    
    with socketserver.TCPServer(('', port), UpstreamHandler) as httpd:
        print("=" * 60)
        print("上游测试服务器")
        print("=" * 60)
        print(f"监听端口: {port}")
        print()
        print("支持的测试场景 (通过 ?scenario=XXX 指定):")
        print(f"  - {SCENARIO_NORMAL} (默认): 正常 JSON 数组")
        print(f"  - {SCENARIO_SPECIAL_CHARS}: 特殊字符数据")
        print(f"  - {SCENARIO_NESTED}: 嵌套对象数据")
        print(f"  - {SCENARIO_INVALID_JSON}: 无效 JSON 格式")
        print(f"  - {SCENARIO_TRUNCATED}: 截断的 JSON")
        print(f"  - {SCENARIO_DISCONNECT}: 模拟断连")
        print()
        print("其他参数:")
        print("  - count=N: 生成 N 条记录")
        print("  - delay=N: 每条记录之间延迟 N 秒")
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
    
    port = DEFAULT_PORT
    if len(sys.argv) > 1:
        try:
            port = int(sys.argv[1])
        except ValueError:
            print(f"警告: 无效的端口号 '{sys.argv[1]}'，使用默认端口 {DEFAULT_PORT}")
    
    run_upstream_server(port)
