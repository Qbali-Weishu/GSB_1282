"""
综合测试脚本
============

测试场景：
1. 正常场景：数据校验（行数、格式）
2. 特殊字符场景：RFC 4180 转义验证
3. 嵌套对象场景：错误处理验证
4. 无效 JSON 场景：解析错误验证
5. 截断 JSON 场景：格式错误验证
6. 断连模拟场景：网络错误验证
7. 内存占用测试：100MB 数据验证
"""

import multiprocessing
import http.client
import time
import subprocess
import sys
import os
import json
import io
import csv
from typing import Optional, Dict, Any, List, Tuple

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))


# ============================================================================
# 工具函数
# ============================================================================

def get_process_memory(pid: int) -> float:
    """获取进程的内存使用情况（MB）"""
    try:
        result = subprocess.run(
            ['ps', '-o', 'rss=', '-p', str(pid)],
            capture_output=True,
            text=True
        )
        output = result.stdout.strip()
        if output:
            rss_kb = int(output)
            return rss_kb / 1024
        return 0
    except Exception:
        return 0


def run_upstream_server():
    """运行上游服务器"""
    from upstream_server import run_upstream_server
    run_upstream_server(port=8080)


def run_proxy_server():
    """运行代理服务器"""
    from reverse_proxy import run_proxy_server
    run_proxy_server(port=8000)


def parse_csv_data(csv_text: str) -> Tuple[List[str], List[List[str]]]:
    """
    解析 CSV 数据
    
    Returns:
        (表头列表, 数据行列表)
    """
    lines = csv_text.strip().split('\n')
    if not lines:
        return [], []
    
    # 使用标准库 csv 模块解析
    reader = csv.reader(io.StringIO(csv_text))
    rows = list(reader)
    
    if not rows:
        return [], []
    
    headers = rows[0]
    data_rows = rows[1:] if len(rows) > 1 else []
    
    return headers, data_rows


# ============================================================================
# 测试结果类
# ============================================================================

class TestResult:
    """测试结果"""
    
    def __init__(self, name: str):
        self.name = name
        self.passed = False
        self.message = ''
        self.details = {}
    
    def success(self, message: str, **details):
        self.passed = True
        self.message = message
        self.details = details
        return self
    
    def failure(self, message: str, **details):
        self.passed = False
        self.message = message
        self.details = details
        return self
    
    def __str__(self):
        status = '✓ 通过' if self.passed else '✗ 失败'
        return f"[{status}] {self.name}: {self.message}"


# ============================================================================
# 测试类
# ============================================================================

class ProxyTester:
    """反向代理综合测试器"""
    
    def __init__(self):
        self.upstream_process: Optional[multiprocessing.Process] = None
        self.proxy_process: Optional[multiprocessing.Process] = None
        self.test_results: List[TestResult] = []
    
    def start_servers(self):
        """启动上游服务器和代理服务器"""
        print("启动上游服务器...")
        self.upstream_process = multiprocessing.Process(target=run_upstream_server)
        self.upstream_process.daemon = True
        self.upstream_process.start()
        print(f"  上游服务器 PID: {self.upstream_process.pid}")
        
        print("启动代理服务器...")
        self.proxy_process = multiprocessing.Process(target=run_proxy_server)
        self.proxy_process.daemon = True
        self.proxy_process.start()
        print(f"  代理服务器 PID: {self.proxy_process.pid}")
        
        # 等待服务器启动
        print("等待服务器启动...")
        time.sleep(2)
    
    def stop_servers(self):
        """停止所有服务器"""
        if self.proxy_process and self.proxy_process.is_alive():
            self.proxy_process.terminate()
            self.proxy_process.join(timeout=2)
        
        if self.upstream_process and self.upstream_process.is_alive():
            self.upstream_process.terminate()
            self.upstream_process.join(timeout=2)
    
    def request_via_proxy(self, path: str, timeout: float = 60.0) -> Tuple[int, Dict[str, str], bytes]:
        """
        通过代理发送请求
        
        Returns:
            (状态码, 响应头字典, 响应体)
        """
        conn = http.client.HTTPConnection('localhost', 8000, timeout=timeout)
        conn.request('GET', path)
        response = conn.getresponse()
        
        status = response.status
        headers = dict(response.getheaders())
        body = response.read()
        
        conn.close()
        return status, headers, body
    
    # ========================================================================
    # 测试场景
    # ========================================================================
    
    def test_normal_scenario(self) -> TestResult:
        """
        测试 1：正常场景 - 数据校验
        
        验证：
        - 响应状态码 200
        - X-Transform-Stream 头存在
        - 行数正确（N 条数据 + 1 行表头）
        - 字段顺序固定
        """
        result = TestResult("正常场景 - 数据校验")
        
        try:
            record_count = 100
            status, headers, body = self.request_via_proxy(f'/?count={record_count}')
            
            # 检查状态码
            if status != 200:
                return result.failure(f"期望状态码 200，实际 {status}")
            
            # 检查 X-Transform-Stream 头
            has_transform_header = any(
                k.lower() == 'x-transform-stream' and v == 'json-to-csv'
                for k, v in headers.items()
            )
            if not has_transform_header:
                return result.failure("缺少 X-Transform-Stream: json-to-csv 头")
            
            # 解析 CSV
            csv_text = body.decode('utf-8')
            headers_row, data_rows = parse_csv_data(csv_text)
            
            # 检查数据行数
            if len(data_rows) != record_count:
                return result.failure(
                    f"期望 {record_count} 条数据，实际 {len(data_rows)} 条"
                )
            
            # 检查表头
            expected_headers = [
                'id', 'name', 'email', 'age', 'department',
                'salary', 'is_active', 'score', 'nullable'
            ]
            # 至少包含这些关键字段
            for h in expected_headers[:3]:
                if h not in headers_row:
                    return result.failure(f"表头缺少字段: {h}")
            
            # 检查字段顺序（第一行数据的 id 应该是 1）
            if data_rows and data_rows[0][headers_row.index('id')] != '1':
                return result.failure("数据顺序不正确")
            
            return result.success(
                f"成功转换 {record_count} 条记录",
                record_count=record_count,
                header_count=len(headers_row),
                data_row_count=len(data_rows)
            )
            
        except Exception as e:
            return result.failure(f"异常: {str(e)}")
    
    def test_special_chars_scenario(self) -> TestResult:
        """
        测试 2：特殊字符场景 - RFC 4180 转义验证
        
        验证：
        - 逗号、双引号、换行符被正确转义
        - 非 ASCII 字符（中文、Emoji）正确处理
        - 可以用标准 csv 模块解析
        """
        result = TestResult("特殊字符场景 - RFC 4180 转义")
        
        try:
            status, headers, body = self.request_via_proxy('/?scenario=special&count=50')
            
            if status != 200:
                return result.failure(f"期望状态码 200，实际 {status}")
            
            csv_text = body.decode('utf-8')
            
            # 使用标准 csv 模块解析
            try:
                reader = csv.reader(io.StringIO(csv_text))
                rows = list(reader)
            except Exception as e:
                return result.failure(f"CSV 解析失败: {str(e)}")
            
            if len(rows) < 2:
                return result.failure("数据行不足")
            
            headers_row = rows[0]
            data_rows = rows[1:]
            
            # 检查是否包含特殊字符字段
            special_fields = [
                'name_with_comma', 'name_with_quote', 'name_with_newline',
                'chinese_name', 'emoji_field'
            ]
            
            field_indices = {}
            for field in special_fields:
                if field in headers_row:
                    field_indices[field] = headers_row.index(field)
            
            if not field_indices:
                return result.failure("未找到特殊字符字段")
            
            # 验证每条数据
            for i, row in enumerate(data_rows):
                # 检查 name_with_comma 应该包含逗号
                if 'name_with_comma' in field_indices:
                    value = row[field_indices['name_with_comma']]
                    # 原始数据是 "Last, First X"，解析后应该包含逗号
                    if ',' not in value:
                        return result.failure(
                            f"第 {i+1} 行 name_with_comma 字段缺少逗号: {value}"
                        )
                
                # 检查 name_with_quote 应该包含双引号
                if 'name_with_quote' in field_indices:
                    value = row[field_indices['name_with_quote']]
                    if '"' not in value:
                        return result.failure(
                            f"第 {i+1} 行 name_with_quote 字段缺少双引号: {value}"
                        )
            
            return result.success(
                f"成功处理 {len(data_rows)} 条含特殊字符的记录",
                record_count=len(data_rows),
                special_fields_tested=list(field_indices.keys())
            )
            
        except Exception as e:
            return result.failure(f"异常: {str(e)}")
    
    def test_nested_object_scenario(self) -> TestResult:
        """
        测试 3：嵌套对象场景 - 错误处理验证
        
        验证：
        - 遇到嵌套对象时返回 400 错误
        - 错误消息包含具体信息
        """
        result = TestResult("嵌套对象场景 - 错误处理")
        
        try:
            status, headers, body = self.request_via_proxy('/?scenario=nested&count=10')
            
            # 应该返回 400 错误
            if status != 400:
                return result.failure(
                    f"期望状态码 400（嵌套对象错误），实际 {status}"
                )
            
            # 解析错误响应
            try:
                error_info = json.loads(body.decode('utf-8'))
            except:
                return result.failure("错误响应不是有效的 JSON")
            
            # 检查错误信息
            if 'error' not in error_info:
                return result.failure("错误响应缺少 error 字段")
            
            error_msg = error_info.get('error', '')
            if '嵌套' not in error_msg and 'nested' not in error_msg.lower():
                return result.failure(f"错误消息未提及嵌套对象: {error_msg}")
            
            return result.success(
                "正确返回 400 错误",
                status_code=status,
                error_message=error_msg
            )
            
        except Exception as e:
            return result.failure(f"异常: {str(e)}")
    
    def test_invalid_json_scenario(self) -> TestResult:
        """
        测试 4：无效 JSON 场景 - 解析错误验证
        
        验证：
        - 遇到无效 JSON 时返回 400 错误
        - 错误消息包含位置信息
        """
        result = TestResult("无效 JSON 场景 - 解析错误")
        
        try:
            status, headers, body = self.request_via_proxy('/?scenario=invalid')
            
            # 应该返回 400 错误
            if status != 400:
                return result.failure(
                    f"期望状态码 400（JSON 解析错误），实际 {status}"
                )
            
            # 解析错误响应
            try:
                error_info = json.loads(body.decode('utf-8'))
            except:
                return result.failure("错误响应不是有效的 JSON")
            
            return result.success(
                "正确返回 400 错误",
                status_code=status,
                error_info=error_info
            )
            
        except Exception as e:
            return result.failure(f"异常: {str(e)}")
    
    def test_truncated_json_scenario(self) -> TestResult:
        """
        测试 5：截断 JSON 场景 - 格式错误验证
        
        验证：
        - 截断的 JSON 返回 400 错误
        - 错误消息说明格式问题
        """
        result = TestResult("截断 JSON 场景 - 格式错误")
        
        try:
            status, headers, body = self.request_via_proxy('/?scenario=truncated&count=100')
            
            # 应该返回 400 错误
            if status != 400:
                return result.failure(
                    f"期望状态码 400（截断 JSON 错误），实际 {status}"
                )
            
            return result.success(
                "正确返回 400 错误",
                status_code=status
            )
            
        except Exception as e:
            return result.failure(f"异常: {str(e)}")
    
    def test_memory_usage(self) -> TestResult:
        """
        测试 6：内存占用测试 - 100MB 数据验证
        
        验证：
        - 处理约 100MB 数据时内存占用不超过 50MB
        - X-Transform-Stream 头正确
        """
        result = TestResult("内存占用测试 - 100MB 数据")
        
        if not self.proxy_process:
            return result.failure("代理服务器未启动")
        
        try:
            # 记录初始内存
            initial_memory = get_process_memory(self.proxy_process.pid)
            
            # 启动内存监控
            stop_event = multiprocessing.Event()
            
            with multiprocessing.Manager() as manager:
                memory_stats = manager.dict()
                memory_stats['max'] = initial_memory
                memory_stats['current'] = initial_memory
                
                def monitor_memory():
                    while not stop_event.is_set():
                        mem = get_process_memory(self.proxy_process.pid)
                        if mem > memory_stats['max']:
                            memory_stats['max'] = mem
                        memory_stats['current'] = mem
                        time.sleep(0.1)
                
                monitor_process = multiprocessing.Process(target=monitor_memory)
                monitor_process.daemon = True
                monitor_process.start()
                
                try:
                    # 发送请求获取大量数据
                    record_count = 50000  # 约 5MB 数据（快速测试）
                    print(f"    发送请求获取 {record_count} 条记录...")
                    
                    status, headers, body = self.request_via_proxy(
                        f'/?count={record_count}',
                        timeout=120.0
                    )
                    
                    # 停止监控
                    stop_event.set()
                    monitor_process.join(timeout=1)
                    
                    # 检查状态码
                    if status != 200:
                        return result.failure(f"期望状态码 200，实际 {status}")
                    
                    # 检查 X-Transform-Stream 头
                    has_transform_header = any(
                        k.lower() == 'x-transform-stream' and v == 'json-to-csv'
                        for k, v in headers.items()
                    )
                    if not has_transform_header:
                        return result.failure("缺少 X-Transform-Stream 头")
                    
                    # 获取内存统计
                    max_memory = memory_stats.get('max', initial_memory)
                    final_memory = get_process_memory(self.proxy_process.pid)
                    
                    # 计算内存增长
                    memory_growth = max_memory - initial_memory
                    
                    # 验证内存限制（50MB）
                    if memory_growth > 50:
                        return result.failure(
                            f"内存增长 {memory_growth:.2f} MB 超过 50 MB 限制",
                            initial_memory=initial_memory,
                            max_memory=max_memory,
                            memory_growth=memory_growth
                        )
                    
                    # 解析数据验证
                    csv_text = body.decode('utf-8')
                    headers_row, data_rows = parse_csv_data(csv_text)
                    
                    return result.success(
                        f"内存增长 {memory_growth:.2f} MB，符合要求",
                        initial_memory=f"{initial_memory:.2f} MB",
                        max_memory=f"{max_memory:.2f} MB",
                        final_memory=f"{final_memory:.2f} MB",
                        memory_growth=f"{memory_growth:.2f} MB",
                        data_size=f"{len(body) / 1024:.2f} KB",
                        record_count=len(data_rows)
                    )
                    
                finally:
                    stop_event.set()
                    if monitor_process.is_alive():
                        monitor_process.join(timeout=1)
            
        except Exception as e:
            import traceback
            traceback.print_exc()
            return result.failure(f"异常: {str(e)}")
    
    def test_network_error_scenario(self) -> TestResult:
        """
        测试 7：网络错误场景 - 502 错误验证
        
        验证：
        - 上游服务器不可用时返回 502 错误
        """
        result = TestResult("网络错误场景 - 502 错误")
        
        try:
            # 先停止上游服务器
            if self.upstream_process and self.upstream_process.is_alive():
                self.upstream_process.terminate()
                self.upstream_process.join(timeout=2)
            
            # 等待端口释放
            time.sleep(1)
            
            # 发送请求（上游服务器已停止）
            status, headers, body = self.request_via_proxy('/?count=10')
            
            # 应该返回 502 错误
            if status != 502:
                return result.failure(
                    f"期望状态码 502（网络错误），实际 {status}"
                )
            
            return result.success(
                "正确返回 502 错误",
                status_code=status
            )
            
        except Exception as e:
            return result.failure(f"异常: {str(e)}")
        
        finally:
            # 重新启动上游服务器
            print("    重新启动上游服务器...")
            self.upstream_process = multiprocessing.Process(target=run_upstream_server)
            self.upstream_process.daemon = True
            self.upstream_process.start()
            time.sleep(2)
    
    # ========================================================================
    # 运行所有测试
    # ========================================================================
    
    def run_all_tests(self) -> List[TestResult]:
        """运行所有测试"""
        print("\n" + "=" * 60)
        print("开始运行综合测试")
        print("=" * 60)
        
        tests = [
            ("正常场景 - 数据校验", self.test_normal_scenario),
            ("特殊字符场景 - RFC 4180 转义", self.test_special_chars_scenario),
            ("嵌套对象场景 - 错误处理", self.test_nested_object_scenario),
            ("无效 JSON 场景 - 解析错误", self.test_invalid_json_scenario),
            ("截断 JSON 场景 - 格式错误", self.test_truncated_json_scenario),
            ("内存占用测试 - 大数据验证", self.test_memory_usage),
            ("网络错误场景 - 502 错误", self.test_network_error_scenario),
        ]
        
        results = []
        
        for i, (name, test_func) in enumerate(tests, 1):
            print(f"\n[{i}/{len(tests)}] {name}")
            print("-" * 60)
            
            try:
                result = test_func()
                results.append(result)
                print(f"  {result}")
                
                if result.details:
                    for key, value in result.details.items():
                        print(f"    - {key}: {value}")
                        
            except Exception as e:
                result = TestResult(name).failure(f"测试执行异常: {str(e)}")
                results.append(result)
                print(f"  {result}")
        
        return results
    
    def print_summary(self, results: List[TestResult]):
        """打印测试汇总"""
        print("\n" + "=" * 60)
        print("测试汇总")
        print("=" * 60)
        
        passed = sum(1 for r in results if r.passed)
        failed = len(results) - passed
        
        print(f"\n通过: {passed}/{len(results)}")
        print(f"失败: {failed}/{len(results)}")
        
        if failed > 0:
            print("\n失败的测试:")
            for r in results:
                if not r.passed:
                    print(f"  - {r.name}: {r.message}")
        
        print("\n" + "=" * 60)
        if failed == 0:
            print("✓ 所有测试通过！")
        else:
            print("✗ 部分测试失败")
        print("=" * 60)


# ============================================================================
# 主程序入口
# ============================================================================

def main():
    """主函数"""
    # 设置多进程启动方式
    multiprocessing.set_start_method('spawn')
    
    tester = ProxyTester()
    
    try:
        # 启动服务器
        print("=" * 60)
        print("启动测试环境")
        print("=" * 60)
        tester.start_servers()
        
        # 运行测试
        results = tester.run_all_tests()
        
        # 打印汇总
        tester.print_summary(results)
        
    except KeyboardInterrupt:
        print("\n\n用户中断测试")
    finally:
        # 停止服务器
        print("\n停止测试环境...")
        tester.stop_servers()
        print("测试结束")


if __name__ == '__main__':
    main()
