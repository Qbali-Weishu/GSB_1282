import multiprocessing
import http.client
import time
import subprocess
import sys
import os

# 导入服务器模块
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

def get_process_memory(pid):
    """获取进程的内存使用情况（MB）"""
    try:
        # 使用 ps 命令获取进程的 RSS（常驻内存大小）
        result = subprocess.run(
            ['ps', '-o', 'rss=', '-p', str(pid)],
            capture_output=True,
            text=True
        )
        rss_kb = int(result.stdout.strip())
        return rss_kb / 1024  # 转换为 MB
    except Exception as e:
        return 0

def run_upstream_server():
    """运行上游服务器"""
    from upstream_server import run_upstream_server
    run_upstream_server(port=8080)

def run_proxy_server():
    """运行代理服务器"""
    from reverse_proxy import run_proxy_server
    run_proxy_server(port=8000)

def monitor_memory(proxy_pid, stop_event, memory_stats):
    """监控代理进程的内存使用"""
    max_memory = 0
    while not stop_event.is_set():
        mem = get_process_memory(proxy_pid)
        if mem > max_memory:
            max_memory = mem
        memory_stats['current'] = mem
        memory_stats['max'] = max_memory
        time.sleep(0.1)  # 每 100ms 检查一次
    
    # 最后再检查一次
    mem = get_process_memory(proxy_pid)
    if mem > max_memory:
        max_memory = mem
    memory_stats['max'] = max_memory
    memory_stats['final'] = mem

def test_streaming():
    """测试流式转换和内存占用"""
    print("=" * 60)
    print("开始测试 HTTP 反向代理流式转换")
    print("=" * 60)
    
    # 启动上游服务器
    print("\n[1/5] 启动上游服务器...")
    upstream_process = multiprocessing.Process(target=run_upstream_server)
    upstream_process.daemon = True
    upstream_process.start()
    print(f"   上游服务器 PID: {upstream_process.pid}")
    
    # 启动代理服务器
    print("\n[2/5] 启动代理服务器...")
    proxy_process = multiprocessing.Process(target=run_proxy_server)
    proxy_process.daemon = True
    proxy_process.start()
    print(f"   代理服务器 PID: {proxy_process.pid}")
    
    # 等待服务器启动
    print("\n[3/5] 等待服务器启动完成...")
    time.sleep(2)
    
    # 准备内存监控
    print("\n[4/5] 开始内存监控和流式请求...")
    stop_event = multiprocessing.Event()
    
    # 使用 Manager 来共享内存统计数据
    with multiprocessing.Manager() as manager:
        memory_stats = manager.dict()
        memory_stats['current'] = 0
        memory_stats['max'] = 0
        memory_stats['final'] = 0
        
        # 启动内存监控进程
        monitor_process = multiprocessing.Process(
            target=monitor_memory,
            args=(proxy_process.pid, stop_event, memory_stats)
        )
        monitor_process.daemon = True
        monitor_process.start()
        
        # 发送请求获取数据（约 100MB JSON 数据）
        print("   发送请求获取约 100MB 数据...")
        start_time = time.time()
        
        try:
            conn = http.client.HTTPConnection('localhost', 8000)
            conn.request('GET', '/?count=1000000')  # 约 100MB 数据
            
            response = conn.getresponse()
            print(f"   响应状态码: {response.status}")
            print(f"   响应头:")
            for key, value in response.getheaders():
                print(f"      {key}: {value}")
            
            # 检查 X-Transform-Stream 头
            has_transform_header = False
            for key, value in response.getheaders():
                if key.lower() == 'x-transform-stream':
                    has_transform_header = True
                    break
            
            if has_transform_header:
                print("\n   ✓ X-Transform-Stream 头已正确添加")
            else:
                print("\n   ✗ X-Transform-Stream 头未找到")
            
            # 接收数据
            print("\n   开始接收转换后的 CSV 数据...")
            total_received = 0
            chunk_count = 0
            last_report_time = time.time()
            
            while True:
                chunk = response.read(8192)
                if not chunk:
                    break
                
                total_received += len(chunk)
                chunk_count += 1
                
                # 每 5 秒报告一次进度
                current_time = time.time()
                if current_time - last_report_time > 5:
                    elapsed = current_time - start_time
                    speed = total_received / elapsed / (1024 * 1024)  # MB/s
                    current_mem = memory_stats.get('current', 0)
                    max_mem = memory_stats.get('max', 0)
                    print(f"      已接收: {total_received / (1024*1024):.2f} MB | "
                          f"速度: {speed:.2f} MB/s | "
                          f"当前内存: {current_mem:.2f} MB | "
                          f"最大内存: {max_mem:.2f} MB")
                    last_report_time = current_time
            
            conn.close()
            
            end_time = time.time()
            elapsed = end_time - start_time
            
            # 停止内存监控
            stop_event.set()
            monitor_process.join(timeout=1)
            
            # 获取最终内存统计
            final_mem = memory_stats.get('final', memory_stats.get('max', 0))
            max_mem = memory_stats.get('max', 0)
            
            print("\n[5/5] 测试结果汇总:")
            print("-" * 60)
            print(f"   总接收数据量: {total_received / (1024*1024):.2f} MB")
            print(f"   总耗时: {elapsed:.2f} 秒")
            print(f"   平均速度: {total_received / elapsed / (1024*1024):.2f} MB/s")
            print(f"   代理进程最大内存占用: {max_mem:.2f} MB")
            print(f"   代理进程最终内存占用: {final_mem:.2f} MB")
            print(f"   内存限制: 50 MB")
            
            # 验证内存占用
            print("\n" + "-" * 60)
            if max_mem <= 50:
                print("✓ 内存占用测试通过！代理进程内存保持在 50 MB 以下")
            else:
                print(f"✗ 内存占用测试失败！代理进程内存超过 50 MB (最高: {max_mem:.2f} MB)")
            
            # 验证 X-Transform-Stream 头
            if has_transform_header:
                print("✓ X-Transform-Stream 头测试通过")
            else:
                print("✗ X-Transform-Stream 头测试失败")
            
            # 总体评估
            print("\n" + "=" * 60)
            if max_mem <= 50 and has_transform_header:
                print("总体评估: ✓ 所有测试通过")
            else:
                print("总体评估: ✗ 部分测试失败")
            print("=" * 60)
            
        except Exception as e:
            print(f"\n错误: {e}")
            import traceback
            traceback.print_exc()
        finally:
            # 停止所有进程
            stop_event.set()
            if 'monitor_process' in locals():
                monitor_process.join(timeout=1)
            if proxy_process.is_alive():
                proxy_process.terminate()
                proxy_process.join(timeout=2)
            if upstream_process.is_alive():
                upstream_process.terminate()
                upstream_process.join(timeout=2)

if __name__ == '__main__':
    # 设置多进程启动方式
    multiprocessing.set_start_method('spawn')
    test_streaming()
