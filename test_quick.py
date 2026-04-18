import multiprocessing
import http.client
import time
import subprocess
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

def get_process_memory(pid):
    try:
        result = subprocess.run(
            ['ps', '-o', 'rss=', '-p', str(pid)],
            capture_output=True,
            text=True
        )
        rss_kb = int(result.stdout.strip())
        return rss_kb / 1024
    except Exception as e:
        return 0

def run_upstream_server():
    from upstream_server import run_upstream_server
    run_upstream_server(port=8080)

def run_proxy_server():
    from reverse_proxy import run_proxy_server
    run_proxy_server(port=8000)

def test_quick():
    print("=" * 60)
    print("快速验证测试")
    print("=" * 60)
    
    # 启动上游服务器
    print("\n启动上游服务器...")
    upstream_process = multiprocessing.Process(target=run_upstream_server)
    upstream_process.daemon = True
    upstream_process.start()
    print(f"上游服务器 PID: {upstream_process.pid}")
    
    # 启动代理服务器
    print("\n启动代理服务器...")
    proxy_process = multiprocessing.Process(target=run_proxy_server)
    proxy_process.daemon = True
    proxy_process.start()
    print(f"代理服务器 PID: {proxy_process.pid}")
    
    # 等待服务器启动
    print("\n等待服务器启动完成...")
    time.sleep(2)
    
    # 测试流式处理
    print("\n开始流式请求测试（10000 条记录）...")
    start_time = time.time()
    
    initial_memory = get_process_memory(proxy_process.pid)
    print(f"代理进程初始内存: {initial_memory:.2f} MB")
    
    try:
        conn = http.client.HTTPConnection('localhost', 8000)
        conn.request('GET', '/?count=10000')  # 10000 条记录，快速测试
        
        response = conn.getresponse()
        print(f"响应状态码: {response.status}")
        print(f"响应头:")
        for key, value in response.getheaders():
            print(f"  {key}: {value}")
        
        # 检查 X-Transform-Stream 头
        has_transform_header = any(key.lower() == 'x-transform-stream' for key, _ in response.getheaders())
        if has_transform_header:
            print("\n✓ X-Transform-Stream 头已正确添加")
        else:
            print("\n✗ X-Transform-Stream 头未找到")
        
        # 接收数据并监控内存
        print("\n开始接收转换后的 CSV 数据...")
        total_received = 0
        max_memory = initial_memory
        sample_count = 0
        
        # 读取前几行验证格式
        first_lines = []
        buffer = b''
        
        while True:
            chunk = response.read(8192)
            if not chunk:
                break
            
            total_received += len(chunk)
            buffer += chunk
            
            # 记录前几行
            if len(first_lines) < 5 and b'\n' in buffer:
                lines = buffer.split(b'\n')
                for line in lines[:-1]:
                    if len(first_lines) < 5:
                        first_lines.append(line.decode('utf-8', errors='ignore'))
                buffer = lines[-1] if lines else b''
            
            # 每 100KB 检查一次内存
            sample_count += 1
            if sample_count % 10 == 0:
                current_mem = get_process_memory(proxy_process.pid)
                if current_mem > max_memory:
                    max_memory = current_mem
        
        conn.close()
        
        end_time = time.time()
        elapsed = end_time - start_time
        final_memory = get_process_memory(proxy_process.pid)
        if final_memory > max_memory:
            max_memory = final_memory
        
        print("\n测试结果:")
        print("-" * 60)
        print(f"总接收数据量: {total_received / 1024:.2f} KB")
        print(f"总耗时: {elapsed:.2f} 秒")
        print(f"代理进程初始内存: {initial_memory:.2f} MB")
        print(f"代理进程最大内存: {max_memory:.2f} MB")
        print(f"代理进程最终内存: {final_memory:.2f} MB")
        print(f"内存增长: {max_memory - initial_memory:.2f} MB")
        
        # 显示前几行数据验证格式
        print("\n前 5 行 CSV 数据:")
        for i, line in enumerate(first_lines):
            print(f"  行 {i+1}: {line[:100]}..." if len(line) > 100 else f"  行 {i+1}: {line}")
        
        # 验证内存占用
        print("\n" + "-" * 60)
        memory_growth = max_memory - initial_memory
        if memory_growth <= 50:
            print(f"✓ 内存占用测试通过！内存增长: {memory_growth:.2f} MB")
        else:
            print(f"✗ 内存占用测试失败！内存增长: {memory_growth:.2f} MB (超过 50 MB)")
        
        print("\n" + "=" * 60)
        
    except Exception as e:
        print(f"\n错误: {e}")
        import traceback
        traceback.print_exc()
    finally:
        # 停止所有进程
        if proxy_process.is_alive():
            proxy_process.terminate()
            proxy_process.join(timeout=2)
        if upstream_process.is_alive():
            upstream_process.terminate()
            upstream_process.join(timeout=2)

if __name__ == '__main__':
    multiprocessing.set_start_method('spawn')
    test_quick()
