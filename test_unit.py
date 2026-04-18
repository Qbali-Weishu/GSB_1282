"""
单元测试脚本
============
"""

import sys
import os
import json

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from reverse_proxy import (
    StreamingJSONArrayParser,
    CSVStreamConverter,
    CSVBooleanFormat,
    JSONParseError,
    DataFormatError,
    decode_bytes,
    COMMON_ENCODINGS
)


def test_json_parser_basic():
    """测试 1：基本 JSON 数组解析"""
    print("测试 1：基本 JSON 数组解析")
    
    parser = StreamingJSONArrayParser()
    json_data = '[{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}, {"id": 3, "name": "Charlie"}]'
    
    # 模拟流式输入
    chunk1 = json_data[:20]
    chunk2 = json_data[20:50]
    chunk3 = json_data[50:]
    
    objects = []
    objects.extend(parser.feed(chunk1))
    objects.extend(parser.feed(chunk2))
    objects.extend(parser.feed(chunk3))
    
    assert len(objects) == 3, f"期望 3 个对象，实际 {len(objects)}"
    assert objects[0]['id'] == 1
    assert objects[1]['name'] == 'Bob'
    assert parser.is_done()
    
    print("  ✓ 通过")
    return True


def test_json_parser_unicode():
    """测试 2：Unicode 转义字符"""
    print("测试 2：Unicode 转义字符")
    
    parser = StreamingJSONArrayParser()
    json_data = '[{"name": "\\u4e2d\\u6587"}, {"emoji": "\\ud83d\\ude00"}]'
    
    objects = parser.feed(json_data)
    
    assert len(objects) == 2
    assert objects[0]['name'] == '中文'
    assert objects[1]['emoji'] == '😀'
    
    print("  ✓ 通过")
    return True


def test_json_parser_error_position():
    """测试 3：JSON 解析错误位置"""
    print("测试 3：JSON 解析错误位置")
    
    parser = StreamingJSONArrayParser()
    invalid_json = '[{"id": 1, "name": "test}, {"id": 2}]'  # 缺少闭合引号，后面有有效数据
    
    try:
        parser.feed(invalid_json)
        parser.finalize()  # 强制检查
        print("  ✗ 失败：应该抛出 JSONParseError")
        return False
    except JSONParseError as e:
        print(f"  ✓ 正确抛出异常")
        print(f"    消息: {e.message}")
        print(f"    位置: {e.position} (行 {e.line}, 列 {e.column})")
        assert e.line > 0
        assert e.column > 0
        return True


def test_csv_converter_basic():
    """测试 4：基本 CSV 转换"""
    print("测试 4：基本 CSV 转换")
    
    converter = CSVStreamConverter()
    
    obj1 = {'id': 1, 'name': 'Alice', 'age': 25}
    obj2 = {'id': 2, 'name': 'Bob', 'age': 30}
    
    result1 = converter.convert(obj1)
    result2 = converter.convert(obj2)
    
    lines1 = result1.strip().split('\n')
    assert len(lines1) == 2
    
    header = lines1[0]
    assert 'id' in header and 'name' in header and 'age' in header
    
    fields = header.split(',')
    assert fields == ['id', 'name', 'age'], f"字段顺序错误: {fields}"
    
    lines2 = result2.strip().split('\n')
    assert len(lines2) == 1
    assert lines2[0] == '2,Bob,30'
    
    print("  ✓ 通过")
    return True


def test_csv_converter_rfc4180_escape():
    """测试 5：RFC 4180 转义"""
    print("测试 5：RFC 4180 转义")
    
    converter = CSVStreamConverter()
    
    obj = {
        'id': 1,
        'name_with_comma': 'Last, First',
        'name_with_quote': 'User "Test" Name',
        'name_with_newline': 'Line1\nLine2',
    }
    
    result = converter.convert(obj)
    
    # 验证可以用标准 csv 模块解析
    import csv
    import io
    
    reader = csv.reader(io.StringIO(result))
    parsed_rows = list(reader)
    
    assert len(parsed_rows) == 2
    
    header = parsed_rows[0]
    data = parsed_rows[1]
    
    name_with_comma_idx = header.index('name_with_comma')
    name_with_quote_idx = header.index('name_with_quote')
    
    assert data[name_with_comma_idx] == 'Last, First', f"逗号转义错误: {data[name_with_comma_idx]}"
    assert data[name_with_quote_idx] == 'User "Test" Name', f"双引号转义错误: {data[name_with_quote_idx]}"
    
    print("  ✓ 通过")
    return True


def test_csv_boolean_formats():
    """测试 6：CSV 布尔值格式配置"""
    print("测试 6：CSV 布尔值格式配置")
    
    # 测试默认格式 (true/false)
    converter1 = CSVStreamConverter()
    result1 = converter1.convert({'id': 1, 'active': True, 'inactive': False})
    
    import csv
    import io
    
    reader1 = csv.reader(io.StringIO(result1))
    rows1 = list(reader1)
    data1 = rows1[1]
    active_idx = rows1[0].index('active')
    inactive_idx = rows1[0].index('inactive')
    
    assert data1[active_idx] == 'true', f"默认 true 格式错误: {data1[active_idx]}"
    assert data1[inactive_idx] == 'false', f"默认 false 格式错误: {data1[inactive_idx]}"
    print("  ✓ 默认格式 (true/false): 通过")
    
    # 测试整数格式 (1/0)
    converter2 = CSVStreamConverter(bool_format=(CSVBooleanFormat.TRUE_INT, CSVBooleanFormat.FALSE_INT))
    result2 = converter2.convert({'id': 1, 'active': True, 'inactive': False})
    
    reader2 = csv.reader(io.StringIO(result2))
    rows2 = list(reader2)
    data2 = rows2[1]
    
    assert data2[active_idx] == '1', f"整数 1 格式错误: {data2[active_idx]}"
    assert data2[inactive_idx] == '0', f"整数 0 格式错误: {data2[inactive_idx]}"
    print("  ✓ 整数格式 (1/0): 通过")
    
    # 测试大写格式 (True/False)
    converter3 = CSVStreamConverter(bool_format=(CSVBooleanFormat.TRUE_UPPER, CSVBooleanFormat.FALSE_UPPER))
    result3 = converter3.convert({'id': 1, 'active': True, 'inactive': False})
    
    reader3 = csv.reader(io.StringIO(result3))
    rows3 = list(reader3)
    data3 = rows3[1]
    
    assert data3[active_idx] == 'True', f"大写 True 格式错误: {data3[active_idx]}"
    assert data3[inactive_idx] == 'False', f"大写 False 格式错误: {data3[inactive_idx]}"
    print("  ✓ 大写格式 (True/False): 通过")
    
    return True


def test_encoding_detection():
    """测试 7：编码检测与解码"""
    print("测试 7：编码检测与解码")
    
    # 测试 UTF-8
    utf8_text = '你好世界 Hello World'
    utf8_bytes = utf8_text.encode('utf-8')
    decoded = decode_bytes(utf8_bytes)
    assert decoded == utf8_text, f"UTF-8 解码错误: {decoded}"
    print("  ✓ UTF-8 编码: 通过")
    
    # 测试 GBK
    gbk_text = '中文测试 GBK'
    gbk_bytes = gbk_text.encode('gbk')
    decoded = decode_bytes(gbk_bytes)
    assert decoded == gbk_text, f"GBK 解码错误: {decoded}"
    print("  ✓ GBK 编码: 通过")
    
    # 测试 GB2312
    gb2312_text = '简体中文'
    gb2312_bytes = gb2312_text.encode('gb2312')
    decoded = decode_bytes(gb2312_bytes)
    assert decoded == gb2312_text, f"GB2312 解码错误: {decoded}"
    print("  ✓ GB2312 编码: 通过")
    
    # 打印支持的编码列表
    print(f"  支持的编码顺序: {COMMON_ENCODINGS}")
    
    return True


def test_json_parser_edge_cases():
    """测试 8：JSON 解析边界情况"""
    print("测试 8：JSON 解析边界情况")
    
    # 测试空数组
    parser = StreamingJSONArrayParser()
    objects = parser.feed('[]')
    assert len(objects) == 0
    assert parser.is_done()
    print("  空数组: ✓ 通过")
    
    # 测试单个对象
    parser = StreamingJSONArrayParser()
    objects = parser.feed('[{"id": 1}]')
    assert len(objects) == 1
    assert parser.is_done()
    print("  单个对象: ✓ 通过")
    
    # 测试带空白的 JSON
    parser = StreamingJSONArrayParser()
    objects = parser.feed('  [  \n  {"id": 1}  ,  \n  {"id": 2}  ]  ')
    assert len(objects) == 2
    assert parser.is_done()
    print("  带空白的 JSON: ✓ 通过")
    
    # 测试布尔值和 null
    parser = StreamingJSONArrayParser()
    objects = parser.feed('[{"active": true, "inactive": false, "nothing": null}]')
    assert len(objects) == 1
    assert objects[0]['active'] == True
    assert objects[0]['inactive'] == False
    assert objects[0]['nothing'] == None
    print("  布尔值和 null: ✓ 通过")
    
    # 测试数字类型
    parser = StreamingJSONArrayParser()
    objects = parser.feed('[{"int": 42, "float": 3.14, "negative": -100}]')
    assert len(objects) == 1
    assert objects[0]['int'] == 42
    assert isinstance(objects[0]['float'], float)
    print("  数字类型: ✓ 通过")
    
    # 测试大对象（验证没有硬性缓冲区限制）
    parser = StreamingJSONArrayParser()
    
    # 创建一个包含长字符串的对象
    long_string = 'x' * 100000  # 100KB 字符串
    big_obj = {'id': 1, 'data': long_string}
    big_json = f'[{json.dumps(big_obj)}]'
    
    objects = parser.feed(big_json)
    assert len(objects) == 1
    assert objects[0]['id'] == 1
    assert len(objects[0]['data']) == 100000
    assert parser.is_done()
    print("  大对象 (100KB 字符串): ✓ 通过")
    
    return True


def test_nested_object_handling():
    """测试 9：嵌套对象处理"""
    print("测试 9：嵌套对象处理")
    
    # 测试默认行为：抛出错误
    converter = CSVStreamConverter(flatten_nested=False)
    
    nested_obj = {
        'id': 1,
        'name': 'Test',
        'address': {
            'street': '123 Main St',
            'city': 'Beijing'
        }
    }
    
    try:
        converter.convert(nested_obj)
        print("  ✗ 失败：应该抛出 DataFormatError")
        return False
    except DataFormatError as e:
        print(f"  ✓ 正确抛出异常: {e.message}")
    
    # 测试展开模式
    converter2 = CSVStreamConverter(flatten_nested=True)
    result = converter2.convert(nested_obj)
    
    import csv
    import io
    
    reader = csv.reader(io.StringIO(result))
    rows = list(reader)
    header = rows[0]
    
    # 检查是否有展开的字段
    assert 'address.street' in header or 'address' in header, "嵌套字段没有展开"
    print("  ✓ 展开模式: 通过")
    
    return True


def run_all_tests():
    """运行所有测试"""
    print("=" * 60)
    print("单元测试")
    print("=" * 60)
    
    tests = [
        ("基本 JSON 数组解析", test_json_parser_basic),
        ("Unicode 转义字符", test_json_parser_unicode),
        ("JSON 解析错误位置", test_json_parser_error_position),
        ("基本 CSV 转换", test_csv_converter_basic),
        ("RFC 4180 转义", test_csv_converter_rfc4180_escape),
        ("CSV 布尔值格式配置", test_csv_boolean_formats),
        ("编码检测与解码", test_encoding_detection),
        ("JSON 解析边界情况", test_json_parser_edge_cases),
        ("嵌套对象处理", test_nested_object_handling),
    ]
    
    passed = 0
    failed = 0
    
    for name, test_func in tests:
        print(f"\n{name}")
        print("-" * 40)
        try:
            if test_func():
                passed += 1
            else:
                failed += 1
        except Exception as e:
            import traceback
            traceback.print_exc()
            print(f"  ✗ 异常: {e}")
            failed += 1
    
    print("\n" + "=" * 60)
    print("测试汇总")
    print("=" * 60)
    print(f"通过: {passed}/{len(tests)}")
    print(f"失败: {failed}/{len(tests)}")
    
    if failed == 0:
        print("\n✓ 所有单元测试通过！")
    else:
        print("\n✗ 部分单元测试失败")
    
    return failed == 0


if __name__ == '__main__':
    run_all_tests()
