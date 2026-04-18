"""
单元测试脚本
============

测试关键组件：
1. StreamingJSONArrayParser - 流式 JSON 解析器
2. CSVStreamConverter - CSV 流式转换器
3. 错误处理
"""

import sys
import os

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from reverse_proxy import (
    StreamingJSONArrayParser,
    CSVStreamConverter,
    JSONParseError,
    DataFormatError
)


def test_json_parser_basic():
    """测试 1：基本 JSON 数组解析"""
    print("测试 1：基本 JSON 数组解析")
    
    parser = StreamingJSONArrayParser()
    
    # 测试数据
    json_data = '[{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}, {"id": 3, "name": "Charlie"}]'
    
    # 模拟流式输入（分块）
    chunk1 = json_data[:20]  # '[{"id": 1, "name": "A'
    chunk2 = json_data[20:50]  # 'lice"}, {"id": 2, "name'
    chunk3 = json_data[50:]  # ': "Bob"}, {"id": 3, "name": "Charlie"}]'
    
    objects = []
    
    # 分块 feed
    objects.extend(parser.feed(chunk1))
    objects.extend(parser.feed(chunk2))
    objects.extend(parser.feed(chunk3))
    
    # 验证
    assert len(objects) == 3, f"期望 3 个对象，实际 {len(objects)}"
    assert objects[0]['id'] == 1
    assert objects[1]['name'] == 'Bob'
    assert objects[2]['name'] == 'Charlie'
    assert parser.is_done(), "解析应该完成"
    assert parser.get_object_count() == 3
    
    print("  ✓ 通过")
    return True


def test_json_parser_unicode():
    """测试 2：Unicode 转义字符"""
    print("测试 2：Unicode 转义字符")
    
    parser = StreamingJSONArrayParser()
    
    # 包含 Unicode 转义的 JSON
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
    
    # 无效的 JSON：缺少闭合引号
    invalid_json = '[{"id": 1, "name": "test}, {"id": 2}]'
    
    try:
        parser.feed(invalid_json)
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
    
    # 测试对象
    obj1 = {'id': 1, 'name': 'Alice', 'age': 25}
    obj2 = {'id': 2, 'name': 'Bob', 'age': 30}
    obj3 = {'id': 3, 'name': 'Charlie', 'age': 35}
    
    # 转换
    result1 = converter.convert(obj1)
    result2 = converter.convert(obj2)
    result3 = converter.convert(obj3)
    
    # 验证
    # 第一个结果应该包含表头
    lines1 = result1.strip().split('\n')
    assert len(lines1) == 2, f"期望 2 行（表头 + 数据），实际 {len(lines1)}"
    
    header = lines1[0]
    assert 'id' in header
    assert 'name' in header
    assert 'age' in header
    
    # 字段顺序应该固定
    fields = header.split(',')
    assert fields == ['id', 'name', 'age'], f"字段顺序错误: {fields}"
    
    # 验证数据行
    lines2 = result2.strip().split('\n')
    assert len(lines2) == 1, f"期望 1 行数据，实际 {len(lines2)}"
    assert lines2[0] == '2,Bob,30', f"期望 '2,Bob,30'，实际 '{lines2[0]}'"
    
    print("  ✓ 通过")
    return True


def test_csv_converter_rfc4180_escape():
    """测试 5：RFC 4180 转义"""
    print("测试 5：RFC 4180 转义")
    
    converter = CSVStreamConverter()
    
    # 包含特殊字符的对象
    obj = {
        'id': 1,
        'name_with_comma': 'Last, First',
        'name_with_quote': 'User "Test" Name',
        'name_with_newline': 'Line1\nLine2',
        'normal': 'Normal Value'
    }
    
    result = converter.convert(obj)
    lines = result.strip().split('\n')
    
    print(f"  原始对象: {obj}")
    print(f"  CSV 输出:")
    for i, line in enumerate(lines):
        print(f"    行 {i+1}: {line}")
    
    # 验证可以用标准 csv 模块解析
    import csv
    import io
    
    reader = csv.reader(io.StringIO(result))
    parsed_rows = list(reader)
    
    assert len(parsed_rows) == 2, f"期望 2 行，实际 {len(parsed_rows)}"
    
    header = parsed_rows[0]
    data = parsed_rows[1]
    
    # 验证解析后的值
    name_with_comma_idx = header.index('name_with_comma')
    name_with_quote_idx = header.index('name_with_quote')
    
    assert data[name_with_comma_idx] == 'Last, First', f"逗号转义错误: {data[name_with_comma_idx]}"
    assert data[name_with_quote_idx] == 'User "Test" Name', f"双引号转义错误: {data[name_with_quote_idx]}"
    
    print("  ✓ 通过")
    return True


def test_csv_converter_nested_object():
    """测试 6：嵌套对象错误处理"""
    print("测试 6：嵌套对象错误处理")
    
    converter = CSVStreamConverter(flatten_nested=False)
    
    # 包含嵌套对象的 JSON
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
        return True


def test_csv_converter_flatten_nested():
    """测试 7：嵌套对象展开"""
    print("测试 7：嵌套对象展开")
    
    converter = CSVStreamConverter(flatten_nested=True)
    
    # 包含嵌套对象的 JSON
    nested_obj = {
        'id': 1,
        'name': 'Test',
        'address': {
            'street': '123 Main St',
            'city': 'Beijing',
            'geo': {
                'lat': 39.9042,
                'lng': 116.4074
            }
        },
        'tags': ['tag1', 'tag2']
    }
    
    result = converter.convert(nested_obj)
    
    print(f"  展开后的 CSV:")
    for i, line in enumerate(result.strip().split('\n')):
        print(f"    行 {i+1}: {line}")
    
    # 验证可以用标准 csv 模块解析
    import csv
    import io
    
    reader = csv.reader(io.StringIO(result))
    parsed_rows = list(reader)
    
    header = parsed_rows[0]
    
    # 检查是否有展开的字段
    assert 'address.street' in header or 'address' in header, "嵌套字段没有展开"
    
    print("  ✓ 通过")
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
    objects = parser.feed('[{"int": 42, "float": 3.14, "negative": -100, "scientific": 1e10}]')
    assert len(objects) == 1
    assert objects[0]['int'] == 42
    assert isinstance(objects[0]['float'], float)
    print("  数字类型: ✓ 通过")
    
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
        ("嵌套对象错误处理", test_csv_converter_nested_object),
        ("嵌套对象展开", test_csv_converter_flatten_nested),
        ("JSON 解析边界情况", test_json_parser_edge_cases),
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
