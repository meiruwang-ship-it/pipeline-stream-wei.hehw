# Access Preprocess

## Purpose
离线预处理上游原始数据，为 `access` Kafka 投递准备统一、可消费的中间结果。

## Suggested Responsibilities
- 读取原始文件或上游导出数据
- 清洗、补齐、映射字段
- 输出标准中间格式
- 生成供 producer 投递的产物

## Layout
- `src/access_preprocess/`: Python 包源码
- `configs/`: 作业参数和环境配置
- `examples/`: 示例输入输出
- `tests/`: 单元测试和回归用例

## Entrypoint
建议将主入口收敛到 `src/access_preprocess/main.py`。
