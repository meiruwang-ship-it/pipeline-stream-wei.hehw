# Access Producer

## Purpose
将预处理后的结果发送到 `access` Kafka，作为 `access` Flink 的正式输入。

## Suggested Responsibilities
- 读取预处理产物
- 序列化消息体
- 写入 Kafka topic
- 处理重试、回放和失败记录

## Layout
- `src/access_producer/`: Python 包源码
- `configs/`: producer 配置和 topic 参数
- `examples/`: 示例消息
- `tests/`: 单元测试和集成测试

## Entrypoint
建议将主入口收敛到 `src/access_producer/main.py`。
