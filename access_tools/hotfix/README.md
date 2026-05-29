# Access Hotfix Tools

## Purpose
`access_tools/hotfix` 用于构建和校验 `hot_fix` 接入消息，不走普通 `preprocess -> producer` 模式。

## Typical Responsibilities
- 将原始热修输入映射为 `hot_fix` Kafka 外层消息
- 校验 `HotFixOdsSchema` 关键字段
- 输出成功消息与失败消息

## Built-in Modes
- `update`: 真正的 `hot_fix_update`
- `delete`: 真正的 `hot_fix_delete`
- `address_std`: 通过 hotfix 入口触发 `address_std` / `zipcode_std`
- `data_mining`: 通过 hotfix 入口触发 `data_mining`
- `custom`: 自定义映射

## Example
```bash
python3 access_tools/hotfix/src/access_hotfix/hotfix_message_builder.py \
  --mode update \
  --region TH \
  --version 20260512-1500_hotfix \
  --input access_tools/hotfix/examples/raw_hotfix_update.jsonl \
  --success-output /tmp/hotfix_success.jsonl \
  --failure-output /tmp/hotfix_failure.jsonl
```

发送或 dry-run 校验：

```bash
python3 access_tools/hotfix/src/access_hotfix/send_hotfix_jsonl.py \
  --input /tmp/hotfix_success.jsonl \
  --dry-run
```

## Layout
- `src/access_hotfix/`: Python 包源码
- `configs/`: 字段映射和运行参数
- `examples/`: 输入输出样例
- `tests/`: 单测和校验

## Relationship To Docs
- 文档入口见 [docs/modules/access/hot-fix-onboarding-spec.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/hot-fix-onboarding-spec.md)
