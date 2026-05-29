# Hot Fix Operations

## Purpose
记录 `hot_fix` 数据从原始输入到可投递消息的建议操作流程。

## Scope
覆盖：
- 生成 `hot_fix` 外层消息
- 校验消息
- 试运行或发送到 Kafka

不覆盖：
- 生产凭据管理
- 下游 `control` / `fusion` 人工业务确认

## Recommended Flow
```text
raw hotfix input
  -> build hot_fix messages
  -> inspect success / failure outputs
  -> dry-run send validation
  -> send to test kafka
  -> verify access / standardization / control behavior
```

## Step 1: Build Messages
使用模板生成器：

```bash
python3 access_tools/hotfix/src/access_hotfix/hotfix_message_builder.py \
  --mode update \
  --region TH \
  --version 20260512-1700_hotfix \
  --input access_tools/hotfix/examples/raw_hotfix_update.jsonl \
  --success-output /tmp/hotfix_success.jsonl \
  --failure-output /tmp/hotfix_failure.jsonl
```

常见模式：
- `update`
- `delete`
- `address_std`
- `data_mining`
- `custom`

## Step 2: Inspect Failures
失败文件里会保留：
- `line_no`
- `mode`
- `error_codes`
- `raw_record`
- `payload_preview`

优先检查：
- `missing_index_id_for_update_or_delete`
- `no_active_hotfix_block`
- `missing_id_info_pp_id_for_polygon`

## Step 3: Dry-Run Send Validation
先做发送前校验：

```bash
python3 access_tools/hotfix/src/access_hotfix/send_hotfix_jsonl.py \
  --input /tmp/hotfix_success.jsonl \
  --dry-run
```

这个步骤会检查：
- `source == hot_fix`
- `region` 存在
- `version` 存在
- `content_str` 是合法 JSON 字符串

## Step 4: Send To Kafka
先发测试 topic：

```bash
python3 access_tools/hotfix/src/access_hotfix/send_hotfix_jsonl.py \
  --input /tmp/hotfix_success.jsonl \
  --topic map_poi_access_test \
  --bootstrap-servers "host1:9093,host2:9093,host3:9093"
```

建议：
- 先 `--limit 1` 或小批量试发
- 先 test，再 prod

## Step 5: Verify Runtime
发出后至少确认：
1. `access` 能正常解析
2. `ODSHotFix.process` 走到了预期分支
3. `standardization` 的 `messageType` 正确
4. `control` 对 update/delete 的关系读取正常

## Common Checks By Mode

### update
- `fix_type = 1`
- `hotfix_info` 不为空
- `index_id` 存在

### delete
- `fix_type = 2`
- `index_id` 存在
- 最好同时带 `id_info`

### address_std
- `address_info.index_id` 存在
- 行政区或 `zipcode` 有效

### data_mining
- `location_info.index_id`
- `lat`
- `lon`

## Related Docs
- [../modules/access/hot-fix.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/hot-fix.md)
- [../modules/access/hot-fix-onboarding-spec.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/hot-fix-onboarding-spec.md)
