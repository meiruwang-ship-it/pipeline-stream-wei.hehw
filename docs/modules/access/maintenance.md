# Access Maintenance

## Purpose
固定 `access` 接入文档和 catalog 的维护流程，避免脚本改了但文档和 manifest 漂移。

## When To Run
在以下任一场景后执行维护流程：
- 新增 preprocess 脚本
- 删除、移动或重命名 preprocess 脚本
- 新增 routine producer
- 新增 non-routine producer
- 删除或重命名 producer 脚本
- 某个 `region/source` 从临时接入转为正式接入

## Required Commands
```bash
python3 access_tools/generate_access_catalog.py
python3 access_tools/validate_access_catalog.py
```

## What They Do

### Generator
`access_tools/generate_access_catalog.py` 会根据仓库当前真实文件状态刷新：
- `docs/modules/access/access-manifest.yaml`
- `docs/modules/access/coverage-matrix.md`

### Validator
`access_tools/validate_access_catalog.py` 会检查：
- manifest 中记录的脚本路径是否存在
- `README.md` 是否包含关键入口
- 文档引用的脚本路径是否存在
- generator 脚本本身是否存在

## Suggested Commit Order
1. 修改或新增接入脚本
2. 运行 generator
3. 运行 validator
4. 检查生成结果是否符合预期
5. 再提交代码和文档

## Failure Handling

### If generator output looks wrong
- 先检查脚本命名是否符合规范
- 再检查脚本是否放在预期目录
- 再决定是否需要扩展 generator 识别规则

### If validator fails
- 优先修 manifest 路径漂移
- 再修 README 入口缺失
- 最后修文档里的旧脚本引用

## Naming Baseline
- preprocess: `<region>_<source>_preprocess_insert.py`
- routine producer: `<region>_routine_send_access_kafka.py`
- non-routine producer: `<region>_send_access_kafka.py`

## Related Files
- [access-manifest.yaml](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/access-manifest.yaml)
- [coverage-matrix.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/coverage-matrix.md)
- [../../access_tools/generate_access_catalog.py](/Users/wei.hehw/cursor/pipeline-stream/access_tools/generate_access_catalog.py)
- [../../access_tools/validate_access_catalog.py](/Users/wei.hehw/cursor/pipeline-stream/access_tools/validate_access_catalog.py)
