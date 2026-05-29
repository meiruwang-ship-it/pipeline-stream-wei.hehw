# Standardization Local Mock

## Purpose

记录标准化模块在本地读代码、跑单测、做小范围验证时的现成入口。

## Existing Test Entrypoints

仓库里已有这几个测试类：

- `src/main/java/com/shopee/map/standardization/CoreTest.java`
- `src/main/java/com/shopee/map/standardization/PPHbaseTest.java`
- `src/main/java/com/shopee/map/standardization/StandardizationConfigTest.java`

它们更偏：

- `Core` 层逻辑验证
- HBase helper 验证
- 配置加载验证

## Useful Local Reading Targets

如果只是做本地定位，最值得先读的是：

- `StandardizationFlinkMainTH.java`
- `InputProcessFunction.java`
- `UnivasalOperator/DealMessageTypeAndSave.java`
- 某个目标国家的 `GetODSContent* / NerProcess* / FillPPSchema*`

## Mock Strategy

标准化模块依赖 Kafka、HBase、RGC、NER、向量与多张 mapping 表，所以真正全链路本地跑起来并不轻。

更现实的本地 mock 方式通常是：

1. 先固定一个 `InputMessage`
2. 只调目标国家的 `GetODSContent*`
3. 再看 `RgcProcess / NerProcess / FillPPSchema`
4. 需要时再单独 mock `PPHbase` 读写

## Config Switching

若只是验证配置加载：

- 使用 `standardizationConfigTestEnv.json`
- 确认入口里 `isTestEnv=true`

注意：

- `StandardizationConfig` 是单例
- 同一 JVM 里切换 test/prod 配置时要留意缓存影响

## Related Example Directory

仓库里已有：

- `examples/standardization-local-mock`

当前这个目录下现有脚本更偏 trace 分析，不是标准化主链路的端到端 mock harness。后续如果要补标准化本地回放，建议也放在这个目录下。
