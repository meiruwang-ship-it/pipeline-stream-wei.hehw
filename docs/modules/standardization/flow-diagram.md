# Standardization Flow Diagram

## Purpose

用图而不是文字快速说明 `standardization` 的四条主要处理路径：

- normal standardization
- hot-fix
- operation
- risk

## Main Standardization Job

```mermaid
flowchart TD
    A[Kafka high / mid / low / std_extent] --> B[InputProcessFunction]
    B --> C[Init HBase in StandardizationFlinkMainTH]
    C --> D{messageType split}

    D -->|hot_fix_new / update / delete| E[HotFix]
    D -->|merge / split / multi_merge ...| F[Operation]
    D -->|normal| G{region split}

    G --> ID[ID flow]
    G --> TH[TH flow]
    G --> VN[VN flow]
    G --> PH[PH flow]
    G --> MY[MY flow]
    G --> BR[BR flow]
    G --> TW[TW flow]
    G --> SG[SG flow]
    G --> PHR[PH_RISK in main job]

    ID --> U1[union stdStream]
    TH --> U1
    VN --> U1
    PH --> U1
    MY --> U1
    BR --> U1
    TW --> U1
    SG --> U1
    PHR --> U1
    E --> U1
    F --> U1

    U1 --> O1[OutputKafkaProcessFunction by priority]
    O1 --> KH[high Kafka]
    O1 --> KM[mid Kafka]
    O1 --> KL[low Kafka]
    O1 --> KE1[std_extent Kafka]
    O1 --> KE2[agg_extent Kafka]
```

## Normal Country Flow Pattern

```mermaid
flowchart LR
    A[InputMessage] --> B[GetODSContent*]
    B --> C[RgcProcess]
    C --> D[NerProcess*]
    D --> E[StandarlizeComponents* or direct FillPPSchema]
    E --> F[FillPPSchema*]
    F --> G[VectorGen optional]
    G --> H[DealMessageTypeAndSave]
    H --> I[MQSchema / StdMQSchema]
```

说明：

- `TH` 没有独立 `StandarlizeComponentsTH`
- `BR / TW / SG` 当前主链路不接 `VectorGen`
- `PH_RISK` 在主作业里是一个特殊分支，但不是完整 risk 作业

## Hot-Fix And Operation Split

```mermaid
flowchart TD
    A[InputMessage] --> B{messageType}
    B -->|hot_fix_new / hot_fix_update / hot_fix_delete| C[HotFix.flatMap]
    B -->|merge / split / split_specified_cluster / split_independent_cluster / split_no_reverse / multi_merge| D[Operation.flatMap]

    C --> C1[read ODS / read HBase / build PPSchema]
    C1 --> C2[Filter optional]
    C2 --> C3[put PP + put ODS-PP mapping]
    C3 --> C4[output MQSchema]

    D --> D1[read ODS]
    D1 --> D2[parse OperationOdsSchema]
    D2 --> D3[build operation MQSchema]
```

## Risk Standardization Job

```mermaid
flowchart TD
    A[Risk Kafka input] --> B[InputProcessFunction riskLabel]
    B --> C[Init HBase in RiskStandardization]
    C --> D{risk region split}

    D --> THR[TH_RISK]
    D --> IDR[ID_RISK]
    D --> VNR[VN_RISK]
    D --> IDRS[ID_RISK_SELLER]

    THR --> T1[GetODSContentTH -> NerProcessTH -> FillPPSchemaTH]
    IDR --> T2[GetODSContentID -> NerProcessID -> StandarlizeComponentsID -> FillPPSchemaID]
    VNR --> T3[GetODSContentVN -> NerProcessVN -> StandarlizeComponentsVN -> FillPPSchemaVN]
    IDRS --> T4[GetODSContentID -> NerProcessID -> StandarlizeComponentsID -> FillPPSchemaID]

    T1 --> X[TransformPPSchema]
    T2 --> X
    T3 --> X
    T4 --> X

    X --> Y[risk output Kafka]
```

## Fast Reading Tips

- 如果你在查“这条数据为什么没进普通国家流水线”，先看 `messageType split`
- 如果你在查“某国家是不是应该有 `StandarlizeComponents*`”，先看 `processing-matrix.md`
- 如果你在查“为什么 risk 输出长得和普通 std 不一样”，直接看 `Risk Standardization Job` 这张图
