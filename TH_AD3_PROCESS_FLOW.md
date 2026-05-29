# TH User 源 AD3 处理流程

本文档描述泰国（TH）User 源中 admin_division_3 (ad3) 的完整处理流程。

## 流程概览

```
InputMessage → GetODSContentTH → RgcProcess → NerProcessTH → FillPPSchemaTH → DealMessageTypeAndSave (包含 Filter)
```

## 详细流程

### 1. GetODSContentTH (获取 ODS 内容)
**文件**: `src/main/java/com/shopee/map/standardization/THProcess/GetODSContentTH.java`

**方法**: `processUser()`

**处理逻辑**:
- 从 ODS 原始数据中提取 `userOds.getDistrict()`
- 设置 `admin_division_3_ods` = `userOds.getDistrict()`
- 设置 `original_admin_division_3_ods` = `userOds.getDistrict()` (保留原始信息)

**关键代码** (第327行, 337行):
```java
userMap.put("admin_division_3_ods", userOds.getDistrict());
userMap.put("original_admin_division_3_ods", userOds.getDistrict());
```

**输出**: `Map<String, String>` 包含 `admin_division_3_ods` 和 `original_admin_division_3_ods`

---

### 2. RgcProcess (RGC 地理编码处理)
**文件**: `src/main/java/com/shopee/map/standardization/UnivasalOperator/RgcProcess.java`

**处理逻辑**:
- 根据坐标调用 RGC 服务获取行政区划信息
- 如果 RGC 返回了 division_level == 3 的数据，会设置 `admin_division_3_rgc`
- **注意**: 对于 User 源，RGC 的结果不会覆盖 ODS 中的 ad3

**输出**: `Map<String, String>` 可能包含 `admin_division_3_rgc`

---

### 3. NerProcessTH (NER 解析)
**文件**: `src/main/java/com/shopee/map/standardization/THProcess/NerProcessTH.java`

**处理逻辑**:
- 对原始地址进行 NER (Named Entity Recognition) 解析
- 从解析结果中提取可能的 `admin_division_3_parsed` 或 `subdistrict_parsed`
- **注意**: 对于 User 源，NER 解析的 ad3 不会用于最终填充

**输出**: `Map<String, String>` 可能包含 `admin_division_3_parsed` 或 `subdistrict_parsed`

---

### 4. FillPPSchemaTH (填充 PP Schema)
**文件**: `src/main/java/com/shopee/map/standardization/THProcess/FillPPSchemaTH.java`

**方法**: `processUser()`

**处理逻辑** (第448行):
```java
// User 源直接使用原始数据中的 admin_division_3_ods
pp.getAdmin_info().getAdmin_division().getAdmin_division_3()
    .setValue(address_component.get("admin_division_3_ods"));
```

**关键点**:
- **User 源**: 直接使用 `admin_division_3_ods`（原始数据自带的 district）
- **其他源**: 使用 `parsedField.get("admin_division_3")`（从解析工具获取）

**方法**: `getParsedField()`
- 如果 `use_parsing_tool = true`: 从 `admin_division_3_parsed` 获取
- 如果 `use_parsing_tool = false`: 从 `subdistrict_parsed` 获取

**输出**: `PPSchema` 对象，其中 `admin_division_3` 已设置

---

### 5. DealMessageTypeAndSave (处理消息类型并保存)
**文件**: `src/main/java/com/shopee/map/standardization/UnivasalOperator/DealMessageTypeAndSave.java`

**处理逻辑**:
- 调用 `filterTH.filter()` 进行数据过滤
- 在 `filterTH.is_admin_division_valid()` 中检查 ad3

---

### 6. FilterTH (数据过滤)
**文件**: `src/main/java/com/shopee/map/filter/filterTH.java`

**方法**: `is_admin_division_valid()`

**User 源 AD3 检查逻辑** (第90-97行):
```java
// 针对user源增加ad3必须在官方列表的检查
boolean ad3_flag = true;
if (User.equals(source_name)) {
    ad3_flag = isNotNull(admin3) && th_official_ad3.contains(admin3);
    if (!ad3_flag) {
        pp.getDebug_info().getHealth_check().add("ad3 error (user source) " + admin3);
    }
}
```

**检查规则**:
- User 源的 ad3 **必须**在 `th_official_ad3` 官方列表中
- 如果 ad3 不在官方列表中，会添加错误信息到 `health_check`
- 如果 ad3 检查失败，整个 filter 会返回 `false`，数据无法通过

**官方列表来源**:
- 文件: `src/main/resources/th_official_ad3.txt`
- 在 `filterUtils.java` 的静态初始化块中加载到 `th_official_ad3` Set

---

## 数据流向总结

### User 源 AD3 数据流:
```
ODS原始数据 (userOds.getDistrict())
    ↓
admin_division_3_ods (GetODSContentTH)
    ↓
admin_division_3_ods (保持不变，RgcProcess 和 NerProcessTH 不影响)
    ↓
pp.getAdmin_info().getAdmin_division().getAdmin_division_3() (FillPPSchemaTH)
    ↓
filterTH.is_admin_division_valid() 检查 (必须在 th_official_ad3 列表中)
```

### 其他源 AD3 数据流:
```
RGC 或 NER 解析结果
    ↓
admin_division_3_parsed 或 subdistrict_parsed
    ↓
parsedField.get("admin_division_3")
    ↓
pp.getAdmin_info().getAdmin_division().getAdmin_division_3()
```

---

## 关键修改点

### 1. GetODSContentTH.java (已修改)
- ✅ 添加了 `admin_division_3_ods` 字段
- ✅ 添加了 `original_admin_division_3_ods` 字段

### 2. FillPPSchemaTH.java (已修改)
- ✅ User 源改为直接使用 `admin_division_3_ods`，而不是解析后的结果

### 3. filterUtils.java (已修改)
- ✅ 添加了 `th_official_ad3` Set 集合
- ✅ 添加了从 `th_official_ad3.txt` 加载数据的逻辑

### 4. filterTH.java (已修改)
- ✅ 针对 User 源增加了 ad3 必须在官方列表的检查

---

## 相关文件

1. **GetODSContentTH.java**: 提取原始数据中的 ad3
2. **FillPPSchemaTH.java**: 填充 ad3 到 PPSchema
3. **filterTH.java**: 验证 ad3 是否在官方列表中
4. **filterUtils.java**: 加载官方 ad3 列表
5. **th_official_ad3.txt**: 官方 ad3 列表文件 (5883 行)

---

## 注意事项

1. **User 源的特殊性**: User 源的 ad3 直接来自原始数据，不经过解析工具处理
2. **官方列表验证**: User 源的 ad3 必须在 `th_official_ad3.txt` 中，否则会被过滤掉
3. **原始数据保存**: `original_admin_division_3_ods` 字段会保存原始数据，后续流程不会变更
4. **错误处理**: 如果 ad3 不在官方列表中，会在 `health_check` 中添加错误信息，并导致数据无法通过 filter

