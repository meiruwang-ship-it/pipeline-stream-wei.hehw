# Fmt Pfmt Rules

## Purpose

整理标准化里不同国家 `formatted_address` 和 `partial_formatted_address` 的生成规则。

这页重点回答：

1. 各国家 `fmt / pfmt` 初始是怎么拼出来的
2. `pfmt` 和 `fmt` 的差异是什么
3. 哪些国家会在生成后继续二次改写
4. `use_address_as_fmt` 这类强制覆盖什么时候生效

主要代码来源：

- `src/main/java/com/shopee/map/standardization/UnivasalOperator/GenerateFmt.java`
- 各国 `FillPPSchema*`

## Common Model

大多数国家都不是手写字符串，而是：

```text
raw/source fields
  -> parsed address_component + admin_info + poi_info
  -> GenerateFmt.generateFmt(pp)
  -> write formatted_address / partial_formatted_address
  -> optional country-specific rewrite
```

共同特点：

- `pfmt` 一般表示“更偏局部地址主体”，通常不带国家，且相比 `fmt` 会少带一部分行政区层级字段、zipcode 或其他尾部信息
- `fmt` 一般表示“更完整的地址”，通常会比 `pfmt` 多带更完整的行政区层级字段、zipcode、国家名或固定地区名
- 多数国家先调用 `GenerateFmt.generateFmt(pp)`，再把 `addresses.f0/f1` 写回 PP

## Common Override Rule

路径：

- `GenerateFmt.updatePpAddress`

适用国家：

- `ID`
- `TH`
- `VN`
- `PH`
- `MY`
- `BR`
- `TW`
- `SG`

触发条件：

- `address_component.use_address_as_fmt = yes`

效果：

- `formatted_address` 被强制改成 `raw_address`
- `partial_formatted_address` 从 `raw_address` 中截取 admin 前面的部分
- 会写 `extra_info.use_addresss_as_fmt = yes`

按国家选取的 admin 截断锚点不一样：

| Region | adminToFind 规则 |
| --- | --- |
| `TH` | 优先 `ad2` |
| `VN` | 优先 `ad3`，空则 `ad2` |
| `PH` | 优先 `ad4`，再 `ad3`，再 `ad2` |
| `MY` | 优先 `ad4`，再 `ad3`，再 `zipcode`，再 `ad2` |
| `ID` | 优先 `ad3`，空则 `ad2` |
| `BR` | `ad2` |
| `SG` | 固定 `Singapore` |

## Country Rules

## ID

生成函数：

- `GenerateFmt.generateFmtID`

### Initial composition

`pfmt` 拼接顺序：

1. `poi_name`
2. `jalan + jalan_number`
3. `gang + gang_number`
4. `Blok {block}`
5. `No. {house_number}`
6. `RT.{rt}/RW.{rw}`
7. `admin_division_5`
8. `admin_division_4`

`fmt` 在 `pfmt` 基础上继续加：

9. `admin_division_3`
10. `admin_division_2`
11. `admin_division_1 + zipcode`
12. `Indonesia`

分隔符：

- 主体字段之间用 `", "` 连接
- `jalan/gang/block/no.` 在 street 主体内部用空格拼

### Notable formatting details

- `jalan` 由 `street_1 name + number` 组成
- `gang` 由 `street_2 name + number` 组成
- `rt/rw` 规则是 `RT.x/RW.y`
- `zipcode` 直接拼在 `admin_division_1` 后面

### Post-generation rewrites

- `updateZipcode` 更新 zipcode 后，会重新生成 `fmt/pfmt`
- 命中 `id_llm_fmt_table` 后，可直接覆盖 `fmt/pfmt`
- `poi_filter` 命中过滤规则时，也可能更新 `fmt/pfmt`
- `use_address_as_fmt=yes` 时，最终以 `raw_address` 为准

## TH

生成函数：

- `GenerateFmt.generateFmtTH`

### Initial composition

`pfmt` 拼接顺序：

1. `poi`
2. `house_number`
3. `room_number`
4. `floor_number`
5. `building_number`
6. `village`
7. `trok`
8. `soi`
9. `yaek`
10. `road`
11. `ad3`

`fmt` 在 `pfmt` 基础上继续加：

12. `ad2`
13. `ad1`
14. `zipcode`
15. `ประเทศไทย`

分隔符：

- 全部用空格连接，不是逗号

### Notable formatting details

- `village = area_1_number + " " + area_1`
- `street_1/2/3/4` 分别映射到 `road / soi / yaek / trok`
- TH 的 `fmt/pfmt` 风格明显更接近连续自然语言地址

### Post-generation rewrites

- `updateAdmin3` 修正 ad3 后会重算 `fmt/pfmt`
- zipcode 标准化后可能重算 `fmt/pfmt`
- `use_address_as_fmt=yes` 时会强制覆盖

## VN

生成函数：

- `GenerateFmt.generateFmtVN`

### Initial composition

`pfmt` 拼接顺序：

1. `room_number + floor_number`
2. `building_number`
3. `poi`
4. `house_number + block + lot` 或 `house_number + lot`
5. `alley + street`
6. `group + neighborhood`

`fmt` 在 `pfmt` 基础上继续加：

7. `ad3`
8. `ad2`
9. `zipcode + ad1`
10. `Việt Nam`

分隔符：

- 用 `", "` 连接

### Notable formatting details

- `street_2` 被当成 `alley`
- HERE source 如果 street number 和 house number 重复，会改用纯 `street_name` 避免重复
- `group_neighborhood = group + " " + neighborhood`
- 如果 `pfmt` 为空且 `extra_info.describe` 非空，会用 `describe` 顶上 `pfmt`

### Post-generation rewrites

- `vn_fmt_admin_mapping_table` 命中后会更新 `fmt/pfmt`
- `admin_3_to_2` 这类逻辑会在 admin 降级后重算 `fmt/pfmt`
- std-address mapping 也可能更新 `fmt/pfmt`
- `use_address_as_fmt=yes` 时会强制覆盖

## PH

生成函数：

- `GenerateFmt.generateFmtPH`

### Initial composition

`pfmt` 拼接顺序：

1. `room_number + floor_number`
2. `poiName`
3. `area_4 + houseNumber + street_1`
4. `area_3 + area_2 + area_1`

`fmt` 在 `pfmt` 基础上继续加：

5. `ad4`
6. `ad3`
7. `ad2`
8. `zipcode + ad1`
9. `Philippines`

分隔符：

- 用 `", "` 连接

### Notable formatting details

- 正式版 `pfmt` 不包含 `ad4`
- 如果 `extra_info.is_desc=true` 且 `desc_detail` 非空，会把 describe 包成括号追加到 `pfmt`，并同步改 `fmt`

### Post-generation rewrites

- admin 标准化后会重算并记录 `admin_std_update_fmt/pfmt`
- NER describe 逻辑命中时会重算并记录 `ner_describe_update_fmt/pfmt`
- admin->zipcode mapping 命中时会重算并记录 `admin_zipcode_mapping_update_fmt/pfmt`
- `use_address_as_fmt=yes` 时会强制覆盖

## MY

生成函数：

- `GenerateFmt.generateFmtMY`

### Initial composition

`pfmt` 拼接顺序：

1. `poi`
2. `area_1-floor_number-room_number`
3. `house_number`
4. `street_2`
5. `street_1`
6. `ad5`

`fmt` 在 `pfmt` 基础上继续加：

7. `ad4`
8. `zipcode`
9. `ad3`
10. `ad2`
11. `ad1`
12. `Malaysia`

分隔符：

- 用 `", "` 连接
- `area_1-floor-room` 内部用 `"-"` 连接

### Notable formatting details

- `street_2` 在 `street_1` 前面
- `area_1`, `floor`, `room` 会先压成一个局部组件

### Post-generation rewrites

- 各类 source 在补齐 `house_number/building_number/street` 后都会重新走 `GenerateFmt`
- `use_address_as_fmt=yes` 时会强制覆盖

## BR

生成函数：

- `GenerateFmt.generateFmtBR`

### Initial composition

`pfmt` 拼接顺序：

1. `poi_name`
2. `street`
3. `house_number`
4. `building_number-floor_number-ad3`

`fmt` 在 `pfmt` 基础上继续加：

5. `ad2-ad1`
6. `zipcode`
7. `Brasil`

分隔符：

- 主字段之间用 `", "` 连接
- `building/floor/ad3` 内部用 `"-"` 连接
- `ad2-ad1` 之间用 `"-"` 连接

### Notable formatting details

- `ad3` 直接参与 `pfmt`
- BR 的 `pfmt` 很容易被后续 mapping table 改写

### Post-generation rewrites

- std-address mapping 可直接改 `pfmt`，并通过替换旧 `pfmt` 方式改 `fmt`
- mapping 可能保留或替换 ad3
- zipcode 标准化后也可能触发重算
- `use_address_as_fmt=yes` 时会强制覆盖

## TW

生成函数：

- `GenerateFmt.generateFmtTW`

### Initial composition

`pfmt` 拼接顺序：

1. `area_1`
2. `area_2`
3. `street_1`
4. `area_3`
5. `street_2`
6. `street_3`
7. `street_4`
8. `house_number`
9. `building_number`
10. `floor_number`
11. `room_number` 或 `之{room_number}`
12. `(poi_name)`

`fmt` 在 `pfmt` 基础上继续加：

13. `zipcode`
14. `ad1`
15. `ad2`
16. `pfmt`

分隔符：

- 几乎全部直接无分隔拼接
- `zipcode` 和后面的 `ad1/ad2` 之间有空格

### Notable formatting details

- `room_number` 如果是纯数字或中文数字，会格式化成 `之{room_number}`
- `poi_name` 不是逗号拼进去，而是包成括号 `(poi_name)`

### Post-generation rewrites

- `use_address_as_fmt=yes` 时会强制覆盖
- zipcode 本身在更早阶段会先去 `-`

## SG

生成函数：

- `GenerateFmt.generateFmtSG`

### Initial composition

`pfmt` 拼接顺序：

1. `poi_name`
2. `building_number`
3. `street_1`
4. `#floor-room` 或仅 `room_number`

`fmt` 在 `pfmt` 基础上继续加：

5. `Singapore`
6. `zipcode`

分隔符：

- `poi`, `building`, `street` 之间主要用逗号和空格
- `floor/room` 用 `#floor-room`

### Notable formatting details

- `pfmt` 不带 `Singapore` 和 `zipcode`
- 如果 `pfmt` 最后是逗号，会做一次去尾逗号
- official zipcode source 会把 `blk_no` 先放进 `building_number`

### Post-generation rewrites

- `use_address_as_fmt=yes` 时会强制覆盖
- zipcode 过滤逻辑可能重算 `fmt/pfmt`
- official zipcode source 还会有专门的 `street / blk_no / building` 组装路径

## Cross-Country Comparison

| Region | `pfmt` 风格 | `fmt` 比 `pfmt` 多什么 | 分隔风格 |
| --- | --- | --- | --- |
| `ID` | 局部地址 + RT/RW + 部分行政区字段 | 更多行政区字段 + zipcode + country | 逗号分块，局部空格 |
| `TH` | 从房号一路到 `ad3` | `ad2 + ad1 + zipcode + country` | 全空格 |
| `VN` | 局部地址主体 | `ad3 + ad2 + zipcode ad1 + country` | 逗号分块 |
| `PH` | 房间/POI/house/area | `ad4 + ad3 + ad2 + zipcode ad1 + country` | 逗号分块 |
| `MY` | POI + 局部 street/house + `ad5` | `ad4 + zipcode + ad3 + ad2 + ad1 + country` | 逗号分块 |
| `BR` | POI + street + house + building-floor-ad3 | `ad2-ad1 + zipcode + country` | 逗号分块，局部连字符 |
| `TW` | 几乎整段连续汉字地址 | `zipcode + ad1 + ad2 + pfmt` | 直连为主 |
| `SG` | POI + building + street + floor-room | `Singapore + zipcode` | 逗号/空格混合 |

## High-Risk Rewrite Points

这些场景最容易让“初始拼接规则”和“最终 fmt/pfmt”不一致：

- `use_address_as_fmt = yes`
- `ID` 的 zipcode std / `id_llm_fmt_table` / poi filter
- `TH` 的 ad3 修正和 zipcode std
- `VN` 的 fmt-admin mapping / admin 降级 / std-address mapping
- `PH` 的 admin zipcode mapping / describe 追加
- `BR` 的 std-address mapping
- `SG` 的 zipcode 过滤

## Code Anchors

- `src/main/java/com/shopee/map/standardization/UnivasalOperator/GenerateFmt.java`
- `src/main/java/com/shopee/map/standardization/{IDProcess,THProcess,VNProcess,PHProcess,MYProcess,SGProcess,BRProcess,TWProcess}/FillPPSchema*.java`
