#!/usr/bin/env python3
"""
重发 SQL 生成器：提供 pp_id 列表，自动生成抽取逻辑并写入 region_send_access_kafka.py。

使用方式：
  python3 access_tools/producer/src/access_producer/rerun_by_pp_id.py \
    --filter_table dev_map_poi.tmp_id_poi_filter_0509 \
    --region ID \
    --grass_date 2026-05-09

  # 不指定 grass_date 则自动取全量表最新分区
  python3 access_tools/producer/src/access_producer/rerun_by_pp_id.py \
    --filter_table dev_map_poi.tmp_id_poi_filter_0509 \
    --region ID

完成后会自动：
  1. 注释掉当前活跃的 SQL 段
  2. 生成新的抽取 SQL 写入 region_send_access_kafka.py
  3. 打印运行命令
"""
import argparse
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent.parent.parent.parent  # pipeline-stream
NON_ROUTINE_DIR = ROOT / "access_tools/producer/src/access_producer/non_routine"

parser = argparse.ArgumentParser(description='根据 pp_id 列表自动生成重发 SQL')
parser.add_argument('--filter_table', type=str, required=True,
                    help='包含 pp_id 的临时表，如 dev_map_poi.tmp_id_poi_filter_0509')
parser.add_argument('--region', type=str, required=True,
                    help='地区代码，如 ID, TH, VN')
parser.add_argument('--grass_date', type=str, required=False, default='',
                    help='全量表分区日期，如 2026-05-09；留空则自动取最新分区')
parser.add_argument('--exclude_sources', type=str, required=False,
                    default='data_mining,parentwithchild,zipcode_std,poi_platform,polygon_fill',
                    help='mapping 表排除的 source，逗号分隔')
parser.add_argument('--mapping_grass_date', type=str, required=False, default='',
                    help='mapping 表分区日期，默认与 grass_date 相同')
parser.add_argument('--join_key', type=str, required=False, default='unique_id',
                    choices=['unique_id', 'pp_id'],
                    help='tmp 表与 after_preprocess 表的关联字段：unique_id 直连，pp_id 需经 mapping 表转换')
parser.add_argument('--dry_run', action='store_true',
                    help='只打印 SQL，不写入文件')
args = parser.parse_args()

FILTER_TABLE = args.filter_table
REGION = args.region.upper()
GRASS_DATE = args.grass_date
EXCLUDE_SOURCES = args.exclude_sources
MAPPING_DATE = args.mapping_grass_date if args.mapping_grass_date else GRASS_DATE or '<AUTO>'
JOIN_KEY = args.join_key
DRY_RUN = args.dry_run

# ======================== 生成 SQL ========================
exclude_list = ','.join(f"'{s.strip()}'" for s in EXCLUDE_SOURCES.split(','))

if GRASS_DATE:
    full_table_filter = f"region = '{REGION}' and grass_date = '{GRASS_DATE}'"
    grass_date_display = GRASS_DATE
else:
    # 不指定 grass_date 时，SQL 中用子查询自动取最新分区
    full_table_filter = f"region = '{REGION}' and grass_date = (select max(grass_date) from map_poi.map_pipeline_after_preprocess_df where region = '{REGION}')"
    grass_date_display = '<AUTO>'

if MAPPING_DATE and MAPPING_DATE != '<AUTO>':
    mapping_filter = f"region = '{REGION}' and grass_date = '{MAPPING_DATE}'"
else:
    # mapping 表也用子查询取最新分区
    mapping_filter = f"region = '{REGION}' and grass_date = (select max(grass_date) from map_poi.dwd_pipeline_id_mapping_daily where region = '{REGION}')"

if JOIN_KEY == 'pp_id':
    # pp_id 模式：先经 mapping 表转换 pp_id → ods_id，再 REGEXP_EXTRACT 得 unique_id
    sql = f"""select t3.*
from {FILTER_TABLE} t1
left join (
    select pp_id, REGEXP_EXTRACT(ods_id, '_(.*)', 1) as unique_id
    from map_poi.dwd_pipeline_id_mapping_daily
    where {mapping_filter}
) t_map on t1.pp_id = t_map.pp_id
left join (
    select * from (select *,row_number() over(partition by unique_id order by 1) as rn
    from map_poi.map_pipeline_after_preprocess_df
    where {full_table_filter}) t where rn=1
) t3 on t_map.unique_id = t3.unique_id
where t3.unique_id is not null"""
else:
    # unique_id 模式：直接关联
    sql = f"""select t2.*
from {FILTER_TABLE} t1
left join (
    select * from (select *,row_number() over(partition by unique_id order by 1) as rn
    from map_poi.map_pipeline_after_preprocess_df
    where {full_table_filter}) t where rn=1
) t2
on t1.unique_id = t2.unique_id
where t2.unique_id is not null"""

print("=" * 60)
print(f"  filter_table:    {FILTER_TABLE}")
print(f"  region:          {REGION}")
print(f"  grass_date:      {grass_date_display}")
print(f"  exclude_sources: {EXCLUDE_SOURCES}")
print(f"  join_key:        {JOIN_KEY}")
print("=" * 60)
print(f"\n生成的 SQL:\n{sql}\n")

# ======================== dry_run: 只打印 ========================
if DRY_RUN:
    print("[dry_run] 未写入文件，退出")
    exit(0)

# ======================== 查找目标文件 ========================
region_lower = REGION.lower()
target_file = NON_ROUTINE_DIR / f"{region_lower}_send_access_kafka.py"

if not target_file.exists():
    print(f"[ERROR] 找不到目标文件: {target_file}")
    exit(1)

print(f"目标文件: {target_file}")

# ======================== 读取并修改 ========================
content = target_file.read_text(encoding='utf-8')

# 注释掉当前活跃的 SQL 段 (从 SQL = ''' 到 send_df_to_kafka)
# 但保留已注释的段不动
pattern = re.compile(
    r'^(?!#)([ \t]*SQL = \'\'\'.*?send_df_to_kafka\(df, batch_size, send_interval, topic\))',
    re.MULTILINE | re.DOTALL
)

match = pattern.search(content)
if match:
    # 把当前活跃段注释掉
    active_block = match.group(1)
    commented = '\n'.join('# ' + line for line in active_block.split('\n'))
    content = content[:match.start()] + commented + content[match.end():]
    print("已注释掉上一段活跃 SQL")

# 在文件末尾追加新段
tag = FILTER_TABLE.split('.')[-1]
new_section = f"""

####################################### auto generated: {tag} ######################################################
# filter_table: {FILTER_TABLE}
# region: {REGION}, grass_date: {grass_date_display}
SQL = '''
{sql}
'''
df = spark.sql(SQL) \\
    .withColumn("version", F.lit(date_string)) \\
    .select("content_str", "region", "source", "version")
print("重发数据量:", df.count())
send_df_to_kafka(df, batch_size, send_interval, topic)
"""

content = content.rstrip() + new_section
target_file.write_text(content, encoding='utf-8')

print(f"\n[DONE] 已写入 {target_file}")

# 打印运行命令
print(f"""
下一步运行:
  spark-submit {str(target_file).replace(str(ROOT) + '/', '')} \\
    --batch_size 500 \\
    --execute_env test
""")
