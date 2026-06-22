#!/usr/bin/env python3
"""
每天一次的 Solana ever_day 聚合 + 导出流程（全 Python）。

默认处理「UTC+8 的昨天」，日期后缀贯穿表名 / 桶目录 / 本地目录：
    数据日期 2026-06-17 →
      BQ 表 :  kc-poc2.solana.ever_day_2026_06_17
      GCS   :  gs://kc-poc2-export-ever-day/ever_day_2026_06_17/*.csv
      本地  :  <LOCAL_BASE>/ever_day_2026_06_17/

每步：
  1) 建当天专属表（IF NOT EXISTS，带分区/聚簇）
  2) MERGE：聚合该 UTC+8 自然日的数据（可重复跑，幂等）
  3) EXPORT DATA：服务端把清洗后的结果并行导成 CSV 到 GCS（每分片自带表头）
  4) 从 GCS 下载所有分片到本地（每个 CSV 都含表头，不合并）

依赖：
    pip install google-cloud-bigquery google-cloud-storage
认证：
    export GOOGLE_APPLICATION_CREDENTIALS=/mnt/f/my/zhishi/kc-poc2-84d8f5ee7d69.json

用法：
    python daily_ever_day.py                 # 跑昨天（UTC+8）
    python daily_ever_day.py --date 2026-06-15   # 回补指定数据日期
    python daily_ever_day.py --date 2026-06-15 --download        # 跑完再下载到本地
    python daily_ever_day.py --range 2025-06-18_2026-05-22   # 按天回补双闭区间
    python daily_ever_day.py --schedule 01:00                # 常驻：每天 01:00(UTC+8) 跑上一天
"""
import argparse
import concurrent.futures as cf
import os
import sys
import time
from datetime import datetime, timedelta, date
from zoneinfo import ZoneInfo

from google.cloud import bigquery, storage
from google.api_core import retry as gretry

# ===== 配置 =====
PROJECT    = "kc-poc2"
DATASET    = "solana"
LOCATION   = "us-central1"
SOURCE     = "bigquery-public-data.crypto_solana_mainnet_us.Transactions"
BUCKET     = "kc-poc2-export-ever-day"
LOCAL_BASE = "/mnt/f/my/zhishi"          # 本地目录根，会在下面建 ever_day_<date>/
TZ         = "Asia/Shanghai"              # UTC+8
NATIVE_SOL = "So11111111111111111111111111111111111111111"
# ================

AMOUNT_COLS = ["MAX_TRANS_AMOUNT", "MIN_TRANS_AMOUNT", "FROM_AMOUNT", "TO_AMOUNT"]


def yesterday_utc8() -> date:
    return (datetime.now(ZoneInfo(TZ)) - timedelta(days=1)).date()


def parse_range(s: str):
    """解析 START_END（双闭区间），如 2025-06-18_2026-05-22，返回 (start, end)。"""
    try:
        a, b = s.split("_", 1)
        start = datetime.strptime(a, "%Y-%m-%d").date()
        end   = datetime.strptime(b, "%Y-%m-%d").date()
    except ValueError:
        raise SystemExit(f"--range 格式应为 START_END，如 2025-06-18_2026-05-22，得到：{s}")
    if start > end:
        raise SystemExit(f"--range 起始日期晚于结束日期：{start} > {end}")
    return start, end


def clean(col: str) -> str:
    """BQ 里把 BIGNUMERIC 转成干净字符串：去尾零、去多余小数点，整数原样、零是 0。"""
    s = f"CAST({col} AS STRING)"
    return f"IF(STRPOS({s},'.')>0, RTRIM(RTRIM({s},'0'),'.'), {s}) AS {col}"


def names(start: date, end: date = None):
    """单天 → ever_day_2026_06_17；多天 → ever_day_2025_06_18__2026_05_22。"""
    if end is None or end == start:
        suffix = start.strftime("%Y_%m_%d")
    else:
        suffix = f"{start:%Y_%m_%d}__{end:%Y_%m_%d}"
    return {
        "suffix":    suffix,
        "table":     f"{PROJECT}.{DATASET}.ever_day_{suffix}",
        "prefix":    f"ever_day_{suffix}",
        "local_dir": os.path.join(LOCAL_BASE, f"ever_day_{suffix}"),
    }


def create_table(bq: bigquery.Client, table: str):
    ddl = f"""
    CREATE TABLE IF NOT EXISTS `{table}` (
      ADDRESS           STRING          NOT NULL,
      C_ADDRESS         STRING          NOT NULL,
      DATE_TIME         DATE            NOT NULL,
      MAX_TRANS_AMOUNT  BIGNUMERIC(38,18),
      MIN_TRANS_AMOUNT  BIGNUMERIC(38,18),
      FROM_AMOUNT       BIGNUMERIC(38,18),
      FROM_COUNT        INT64,
      TO_AMOUNT         BIGNUMERIC(38,18),
      TO_COUNT          INT64,
      TOTAL_COUNT       INT64,
      BALANCE           STRING,
      OWNER             STRING,
      PRIMARY KEY (ADDRESS, C_ADDRESS, DATE_TIME) NOT ENFORCED
    )
    PARTITION BY DATE_TIME
    CLUSTER BY ADDRESS, C_ADDRESS
    """
    bq.query(ddl, location=LOCATION).result()
    print(f"[1/4] 表就绪：{table}")


def run_merge(bq: bigquery.Client, table: str, d_start: date, d_end: date):
    # 时间窗：[起始日 00:00, 结束日+1 00:00)，双闭区间。SQL 里按 DATE_TIME 分组，
    # 一次 MERGE 即可对窗内每一天各产出一组聚合行（聚合逻辑不变）。
    start = d_start.strftime("%Y-%m-%d 00:00:00")
    end   = (d_end + timedelta(days=1)).strftime("%Y-%m-%d 00:00:00")
    sql = f"""
    MERGE INTO `{table}` AS T
    USING (
      WITH base AS (
        SELECT block_slot, block_timestamp, index, signature,
               accounts, balance_changes, pre_token_balances, post_token_balances
        FROM `{SOURCE}`
        WHERE block_timestamp >= TIMESTAMP('{start}', '{TZ}')
          AND block_timestamp <  TIMESTAMP('{end}',   '{TZ}')
      ),
      pre AS (
        SELECT b.block_slot, b.block_timestamp, b.index, b.signature,
               p.account_index, p.owner, p.mint,
               b.accounts[SAFE_OFFSET(p.account_index)].pubkey AS ata,
               SAFE_DIVIDE(CAST(p.amount AS BIGNUMERIC), CAST(POW(10,p.decimals) AS BIGNUMERIC)) AS before_amount
        FROM base b, UNNEST(b.pre_token_balances) p
      ),
      post AS (
        SELECT b.block_slot, b.block_timestamp, b.index, b.signature,
               q.account_index, q.owner, q.mint,
               b.accounts[SAFE_OFFSET(q.account_index)].pubkey AS ata,
               SAFE_DIVIDE(CAST(q.amount AS BIGNUMERIC), CAST(POW(10,q.decimals) AS BIGNUMERIC)) AS after_amount
        FROM base b, UNNEST(b.post_token_balances) q
      ),
      changes AS (
        SELECT
          COALESCE(pre.block_slot,     post.block_slot)      AS block_slot,
          COALESCE(pre.index,          post.index)           AS index,
          COALESCE(pre.block_timestamp,post.block_timestamp) AS block_timestamp,
          COALESCE(pre.owner,          post.owner)           AS owner_account,
          COALESCE(pre.ata,            post.ata)             AS address,
          COALESCE(pre.mint,           post.mint)            AS c_address,
          COALESCE(pre.before_amount, 0)                     AS before_amount,
          COALESCE(post.after_amount, 0)                     AS after_amount
        FROM pre
        FULL OUTER JOIN post
          ON pre.signature = post.signature
         AND pre.account_index = post.account_index
         AND pre.mint = post.mint
        WHERE COALESCE(pre.before_amount,0) <> COALESCE(post.after_amount,0)

        UNION ALL

        SELECT
          b.block_slot, b.index, b.block_timestamp,
          bc.account                                 AS owner_account,
          bc.account                                 AS address,
          '{NATIVE_SOL}'                             AS c_address,
          SAFE_DIVIDE(CAST(bc.before AS BIGNUMERIC),1000000000) AS before_amount,
          SAFE_DIVIDE(CAST(bc.after  AS BIGNUMERIC),1000000000) AS after_amount
        FROM base b, UNNEST(b.balance_changes) bc
        WHERE bc.before <> bc.after
      ),
      changes2 AS ( SELECT *, (after_amount - before_amount) AS delta FROM changes )
      SELECT
        address                                       AS ADDRESS,
        c_address                                     AS C_ADDRESS,
        DATE(block_timestamp, '{TZ}')                 AS DATE_TIME,
        CAST(MAX(ABS(delta))           AS BIGNUMERIC) AS MAX_TRANS_AMOUNT,
        CAST(MIN(ABS(delta))           AS BIGNUMERIC) AS MIN_TRANS_AMOUNT,
        CAST(SUM(IF(delta<0,-delta,0)) AS BIGNUMERIC) AS FROM_AMOUNT,
        COUNTIF(delta < 0)                            AS FROM_COUNT,
        CAST(SUM(IF(delta>0, delta,0)) AS BIGNUMERIC) AS TO_AMOUNT,
        COUNTIF(delta > 0)                            AS TO_COUNT,
        COUNT(*)                                      AS TOTAL_COUNT,
        CAST((ARRAY_AGG(after_amount ORDER BY block_slot DESC, index DESC LIMIT 1))[OFFSET(0)] AS STRING) AS BALANCE,
        ANY_VALUE(owner_account)                      AS OWNER
      FROM changes2
      GROUP BY ADDRESS, C_ADDRESS, DATE_TIME
    ) AS S
    ON  T.ADDRESS   = S.ADDRESS
    AND T.C_ADDRESS = S.C_ADDRESS
    AND T.DATE_TIME = S.DATE_TIME
    WHEN MATCHED THEN UPDATE SET
      MAX_TRANS_AMOUNT = S.MAX_TRANS_AMOUNT, MIN_TRANS_AMOUNT = S.MIN_TRANS_AMOUNT,
      FROM_AMOUNT = S.FROM_AMOUNT, FROM_COUNT = S.FROM_COUNT,
      TO_AMOUNT = S.TO_AMOUNT, TO_COUNT = S.TO_COUNT,
      TOTAL_COUNT = S.TOTAL_COUNT, BALANCE = S.BALANCE, OWNER = S.OWNER
    WHEN NOT MATCHED THEN INSERT
      (ADDRESS, C_ADDRESS, DATE_TIME, MAX_TRANS_AMOUNT, MIN_TRANS_AMOUNT,
       FROM_AMOUNT, FROM_COUNT, TO_AMOUNT, TO_COUNT, TOTAL_COUNT, BALANCE, OWNER)
      VALUES
      (S.ADDRESS, S.C_ADDRESS, S.DATE_TIME, S.MAX_TRANS_AMOUNT, S.MIN_TRANS_AMOUNT,
       S.FROM_AMOUNT, S.FROM_COUNT, S.TO_AMOUNT, S.TO_COUNT, S.TOTAL_COUNT, S.BALANCE, S.OWNER)
    """
    t = time.time()
    job = bq.query(sql, location=LOCATION)
    job.result()
    affected = job.num_dml_affected_rows
    span = f"{d_start}" if d_start == d_end else f"{d_start}~{d_end}"
    print(f"[2/4] MERGE 完成（{span} UTC+8），影响 {affected:,} 行，用时 {time.time()-t:.0f}s")
    return affected


def ensure_bucket(sc: storage.Client):
    b = sc.bucket(BUCKET)
    if not b.exists():
        sc.create_bucket(BUCKET, project=PROJECT, location=LOCATION)
        print(f"      已创建桶 gs://{BUCKET}（{LOCATION}）")
    return b


def export_to_gcs(bq: bigquery.Client, table: str, prefix: str):
    cols = ["ADDRESS", "C_ADDRESS", "DATE_TIME",
            clean("MAX_TRANS_AMOUNT"), clean("MIN_TRANS_AMOUNT"), clean("FROM_AMOUNT"),
            "FROM_COUNT", clean("TO_AMOUNT"), "TO_COUNT", "TOTAL_COUNT", "BALANCE", "OWNER"]
    sql = f"""
    EXPORT DATA OPTIONS(
      uri='gs://{BUCKET}/{prefix}/*.csv',
      format='CSV', overwrite=true, header=true
    ) AS
    SELECT {', '.join(cols)} FROM `{table}`
    """
    t = time.time()
    bq.query(sql, location=LOCATION).result()
    print(f"[3/4] EXPORT 完成 → gs://{BUCKET}/{prefix}/  用时 {time.time()-t:.0f}s")


def _count_lines(path: str) -> int:
    """二进制大块读，数换行符，接近磁盘速度。"""
    n = 0
    with open(path, "rb") as f:
        while True:
            chunk = f.read(8 * 1024 * 1024)
            if not chunk:
                break
            n += chunk.count(b"\n")
    return n


def download(sc: storage.Client, prefix: str, local_dir: str):
    os.makedirs(local_dir, exist_ok=True)
    blobs = [b for b in sc.list_blobs(BUCKET, prefix=f"{prefix}/") if b.name.endswith(".csv")]
    retry = gretry.Retry(deadline=300.0)   # 网络抖动时重试

    def _dl(blob):
        dest = os.path.join(local_dir, os.path.basename(blob.name))
        blob.download_to_filename(dest, retry=retry)
        # 下载完顺手数行数（含表头），和下载并行重叠，几乎不加时间
        return _count_lines(dest)

    done = 0
    total_lines = 0
    with cf.ThreadPoolExecutor(max_workers=16) as ex:
        for lines in ex.map(_dl, blobs):
            done += 1
            total_lines += lines
            print(f"      下载 {done}/{len(blobs)}", end="\r", flush=True)
    print()
    files_ok = done == len(blobs)
    # 每个分片有 1 行表头，减掉得到数据行数
    data_rows = total_lines - done
    print(f"[4/4] {'✅' if files_ok else '⚠️'} 下载 {done}/{len(blobs)} 个分片 → {local_dir}")
    return files_ok, data_rows


def merge_csv(local_dir: str, prefix: str) -> str:
    """把目录下的分片合并成单个 <prefix>.csv（同目录、只留一份表头、保留原分片）。"""
    import glob
    out_path = os.path.join(local_dir, f"{prefix}.csv")
    shards = sorted(f for f in glob.glob(os.path.join(local_dir, "*.csv"))
                    if os.path.abspath(f) != os.path.abspath(out_path))   # 排除合并目标自身
    if not shards:
        print("      无分片可合并")
        return out_path
    t = time.time()
    BLK = 8 * 1024 * 1024
    with open(out_path, "wb") as out:
        for i, s in enumerate(shards):
            with open(s, "rb") as f:
                if i > 0:
                    f.readline()          # 非首片跳过表头
                while True:
                    b = f.read(BLK)
                    if not b:
                        break
                    out.write(b)
    print(f"[合并] ✅ {len(shards)} 个分片 → {out_path}  用时 {time.time()-t:.0f}s")
    return out_path


def run_once(bq: bigquery.Client, sc: storage.Client,
             start: date, end: date, args) -> bool:
    """跑一段区间：建表 → MERGE → 导出 →（可选）下载+校验。返回是否成功。"""
    nm = names(start, end)
    span = f"{start}" if start == end else f"{start} ~ {end}（双闭，{(end - start).days + 1} 天）"
    print(f"=== 处理数据日期 {span}（UTC+8）　后缀 {nm['suffix']} ===")

    create_table(bq, nm["table"])
    expected = run_merge(bq, nm["table"], start, end)   # 一次 MERGE 覆盖整段，按天聚合
    ensure_bucket(sc)
    export_to_gcs(bq, nm["table"], nm["prefix"])         # 一次导出 → 一个目录
    if args.download:
        files_ok, data_rows = download(sc, nm["prefix"], nm["local_dir"])
        # 校验：本地数据行数 应等于 MERGE 写入表的行数（整段所有天合计）
        match = (data_rows == expected)
        flag = "✅" if (files_ok and match) else "❌"
        print(f"[校验] {flag} 本地数据行 {data_rows:,} / 期望 {expected:,}"
              f"{'（一致）' if match else '（不一致！）'}")
        if not (files_ok and match):
            print("数据不完整或行数不符，请重跑该区间。")
            return False
        if args.merge:
            merge_csv(nm["local_dir"], nm["prefix"])
    print("=== 完成 ===")
    return True


def schedule_loop(at_hhmm: str, args):
    """常驻进程：每天在 at_hhmm（UTC+8）跑一次「上一天」的数据。"""
    tz = ZoneInfo(TZ)
    hh, mm = map(int, at_hhmm.split(":"))
    bq = bigquery.Client(project=PROJECT)
    sc = storage.Client(project=PROJECT)
    print(f"### 定时模式：每天 {at_hhmm}（{TZ}）跑上一天数据，Ctrl-C 退出 ###")
    while True:
        now = datetime.now(tz)
        nxt = now.replace(hour=hh, minute=mm, second=0, microsecond=0)
        if nxt <= now:
            nxt += timedelta(days=1)
        wait = (nxt - now).total_seconds()
        print(f"[等待] 下次运行 {nxt:%Y-%m-%d %H:%M}（{wait/3600:.1f} 小时后）")
        time.sleep(wait)
        d = yesterday_utc8()
        try:
            ok = run_once(bq, sc, d, d, args)
            if not ok:
                print(f"[警告] {d} 本次未通过校验，等下一天再跑。")
        except Exception as e:                  # 单次异常不让进程退出
            print(f"[错误] {d} 处理失败：{e}")


def main():
    ap = argparse.ArgumentParser()
    g = ap.add_mutually_exclusive_group()
    g.add_argument("--date", help="数据日期 YYYY-MM-DD（默认 UTC+8 昨天）")
    g.add_argument("--range", dest="range",
                   help="数据日期范围 START_END（双闭区间），如 2025-06-18_2026-05-22")
    ap.add_argument("--download", action="store_true",
                    help="跑完把导出的 CSV 下载到本地（不加则只建表+跑数+导出）")
    ap.add_argument("--merge", action="store_true",
                    help="下载后把分片合并成单个 <后缀>.csv（同目录，保留原分片）")
    ap.add_argument("--schedule", metavar="HH:MM",
                    help="常驻定时模式：每天该时刻（UTC+8）自动跑上一天，如 01:00")
    args = ap.parse_args()

    if args.schedule:
        schedule_loop(args.schedule, args)
        return

    if args.range:
        start, end = parse_range(args.range)
    elif args.date:
        start = end = datetime.strptime(args.date, "%Y-%m-%d").date()
    else:
        start = end = yesterday_utc8()

    bq = bigquery.Client(project=PROJECT)
    sc = storage.Client(project=PROJECT)
    if not run_once(bq, sc, start, end, args):
        sys.exit(1)


if __name__ == "__main__":
    main()
