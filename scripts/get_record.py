import argparse
import csv
import json
import sqlite3
import sys
from contextlib import closing
from dataclasses import asdict
from pathlib import Path

# Allow direct execution with python scripts/get_record.py.
if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from gateway.storage import DB_PATH, get_record


def export_records(db: Path, output: Path) -> int:
    count = 0
    with closing(sqlite3.connect(db)) as conn:
        conn.row_factory = sqlite3.Row
        rows = conn.execute("SELECT * FROM request_records ORDER BY start_at, request_id")
        with output.open("x", encoding="utf-8", newline="") as file:
            if output.suffix.lower() == ".csv":
                writer = csv.writer(file)
                writer.writerow(column[0] for column in rows.description)
                for count, row in enumerate(rows, 1):
                    writer.writerow(row)
            else:
                file.write("[")
                for count, row in enumerate(rows, 1):
                    file.write("\n" if count == 1 else ",\n")
                    json.dump(dict(row), file, ensure_ascii=False)
                file.write("\n]\n")
    return count


def main():
    parser = argparse.ArgumentParser(description="查询、统计或导出网关请求记录")
    query = parser.add_mutually_exclusive_group(required=True)
    query.add_argument("request_id", nargs="?", help="网关响应头 X-Request-ID 的值")
    query.add_argument("--count", action="store_true", help="打印请求记录总条数")
    query.add_argument("--export", type=Path, metavar="FILE", help="导出全部记录到新的 .csv 或 .json 文件")
    parser.add_argument("--db", type=Path, default=DB_PATH, help="SQLite 数据库路径")
    args = parser.parse_args()

    if not args.db.is_file() or args.db.stat().st_size == 0:
        parser.exit(2, f"数据库不存在或尚未初始化：{args.db}\n")
    try:
        if args.export:
            if args.export.suffix.lower() not in {".csv", ".json"}:
                parser.error("导出文件名必须以 .csv 或 .json 结尾")
            count = export_records(args.db, args.export)
            print(f"已导出 {count} 条记录到 {args.export}")
            return
        if args.count:
            with closing(sqlite3.connect(args.db)) as conn:
                print(conn.execute("SELECT COUNT(*) FROM request_records").fetchone()[0])
            return
        record = get_record(args.request_id, args.db)
    except FileExistsError:
        parser.exit(2, f"导出文件已存在，请更换文件名：{args.export}\n")
    except OSError as exc:
        parser.exit(2, f"导出失败：{exc}\n")
    except sqlite3.Error as exc:
        parser.exit(2, f"查询数据库失败：{exc}\n")
    if record is None:
        parser.exit(1, f"未找到记录：{args.request_id}\n")
    print(json.dumps(asdict(record), ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
