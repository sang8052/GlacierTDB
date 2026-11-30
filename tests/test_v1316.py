#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""v1.3.16 黑盒测试（翻译层字面量护盾）：

方言改写器以正则作用于整条 SQL 文本，字符串字面量内的正文会误命中触发词被
改写，客户端正文（评论 / JSON / 代码片段）遭静默破坏。三类实测 bug 的回归：

1) 字面量里的函数名被改写：正文一段 Date.now() 让整条 INSERT 报错卡死归档；
   now() / uuid() 同理 —— 现在命中触发词的字面量以 hex 承载（CAST(X'..' AS TEXT)），
   字节级精确往返
2) 字面量里的 /* */ 注释被整段剥离（23 万字节正文静默丢 1.1 万）—— StripComments
   改为字面量感知，正文注释原样落库
3) 字面量里的 if( 被大写成 IF( —— 同 1) hex 承载

覆盖：文本协议拼串 INSERT/UPDATE/SELECT-LIKE · 时序表（归档写入路径）不再报错 ·
中文/emoji/单双引号/反斜杠/换行混合正文 · 23 万字节大正文按字节比对。
"""
import sys
import time

import pymysql

HOST, PORT = "proxy", 3309
USER, PASSWORD = "glacier", "iloveyou~"
STATS = {"pass": 0, "fail": 0}


def check(cond, msg):
    if cond:
        STATS["pass"] += 1
        print("[PASS] %s" % msg)
    else:
        STATS["fail"] += 1
        print("[FAIL] %s" % msg)


def err_code(cur_fn, sql):
    try:
        cur_fn(sql)
        return 0, ""
    except pymysql.MySQLError as e:
        return e.args[0], str(e.args[1])


def main() -> int:
    conn = pymysql.connect(host=HOST, port=PORT, user=USER, password=PASSWORD,
                           database="backup", charset="utf8mb4", autocommit=True,
                           read_timeout=120, write_timeout=120)
    cur = conn.cursor()

    # ==================================================================
    # 0) 前置基线：普通字面量行为不回归
    # ==================================================================
    cur.execute("DROP TABLE IF EXISTS lit_v1316")
    cur.execute("CREATE TABLE lit_v1316 (id INT PRIMARY KEY, body TEXT, tags VARCHAR(64))")
    cur.execute("INSERT INTO lit_v1316 VALUES (1, 'hello world', 'clean')")
    cur.execute("SELECT body FROM lit_v1316 WHERE id = 1")
    check(cur.fetchone()[0] == "hello world", "基线：普通字面量往返不变")

    # ==================================================================
    # 1) bug①：正文函数名 Date.now()/now()/uuid() 不再被改写
    # ==================================================================
    body1 = "前端日志：调用 Date.now() 计时，落库时间戳 now() 与 uuid() 各一次"
    cur.execute("INSERT INTO lit_v1316 VALUES (2, %s, 'fn')", (body1,))
    cur.execute("SELECT body FROM lit_v1316 WHERE id = 2")
    got = cur.fetchone()[0]
    check(got == body1, "bug① Date.now()/now()/uuid() 正文原样往返")
    if got != body1:
        print("       want=%r" % body1)
        print("       got =%r" % got)

    # 拼串形态（pymysql 转义路径）：单引号 + now() 混合
    body1b = "it's now() or never"
    code, msg = err_code(cur.execute,
                         "INSERT INTO lit_v1316 VALUES (3, '%s', 'esc')" % body1b.replace("'", "\\'"))
    check(code == 0, "bug① 拼串转义+now() 写入不再报错（%d %s）" % (code, msg[:60]))
    cur.execute("SELECT body FROM lit_v1316 WHERE id = 3")
    check(cur.fetchone()[0] == body1b, "bug① 拼串转义+now() 内容字节级一致")

    # UPDATE 路径
    body1c = "updated at now() by uuid()"
    cur.execute("UPDATE lit_v1316 SET body = %s WHERE id = 1", (body1c,))
    cur.execute("SELECT body FROM lit_v1316 WHERE id = 1")
    check(cur.fetchone()[0] == body1c, "bug① UPDATE 正文函数名原样")

    # 读路径：LIKE 模式含函数名文本
    cur.execute("SELECT id FROM lit_v1316 WHERE body LIKE %s", ("%now()%",))
    ids = sorted(r[0] for r in cur.fetchall())
    check(2 in ids and 3 in ids, "读路径 LIKE '%%now()%%' 匹配正文（ids=%s）" % ids)

    # ==================================================================
    # 2) bug②：正文 /* */ 注释不再被剥离（23 万字节大正文按字节比对）
    # ==================================================================
    # 构造 230000 字节正文，内嵌约 11000 字节 /* */ 注释样文本
    chunk = "正文段落A：" + "内容" * 40 + "，段落B含注释：/* 这是注释样文本，含 now() 与 uuid() 关键词 */"
    big = []
    total = 0
    comments = 0
    while total < 230000:
        big.append(chunk)
        total += len(chunk.encode("utf-8"))
        comments += len("/* 这是注释样文本，含 now() 与 uuid() 关键词 */".encode("utf-8"))
    body2 = "".join(big)
    check(abs(total - 230000) < 2000, "bug② 大正文构造 ≈23 万字节（%d）" % total)
    check(comments >= 10000, "bug② 内嵌注释样文本 ≥1.1 万字节（%d）" % comments)

    cur.execute("INSERT INTO lit_v1316 VALUES (4, %s, 'big')", (body2,))
    cur.execute("SELECT body FROM lit_v1316 WHERE id = 4")
    got = cur.fetchone()[0]
    check(len(got.encode("utf-8")) == total,
          "bug② 大正文字节长度一致（want %d got %d）" % (total, len(got.encode("utf-8"))))
    check(got == body2, "bug② 大正文逐字节一致（含内嵌注释不被剥离）")
    check("/* 这是注释样文本" in got, "bug② 注释样文本开头仍在")
    check("关键词 */" in got, "bug② 注释样文本结尾仍在")

    # 小体量注释正文
    body2b = "段首 /* 注释一 */ 中段 /* 注释二 now() */ 段尾"
    cur.execute("INSERT INTO lit_v1316 VALUES (5, %s, 'cmt')", (body2b,))
    cur.execute("SELECT body FROM lit_v1316 WHERE id = 5")
    check(cur.fetchone()[0] == body2b, "bug② 多段注释正文原样")

    # SQL 级注释仍被正常剥除（语句功能不回归）
    cur.execute("SELECT id FROM lit_v1316 /* real comment */ WHERE id = 1")
    check(cur.fetchone()[0] == 1, "bug② 语句级注释照旧剥除")
    cur.execute("SELECT id FROM lit_v1316 WHERE id = 1; -- tail comment")
    check(cur.fetchone()[0] == 1, "行注释照旧")

    # ==================================================================
    # 3) bug③：正文 if( 不再被大写成 IF( / 误改 CASE WHEN
    # ==================================================================
    body3 = "伪代码：if(a > 1) { run(b) } else if(c) { stop() }"
    cur.execute("INSERT INTO lit_v1316 VALUES (6, %s, 'if')", (body3,))
    cur.execute("SELECT body FROM lit_v1316 WHERE id = 6")
    got = cur.fetchone()[0]
    check(got == body3, "bug③ if( 正文原样（不被大写/误改）")
    if got != body3:
        print("       got =%r" % got)

    # MySQL IF(a,b,c) 三参形态文本
    body3b = "函数说明：IF(cond, then_val, else_val) 三参形式"
    cur.execute("INSERT INTO lit_v1316 VALUES (7, %s, 'if3')", (body3b,))
    cur.execute("SELECT body FROM lit_v1316 WHERE id = 7")
    check(cur.fetchone()[0] == body3b, "bug③ IF 三参样文本原样")

    # ==================================================================
    # 4) 混合正文：中文 + emoji + 单双引号 + 反斜杠 + 换行 字节级往返
    # ==================================================================
    body4 = ("混合正文 🎉🚀：'单引号' \"双引号\" `反引号`，反斜杠 \\ 与 \\\\，\n"
             "换行后第二行：if(x){y()} /* 注释 */ now()，tab\t结束 中文🀄")
    cur.execute("INSERT INTO lit_v1316 VALUES (8, %s, 'mix')", (body4,))
    cur.execute("SELECT body FROM lit_v1316 WHERE id = 8")
    got = cur.fetchone()[0]
    check(got == body4, "混合正文（中文/emoji/引号/反斜杠/换行/tab）字节级一致")
    if got != body4:
        print("       want=%r" % body4)
        print("       got =%r" % got)

    # 长度与等值比较语义不回归
    cur.execute("SELECT LENGTH(body) FROM lit_v1316 WHERE id = 8")
    want_len = len(body4)
    # SQLite LENGTH(TEXT) 按字符计；此处按字符数比对（MySQL 同语义）
    got_len = cur.fetchone()[0]
    check(got_len == want_len, "LENGTH 按字符计数一致（want %d got %d）" % (want_len, got_len))
    cur.execute("SELECT COUNT(*) FROM lit_v1316 WHERE body = %s", (body4,))
    check(cur.fetchone()[0] == 1, "等值比较命中 hex 承载的正文")

    # ==================================================================
    # 5) 时序表（归档写入路径）：正文含 Date.now() 的 INSERT 不再报错卡死
    # ==================================================================
    cur.execute("DROP TABLE IF EXISTS arch_v1316")
    try:
        cur.execute("CREATE TABLE arch_v1316 (dev VARCHAR(32), ts BIGINT, val REAL, note TEXT) "
                    "WITH (TIMESERIES, TS_UNIT='ms', TS_COLUMN='ts')")
        ts_ok = True
    except pymysql.MySQLError as e:
        print("[SKIP] 时序表声明不可用：%s" % e)
        ts_ok = False
    if ts_ok:
        now_ms = int(time.time() * 1000)
        # 连续 30 条归档式写入（正文混入三类触发文本），5 秒内全部成功
        t0 = time.time()
        ok = True
        for i in range(30):
            note = "归档块 %d：Date.now() 采样 now() 去重 uuid() /* 元信息 */ if(err) retry" % i
            code, msg = err_code(cur.execute,
                                 "INSERT INTO arch_v1316 VALUES ('dev-%d', %d, %f, '%s')"
                                 % (i, now_ms + i * 1000, i * 0.5, note.replace("'", "''")))
            if code != 0:
                ok = False
                print("[FAIL] 归档写入第 %d 条报错：%d %s" % (i, code, msg[:80]))
                break
        cost = time.time() - t0
        check(ok, "bug① 归档路径 30 条连续写入无报错（%.1fs）" % cost)
        check(cost < 10, "归档写入不卡死（30 条 %.1fs）" % cost)
        cur.execute("SELECT COUNT(*) FROM arch_v1316 WHERE note LIKE %s", ("%Date.now()%",))
        check(cur.fetchone()[0] == 30, "归档正文全部按原文落库（30 条）")

    # ==================================================================
    # 6) 真 ts 谓词不回归：日期字面量整数化改写仍生效
    # ==================================================================
    if ts_ok:
        cur.execute("SELECT COUNT(*) FROM arch_v1316 WHERE ts >= %d" % (now_ms - 3600 * 1000))
        check(cur.fetchone()[0] == 30, "ts 数值谓词照常（30 条）")
        cur.execute("SELECT COUNT(*) FROM arch_v1316 WHERE ts >= '2020-01-01'")
        check(cur.fetchone()[0] == 30, "ts 日期字面量谓词整数化仍生效（30 条）")

    # ==================================================================
    # 7) 触发词关键字的真 SQL 语义不回归（字面量外改写照旧）
    # ==================================================================
    cur.execute("SELECT NOW() > '2020-01-01'")
    check(cur.fetchone()[0] == 1, "NOW() 函数改写照旧")
    code, msg = err_code(cur.execute, "SELECT IF(1, 'a', 'b')")
    check(code == 0 and True, "IF() 函数改写照旧（%d）" % code)
    if code == 0:
        cur.execute("SELECT IF(1, 'a', 'b')")
        check(cur.fetchone()[0] == "a", "IF() 三参语义正确")

    conn.close()
    print("PASS=%d FAIL=%d" % (STATS["pass"], STATS["fail"]))
    return 1 if STATS["fail"] else 0


if __name__ == "__main__":
    sys.exit(main())
