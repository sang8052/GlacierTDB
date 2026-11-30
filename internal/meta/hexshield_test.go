package meta

import (
	"encoding/hex"
	"strings"
	"testing"
)

// hexOf 内容 → 大写 hex（与 HexShieldLiterals 的编码形态一致）。
func hexOf(s string) string { return strings.ToUpper(hex.EncodeToString([]byte(s))) }

func TestHexShieldLiterals(t *testing.T) {
	cases := []struct{ name, in, want string }{
		// 快路径：语句整体无触发词 → 原样返回（零开销）
		{"fast path no trigger", `SELECT 'hello' FROM t WHERE id = 1`, `SELECT 'hello' FROM t WHERE id = 1`},
		// INSERT 语句进慢扫：未命中触发词的字面量保持原样（含原转义形态）
		{"insert clean literal untouched", `INSERT INTO t VALUES (1, 'hello')`, `INSERT INTO t VALUES (1, 'hello')`},
		// bug ①：正文含 Date.now() → now() 命中 reNow，须 hex 承载
		{
			"Date.now() in body",
			`INSERT INTO t VALUES ('Date.now() rocks')`,
			"INSERT INTO t VALUES (CAST(X'" + hexOf("Date.now() rocks") + "' AS TEXT))",
		},
		{
			"now() in body",
			`UPDATE t SET body = 'ran now() today' WHERE id = 1`,
			"UPDATE t SET body = CAST(X'" + hexOf("ran now() today") + "' AS TEXT) WHERE id = 1",
		},
		// bug ①：uuid() 命中 reUUID
		{
			"uuid() in body",
			`INSERT INTO t VALUES ('id=uuid() ok')`,
			"INSERT INTO t VALUES (CAST(X'" + hexOf("id=uuid() ok") + "' AS TEXT))",
		},
		// bug ③：if( 命中 reCallIF（大写 IF( / 误改 CASE WHEN）
		{
			"if( in body",
			`INSERT INTO t VALUES ('code: if(a){b()}')`,
			"INSERT INTO t VALUES (CAST(X'" + hexOf("code: if(a){b()}") + "' AS TEXT))",
		},
		// 触发词命中于代码段、字面量干净 → 字面量原样
		{"trigger in code only", `SELECT NOW(), 'plain text' FROM t`, `SELECT NOW(), 'plain text' FROM t`},
		// 双写引号转义：解码后命中
		{
			"doubled quote decode",
			`INSERT INTO t VALUES ('it''s INSERT stuff')`,
			"INSERT INTO t VALUES (CAST(X'" + hexOf("it's INSERT stuff") + "' AS TEXT))",
		},
		// MySQL 反斜杠转义：解码后命中（hex 编码解码后的字节）
		{
			"backslash escape decode",
			`INSERT INTO t VALUES ('line1\nline2 now()')`,
			"INSERT INTO t VALUES (CAST(X'" + hexOf("line1\nline2 now()") + "' AS TEXT))",
		},
		// \ 后跟多字节字符：MySQL 语义丢反斜杠保留整个字符（不得按单字节解码产生乱码）
		{
			"backslash before multibyte decode",
			`INSERT INTO t VALUES ('备注\中 now()')`,
			"INSERT INTO t VALUES (CAST(X'" + hexOf("备注中 now()") + "' AS TEXT))",
		},
		// 中文 / emoji / 双引号 / 反斜杠 / 换行混合正文：字节级往返
		{
			"chinese emoji quotes newline",
			"INSERT INTO t VALUES ('中文🎉正文 it''s \"q\" \\\\ ok now()')",
			"INSERT INTO t VALUES (CAST(X'" + hexOf("中文🎉正文 it's \"q\" \\ ok now()") + "' AS TEXT))",
		},
		// 正文含 ts 谓词样文本（'2024- 命中 '\d{4}-）→ hex，防 reTsCmpDate/reDatePred 误伤
		{
			"ts-predicate-like body",
			`INSERT INTO t VALUES ('time = ''2024-01-01'' marked')`,
			"INSERT INTO t VALUES (CAST(X'" + hexOf("time = '2024-01-01' marked") + "' AS TEXT))",
		},
		// 真 ts 谓词的日期字面量（裸日期内容不含触发词）→ 原样，保证时序改写可用
		{
			"real ts date predicate untouched",
			`SELECT * FROM t WHERE ts >= '2024-01-01'`,
			`SELECT * FROM t WHERE ts >= '2024-01-01'`,
		},
		{
			"real ts between untouched",
			`SELECT * FROM t WHERE ts BETWEEN '2024-01-01' AND '2024-01-02'`,
			`SELECT * FROM t WHERE ts BETWEEN '2024-01-01' AND '2024-01-02'`,
		},
		// 字符集引导符：随字面量一并消费（与 rewriteStringPrefixes 剥离语义一致）
		{
			"N-prefix consumed",
			`SELECT N'now()'`,
			"SELECT CAST(X'" + hexOf("now()") + "' AS TEXT)",
		},
		{
			"utf8mb4 prefix consumed",
			`SELECT _utf8mb4'if(x)'`,
			"SELECT CAST(X'" + hexOf("if(x)") + "' AS TEXT)",
		},
		// 反引号标识符段不动（标识符不能转值表达式）
		{
			"backtick ident untouched",
			"INSERT INTO `t if(` VALUES ('x')",
			"INSERT INTO `t if(` VALUES ('x')",
		},
		// 反引号标识符内的撇号不得开启字面量扫描（分割正确性），后续真字面量仍受护
		{
			"apostrophe inside backtick ident",
			"SELECT `it's` , 'now()'",
			"SELECT `it's` , CAST(X'" + hexOf("now()") + "' AS TEXT)",
		},
		// 未闭合字面量：原样保留剩余（交由后端报错）
		{"unterminated literal verbatim", `INSERT INTO t VALUES ('abc now()`, `INSERT INTO t VALUES ('abc now()`},
		// 空字面量：无内容不触发
		{"empty literal untouched", `INSERT INTO t VALUES ('')`, `INSERT INTO t VALUES ('')`},
		// 双引号字面量同样受护（MySQL 语义为字符串；改写器在其内同样误伤）
		{
			"double-quoted literal shielded",
			`INSERT INTO t VALUES ("now() in dq")`,
			`INSERT INTO t VALUES (CAST(X'` + hexOf("now() in dq") + `' AS TEXT))`,
		},
		// DDL 整体跳过：COMMENT/DEFAULT 等模式元数据由 RewriteDDLTypes 消费
		{
			"ddl skipped",
			"CREATE TABLE t (a INT COMMENT '备注 now()')",
			"CREATE TABLE t (a INT COMMENT '备注 now()')",
		},
	}
	for _, c := range cases {
		if got := HexShieldLiterals(c.in); got != c.want {
			t.Errorf("%s:\n  in   = %q\n  want = %q\n  got  = %q", c.name, c.in, c.want, got)
		}
	}
}

// TestHexShieldIdempotent 护盾输出再过一遍护盾必须不变（hex 内容不可能再命中触发词）。
func TestHexShieldIdempotent(t *testing.T) {
	in := `INSERT INTO t VALUES ('Date.now() /* c */ if(a) uuid()')`
	once := HexShieldLiterals(in)
	twice := HexShieldLiterals(once)
	if once != twice {
		t.Errorf("not idempotent:\n  once  = %q\n  twice = %q", once, twice)
	}
}

// TestHexShieldRoundTrip hex 承载内容解码后必须与原字面量字节级一致（含中文/emoji/引号/换行）。
// in 按客户端真实形态构造：正文按 MySQL 规则转义（\ → \\、' → \'）后拼串。
func TestHexShieldRoundTrip(t *testing.T) {
	body := "第 1 段：Date.now() 与 now()；uuid()；if(a,b,c)。\n" +
		"第 2 段：/* 块注释 */ 与 -- 行注释；引号 ' \" `；反斜杠 \\；emoji 🎉🚀；" +
		"SELECT INSERT LIMIT 1,2 IGNORE XOR RLIKE BINARY -> && || !"
	esc := strings.NewReplacer(`\`, `\\`, "'", `\'`).Replace(body)
	in := "INSERT INTO t VALUES ('" + esc + "')"
	out := HexShieldLiterals(in)
	// 提取 CAST(X'…' AS TEXT) 的 hex 并解码
	i := strings.Index(out, "CAST(X'")
	if i < 0 {
		t.Fatalf("no hex form in output: %q", out)
	}
	j := strings.Index(out[i:], "' AS TEXT)")
	if j < 0 {
		t.Fatalf("no hex form terminator: %q", out)
	}
	raw, err := hex.DecodeString(out[i+7 : i+j])
	if err != nil {
		t.Fatalf("bad hex: %v", err)
	}
	if string(raw) != body {
		t.Errorf("round trip mismatch:\n  want = %q\n  got  = %q", body, string(raw))
	}
}

func TestStripComments(t *testing.T) {
	cases := []struct{ name, in, want string }{
		// 语句级块注释照旧剥除
		{"outer comment stripped", "SELECT 1 /* c */", "SELECT 1"},
		{"leading comment stripped", "/* lead */ SELECT 'x'", "SELECT 'x'"},
		{"trailing semicolon trimmed", "SELECT 1;", "SELECT 1"},
		// 优化器 hint 保留（v1.0.8 行为）
		{"hint preserved", "/*+ PARALLEL(4) */ SELECT 1", "/*+ PARALLEL(4) */ SELECT 1"},
		// bug ②：字面量内的 /* */ 是正文数据，不再剥离
		{
			"comment inside literal kept",
			`INSERT INTO t VALUES ('a /* b */ c')`,
			`INSERT INTO t VALUES ('a /* b */ c')`,
		},
		{
			"literal kept + outer comment stripped",
			`INSERT INTO t VALUES ('a /* b */ c') /* tail */ ;`,
			`INSERT INTO t VALUES ('a /* b */ c')`,
		},
		// MySQL 反斜杠转义引号：\' 不终结字面量，其后注释仍在字面量内
		{
			"escaped quote keeps comment in literal",
			`SELECT 'it\'s /* x */' FROM t`,
			`SELECT 'it\'s /* x */' FROM t`,
		},
		// 注释内的引号不开启字面量（互斥扫描）
		{
			"quote inside comment inert",
			"SELECT 1 /* don't */ + 2",
			"SELECT 1  + 2",
		},
		// 注释内引号与后续真字面量并存
		{
			"comment quote then real literal",
			"SELECT 'a' /* it's */ , 'b'",
			"SELECT 'a'  , 'b'",
		},
		// 双引号/反引号段同样保护
		{
			"double-quoted segment protected",
			`SELECT "a /* b */ c"`,
			`SELECT "a /* b */ c"`,
		},
		{
			"backtick segment protected",
			"SELECT `a /* b */ c`",
			"SELECT `a /* b */ c`",
		},
		// 字面量内的分号不误剥（TrimSuffix 只剥语句结尾）
		{
			"semicolon inside literal kept",
			`SELECT 'semi;'`,
			`SELECT 'semi;'`,
		},
		// 未闭合注释：原样保留（与原正则行为一致）
		{"unterminated comment verbatim", "SELECT 1 /* nope", "SELECT 1 /* nope"},
		// 未闭合引号：剩余原样
		{"unterminated literal verbatim", "SELECT 'abc /* x", "SELECT 'abc /* x"},
		// 无注释：原样
		{"no comment untouched", `SELECT 'a', "b", ` + "`c`", `SELECT 'a', "b", ` + "`c`"},
	}
	for _, c := range cases {
		if got := StripComments(c.in); got != c.want {
			t.Errorf("%s:\n  in   = %q\n  want = %q\n  got  = %q", c.name, c.in, c.want, got)
		}
	}
}
