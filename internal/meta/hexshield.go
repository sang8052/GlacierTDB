// Package meta — 字面量护盾（v1.3.16）。
//
// 方言改写全链（RewriteDialect 及其调用的各改写器、rewriteTsPredicates）以正则
// 作用于整条 SQL 文本，字符串字面量内部的正文会误命中触发词被改写——客户端
// 正文（评论、JSON、代码片段）遭静默破坏，实测复现三类：
//
//	正文含 Date.now()     → reNow 命中 now() 替换为 datetime('now') → INSERT 报错卡死归档
//	正文含 uuid()/if(...) → reUUID 展开 / rewriteCall 重组（if( 被大写成 IF( 或误改 CASE WHEN）
//	正文含 /* */          → StripComments 整段剥离（23 万字节正文静默丢 1.1 万）
//
// HexShieldLiterals 把语句切分为「代码 / 字面量」两类片段：字面量按 MySQL 规则
// 解码后命中触发词并集（reDialectTrigger）的，整体转成 CAST(X'…' AS TEXT)——
// 改写器只见 hex 字符（0-9A-F），任何触发词都不可能再命中，字节级精确：
// 中文/emoji/单双引号/反斜杠/换行全部原样往返。SQLite CAST 还原为 TEXT，
// 落库存储类型、读回客户端类型、长度与比较排序行为与普通字符串字面量一致。
//
// 字符集引导符（N'…' / _utf8mb4'…'）随字面量一并消费（与 rewriteStringPrefixes
// 的剥离语义一致，否则前缀残留在 CAST 前会成裸标识符）。反引号标识符段不动
//（标识符不能转值表达式）。DDL 语句整体跳过——其字面量是模式元数据
//（COMMENT/DEFAULT），由 RewriteDDLTypes 的剥离正则消费，hex 化反而破坏剥离。
//
// 快路径：语句整体未命中触发词并集时原样返回，普通语句零开销。
package meta

import (
	"encoding/hex"
	"regexp"
	"strings"
)

// reCharsetHead 字符集引导符词体（N 与 utf8 系，_utf8mb4'x' / utf8mb3'x' 等）。
var reCharsetHead = regexp.MustCompile(`^_?[A-Za-z0-9_]*utf8[A-Za-z0-9_]*$`)

// HexShieldLiterals 将命中改写触发词的字符串字面量转成 hex 承载（v1.3.16）。
// 未命中触发词的语句/字面量原样返回；字面量未闭合原样返回（交由后端报语法错）。
func HexShieldLiterals(q string) string {
	if !reDialectTrigger.MatchString(q) {
		return q // 快路径：语句无触发词，字面量内容必不可能命中
	}
	if reIsDDL.MatchString(q) {
		return q // DDL 的字面量是模式元数据，由 RewriteDDLTypes 消费，不动
	}
	out := make([]byte, 0, len(q)+16)
	i, n := 0, len(q)
	for i < n {
		c := q[i]
		if c != '\'' && c != '"' && c != '`' {
			out = append(out, c)
			i++
			continue
		}
		j := scanMySQLQuoted(q, i)
		if j < 0 {
			out = append(out, q[i:]...) // 未闭合：原样保留剩余
			break
		}
		if c == '`' {
			out = append(out, q[i:j]...) // 反引号标识符：整段原样（内容里的 ' 不得开启字面量扫描）
			i = j
			continue
		}
		content := mysqlQuotedContent(q, i, j)
		if !reDialectTrigger.MatchString(content) {
			out = append(out, q[i:j]...) // 未命中触发词：保持原字面量（含自身转义形态）
			i = j
			continue
		}
		// 字符集引导符随字面量一并消费（已在 out 里的前缀剥掉）
		if pl := charsetPrefixLen(q, i); pl > 0 {
			out = out[:len(out)-pl]
		}
		out = append(out, "CAST(X'"...)
		out = append(out, strings.ToUpper(hex.EncodeToString([]byte(content)))...)
		out = append(out, "' AS TEXT)"...)
		i = j
	}
	return string(out)
}

// scanMySQLQuoted 从 s[i]（开引号）扫描 MySQL 引号段，返回闭引号后的下标；未闭合 -1。
// ' 与 " 按反斜杠+双写转义；` 仅双写转义（MySQL 反引号内反斜杠为普通字符）。
// 行尾孤立 \ 视为未闭合（MySQL 语义 \' 才是转义引号，字面量继续延伸）。
func scanMySQLQuoted(s string, i int) int {
	q := s[i]
	j, n := i+1, len(s)
	for j < n {
		switch s[j] {
		case '\\':
			if q == '`' {
				j++
			} else {
				j += 2
			}
		case q:
			if j+1 < n && s[j+1] == q {
				j += 2
				continue
			}
			return j + 1
		default:
			j++
		}
	}
	return -1
}

// mysqlQuotedContent 解码引号段内容（MySQL 规则：\x 消费两字符、双写引号为转义）。
// open 为开引号下标，after 为闭引号后下标（scanMySQLQuoted 的返回值）。
// \ 后跟多字节字符（≥0x80）按 MySQL 语义丢反斜杠、整个字符原样保留
//（按 UTF-8 序列拷贝，不得按单字节解码——string(byte) 会把首字节当 rune 产生乱码）。
func mysqlQuotedContent(s string, open, after int) string {
	q := s[open]
	var b strings.Builder
	b.Grow(after - open - 2)
	for k := open + 1; k < after-1; k++ {
		c := s[k]
		switch c {
		case '\\':
			if k+1 < after-1 {
				nb := s[k+1]
				if nb >= 0x80 {
					l := utf8SeqLen(nb)
					if k+l < after-1 {
						b.WriteString(s[k+1 : k+1+l])
						k += l
						continue
					}
				}
				b.WriteString(mysqlUnescapeChar(nb))
				k++
			} else {
				b.WriteByte('\\')
			}
		case q:
			b.WriteByte(q) // 配对扫描已保证段内引号均为双写转义
			k++
		default:
			b.WriteByte(c)
		}
	}
	return b.String()
}

// utf8SeqLen UTF-8 序列长度（按首字节）；非法首字节按 1 保守处理。
func utf8SeqLen(b byte) int {
	switch {
	case b < 0x80:
		return 1
	case b&0xE0 == 0xC0:
		return 2
	case b&0xF0 == 0xE0:
		return 3
	case b&0xF8 == 0xF0:
		return 4
	default:
		return 1
	}
}

// charsetPrefixLen 检查 q[:i] 结尾是否为字符集引导符（N' / _utf8mb4' / utf8'），
// 返回其字节长度（0 = 无）。与 rewriteStringPrefixes 的剥离语义保持一致。
func charsetPrefixLen(q string, i int) int {
	j := i
	for j > 0 && isWordByte(q[j-1]) {
		j--
	}
	if j == i {
		return 0
	}
	head := q[j:i]
	if len(head) == 1 && (head[0] == 'N' || head[0] == 'n') {
		return i - j
	}
	if reCharsetHead.MatchString(head) {
		return i - j
	}
	return 0
}
