package pipeline

import (
	"crypto/sha256"
	"encoding/hex"
)

// identity.go — T5：终端身份派生。
//
// 这里刻意把「身份算法」从 write.go 的 EndpointIdFromFingerprint 旁边再暴露一个
// 名字（ComputeEndpointID），原因不是重复实现，而是给接入流水线的上游调用方一个
// 语义明确的入口：上游拿到的是 (serial_no, asset_no, bastion_account) 三元组，
// 它要的是「算出 endpoint_id」，而不是「从指纹文档里取 endpoint_id」。两个函数
// 必须字节级等价，测试会锁定这一点；任何一边改了分隔符而另一边没改，都会让
// 注册行与堡垒机侧的身份对不上，属于必须当场发现的回归。

// ComputeEndpointID 派生 endpoint_id：
//
//	sha256(serial_no + NUL + asset_no + NUL + bastion_account) → 64 位小写 hex
//
// NUL 分隔符是承重的：医院里的序列号与资产编号都是运维手输的任意字符串，
// ("AB","C","x") 与 ("A","BC","x") 如果没有分隔符就会哈希成同一个 id，
// 把两台不同终端的审计链合并到一起。规则与 EndpointIdFromFingerprint
// （internal/pipeline/write.go:61）完全一致，返回值可直接互换。
func ComputeEndpointID(serialNo, assetNo, bastionAccount string) string {
	h := sha256.New()
	h.Write([]byte(serialNo))
	h.Write([]byte{0})
	h.Write([]byte(assetNo))
	h.Write([]byte{0})
	h.Write([]byte(bastionAccount))
	return hex.EncodeToString(h.Sum(nil))
}

// HashAccount 把堡垒机账号压成 8 位十六进制摘要，用于在日志、审计与
// 对外展示中引用账号而不泄露明文账号名。取 sha256 的前 8 个 hex 字符
// （32 bit 空间）：足够让人眼区分不同账号，又短到能塞进面板的窄列。
//
// 注意它不是 endpoint_id 的替代品 —— 账号只是身份三元组中的一项；
// 相同账号下不同序列号的终端仍然有不同的 endpoint_id。
func HashAccount(account string) string {
	sum := sha256.Sum256([]byte(account))
	return hex.EncodeToString(sum[:])[:8]
}
