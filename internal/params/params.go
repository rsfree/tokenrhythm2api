// Package params 对入站请求体做"已知必拒形态"的最小改写。
//
// 判据只有一条：**上游明确说过这个形态不收，且删掉它不改变客户端语义**。
// 不满足这两条的一律不改——网关静默改参数比报错更坏，客户端会以为自己发的东西生效了。
//
// 现存唯一规则：模型强制 adaptive thinking 时，客户端显式传 `reasoning_effort: "none"`
// 是必拒形态（"none" 表达的是"不要思考"，与模型能力直接冲突）。删掉这个显式 none，
// 让模型走自己要求的默认档，与客户端"不要额外思考配置"的意图一致。
package params

import (
	"bytes"
	"encoding/json"
	"strings"
)

// DefaultThinkingFamilies 是"上游要求必须思考"的模型族前缀（小写，前缀匹配）。
//
// 依据：2026-12-11 生产归档里 256 个 400 全部命中
// `invalid params, model "MiniMax-M3.1-Flash" requires adaptive thinking;
// reasoning effort none is not allowed (2013)`，集中在 minimax-m3.1-flash。
// 拿到新的上游证据再加族——不要凭猜测扩大范围。
var DefaultThinkingFamilies = []string{"minimax-m3.1"}

// Fix 返回改写后的 body 与生效说明。没命中任何规则时返回 (nil, nil)，
// 调用方据此保持原 body 不动（连字节级重排都不做）。
func Fix(model string, body []byte, families []string) ([]byte, []string) {
	if len(body) == 0 || !requiresThinking(model, families) {
		return nil, nil
	}
	var obj map[string]json.RawMessage
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(&obj); err != nil || obj == nil {
		return nil, nil
	}
	raw, ok := obj["reasoning_effort"]
	if !ok {
		return nil, nil
	}
	var effort string
	if err := json.Unmarshal(raw, &effort); err != nil {
		// 不是字符串（上游可能接受对象/数字），不动。
		return nil, nil
	}
	if !strings.EqualFold(strings.TrimSpace(effort), "none") {
		return nil, nil
	}
	delete(obj, "reasoning_effort")
	out, err := json.Marshal(obj)
	if err != nil {
		return nil, nil
	}
	return out, []string{"已移除 reasoning_effort=none（" + model + " 强制 adaptive thinking）"}
}

func requiresThinking(model string, families []string) bool {
	m := strings.ToLower(strings.TrimSpace(model))
	if m == "" {
		return false
	}
	if len(families) == 0 {
		families = DefaultThinkingFamilies
	}
	for _, f := range families {
		f = strings.ToLower(strings.TrimSpace(f))
		if f != "" && strings.HasPrefix(m, f) {
			return true
		}
	}
	return false
}
