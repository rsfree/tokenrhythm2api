package params

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestDropsReasoningNoneForThinkingFamily(t *testing.T) {
	body := []byte(`{"model":"minimax-m3.1-flash","reasoning_effort":"none","messages":[]}`)
	out, notes := Fix("minimax-m3.1-flash", body, nil)
	if out == nil {
		t.Fatal("命中必拒形态时应返回改写后的 body")
	}
	var obj map[string]any
	if err := json.Unmarshal(out, &obj); err != nil {
		t.Fatal(err)
	}
	if _, ok := obj["reasoning_effort"]; ok {
		t.Fatalf("reasoning_effort 应被删除：%s", out)
	}
	if len(notes) == 0 || !strings.Contains(notes[0], "adaptive thinking") {
		t.Fatalf("应给出可解释的说明，实际 %v", notes)
	}
}

// 大小写/别名变体走前缀匹配：MiniMax-M3.1-Flash-250901 同样命中。
func TestFamilyPrefixMatchIsCaseInsensitive(t *testing.T) {
	body := []byte(`{"reasoning_effort":"NONE"}`)
	if out, _ := Fix("MiniMax-M3.1-Flash-250901", body, nil); out == nil {
		t.Fatal("前缀匹配应命中日期后缀/大小写变体")
	}
}

// 非 none 的取值不动：adaptive/medium 都是合法配置。
func TestKeepsOtherEffortValues(t *testing.T) {
	for _, v := range []string{"adaptive", "medium", "high"} {
		body := []byte(`{"reasoning_effort":"` + v + `"}`)
		if out, _ := Fix("minimax-m3.1-flash", body, nil); out != nil {
			t.Fatalf("reasoning_effort=%s 不该被改写", v)
		}
	}
}

// 不在 thinking 族里的模型一律不动（不许顺手改别人的请求体）。
func TestIgnoresOtherModels(t *testing.T) {
	body := []byte(`{"reasoning_effort":"none"}`)
	if out, _ := Fix("glm-5.1", body, nil); out != nil {
		t.Fatal("glm-5.1 不该被改写")
	}
}

// 字段缺失、非字符串、非法 JSON 都不能崩，也不能改。
func TestLeavesUnexpectedShapesAlone(t *testing.T) {
	cases := [][]byte{
		nil,
		[]byte(`not json`),
		[]byte(`{"messages":[]}`),
		[]byte(`{"reasoning_effort":{"mode":"none"}}`),
		[]byte(`[]`),
	}
	for _, in := range cases {
		if out, _ := Fix("minimax-m3.1-flash", in, nil); out != nil {
			t.Fatalf("异常形态不该被改写: %s", in)
		}
	}
}

// 配置里给了模型族就按配置走，不再用内置默认值。
func TestCustomFamilies(t *testing.T) {
	body := []byte(`{"reasoning_effort":"none"}`)
	if out, _ := Fix("minimax-m3.1-flash", body, []string{"glm-9"}); out != nil {
		t.Fatal("配了自定义族后不该再命中内置默认族")
	}
	if out, _ := Fix("glm-9-turbo", body, []string{"glm-9"}); out == nil {
		t.Fatal("自定义族应生效")
	}
}
