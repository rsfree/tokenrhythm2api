package server

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"trpool/internal/config"
)

// 首跳吃满上限后只剩"尾巴"，而尾巴不足半跳时不该再发第二跳。
//
// 证据（2026-12-11 归档）：548 个 504 里 524 个撞了第二个号——首跳 300s 用满，
// 第二跳只拿到 retry_reserve=30s，去打一个 p50=144s 的模型，回收率 0%，
// 客户端还多等 30s、上游多烧一次调用。
func TestTailRetrySkippedWhenBudgetUnderHalfHop(t *testing.T) {
	h := newHarness(t, func(c *config.PoolConfig) {
		c.UpstreamTimeout = config.Duration(200 * time.Millisecond)
		c.RetryReserve = config.Duration(150 * time.Millisecond)
		c.RetryMax = 3
	})
	h.fk.behave = func(w http.ResponseWriter, r *http.Request, secret string, n int, body []byte) {
		hangUp(r)
	}
	resp, body := h.do(t, http.MethodPost, "/v1/chat/completions", chatBody, nil)
	if resp.StatusCode != 504 {
		t.Fatalf("应回 504，实际 %d %s", resp.StatusCode, body)
	}
	if c := h.fk.count(); c != 1 {
		t.Fatalf("剩余预算不足半跳时不该重试，实际打了 %d 次上游", c)
	}
}

// 同一个模型在两把以上的号上撞出同一个 503：这是"上游该模型整体不可用"，
// 不是某把号坏了。第二个请求应该直接 503 + Retry-After，不再打上游。
func TestModelOutageFailsFast(t *testing.T) {
	h := newHarness(t, func(c *config.PoolConfig) {
		d := config.Duration(30 * time.Second)
		c.ModelOutageCooldown = &d
		c.RetryMax = 3
	})
	h.fk.behave = func(w http.ResponseWriter, r *http.Request, secret string, n int, body []byte) {
		w.WriteHeader(503)
		_, _ = io.WriteString(w, `{"code":"LITELLM_UNAVAILABLE","message":"upstream unavailable"}`)
	}

	resp, body := h.do(t, http.MethodPost, "/v1/chat/completions", chatBody, nil)
	if resp.StatusCode != 503 {
		t.Fatalf("首次应回 503，实际 %d %s", resp.StatusCode, body)
	}
	if _, ok := h.pool.Outage("glm-5.1"); !ok {
		t.Fatal("两把号都 503 之后应打开模型级熔断")
	}
	first := h.fk.count()
	if first < 2 {
		t.Fatalf("首次应撞到 >=2 把号才判定为全量不可用，实际 %d", first)
	}

	resp2, body2 := h.do(t, http.MethodPost, "/v1/chat/completions", chatBody, nil)
	if resp2.StatusCode != 503 {
		t.Fatalf("熔断期内应回 503，实际 %d %s", resp2.StatusCode, body2)
	}
	if resp2.Header.Get("Retry-After") == "" {
		t.Fatal("熔断应带 Retry-After，让客户端知道等多久")
	}
	if got := h.fk.count(); got != first {
		t.Fatalf("熔断期内不该再打上游，实际从 %d 增到 %d", first, got)
	}
	if !strings.Contains(body2, "service_unavailable_error") {
		t.Fatalf("对外应是标准 503 信封，实际 %s", body2)
	}
}

// 熔断关掉时行为不变：每个请求都正常撞号（回归保护）。
func TestModelOutageDisabledByZero(t *testing.T) {
	h := newHarness(t, func(c *config.PoolConfig) {
		zero := config.Duration(0)
		c.ModelOutageCooldown = &zero
		c.RetryMax = 2
	})
	h.fk.behave = func(w http.ResponseWriter, r *http.Request, secret string, n int, body []byte) {
		w.WriteHeader(503)
		_, _ = io.WriteString(w, `{"code":"LITELLM_UNAVAILABLE","message":"upstream unavailable"}`)
	}
	h.do(t, http.MethodPost, "/v1/chat/completions", chatBody, nil)
	first := h.fk.count()
	h.do(t, http.MethodPost, "/v1/chat/completions", chatBody, nil)
	if got := h.fk.count(); got <= first {
		t.Fatalf("熔断关闭时应继续撞上游，实际 %d -> %d", first, got)
	}
	if _, ok := h.pool.Outage("glm-5.1"); ok {
		t.Fatal("熔断关闭时不该有熔断记录")
	}
}

// 强制 thinking 的模型：客户端显式的 reasoning_effort=none 在出站前被摘掉。
// 依据：上游 400 "requires adaptive thinking; reasoning effort none is not allowed"。
func TestParamFixDropsReasoningNone(t *testing.T) {
	h := newHarness(t, nil)
	h.fk.behave = func(w http.ResponseWriter, r *http.Request, secret string, n int, body []byte) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"ok","choices":[{"message":{"content":"hi"}}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`)
	}
	body := `{"model":"minimax-m3.1-flash","messages":[{"role":"user","content":"hi"}],"reasoning_effort":"none","max_tokens":8}`
	resp, respBody := h.do(t, http.MethodPost, "/v1/chat/completions", body, nil)
	if resp.StatusCode != 200 {
		t.Fatalf("应 200，实际 %d %s", resp.StatusCode, respBody)
	}
	hits := h.fk.hits()
	if len(hits) == 0 {
		t.Fatal("没有打到上游")
	}
	var sent map[string]any
	if err := json.Unmarshal([]byte(hits[0].body), &sent); err != nil {
		t.Fatalf("上游收到的不是 JSON: %v", err)
	}
	if _, ok := sent["reasoning_effort"]; ok {
		t.Fatalf("reasoning_effort 应被摘掉，实际上游收到 %s", hits[0].body)
	}
	if sent["max_tokens"] != float64(8) {
		t.Fatalf("其他字段不能被改写，实际 %s", hits[0].body)
	}
}

// 非 thinking 族的模型原样透传：不许顺手改别人的请求体。
func TestParamFixLeavesOtherModelsAlone(t *testing.T) {
	h := newHarness(t, nil)
	h.fk.behave = func(w http.ResponseWriter, r *http.Request, secret string, n int, body []byte) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"ok","choices":[{"message":{"content":"hi"}}]}`)
	}
	body := `{"model":"glm-5.1","messages":[{"role":"user","content":"hi"}],"reasoning_effort":"none"}`
	if resp, _ := h.do(t, http.MethodPost, "/v1/chat/completions", body, nil); resp.StatusCode != 200 {
		t.Fatalf("应 200，实际 %d", resp.StatusCode)
	}
	hits := h.fk.hits()
	if len(hits) == 0 || !strings.Contains(hits[0].body, `"reasoning_effort":"none"`) {
		t.Fatalf("非 thinking 族应原样透传，实际 %q", hits[0].body)
	}
}

// 归档里失败请求的"合计行"默认不进历史查询：否则失败数会被算成尝试数。
func TestFailureSummaryExcludedFromArchiveQuery(t *testing.T) {
	h := newHarness(t, nil)
	h.fk.behave = func(w http.ResponseWriter, r *http.Request, secret string, n int, body []byte) {
		w.WriteHeader(429)
		_, _ = io.WriteString(w, `{"error":{"code":"INSUFFICIENT_BALANCE","message":"no money"}}`)
	}
	h.do(t, http.MethodPost, "/v1/chat/completions", chatBody, nil)

	// 环形缓冲里两种行都在（面板按 summary 标记区分展示）。
	var summaries, attempts int
	for _, e := range h.log.Recent(50) {
		if e.Summary {
			summaries++
		} else {
			attempts++
		}
	}
	if summaries != 1 {
		t.Fatalf("一次失败请求应恰好有一条合计行，实际 %d", summaries)
	}
	if attempts == 0 {
		t.Fatal("尝试行不该被吞掉")
	}
}
