package pool

import "time"

// Outage 是"某个模型在上游整体不可用"的短熔断。
//
// 为什么不复用号级熔断：503 LITELLM_UNAVAILABLE 说的不是"这把号坏了"，
// 而是"这个模型的上游节点现在不服务"。2026-12-11 的归档里，738 条 503 全部
// 来自 minimax-m3.1-flash，集中在三个时间窗；每个请求都撞满 3 把号才回 503，
// 白烧 549 次上游调用。号级熔断解决不了这个问题——换号救不了上游整体不可用。
//
// 语义：
//   - 触发条件由调用方判定（同一模型、>=2 把号、同一类 5xx），在 handler 里；
//   - 熔断期内请求直接 503 + Retry-After，不打上游、不占租约；
//   - 到期即放行（半开）：第一个放行的请求若再次失败会立刻重新熔断，
//     不需要额外的探测协程。
type Outage struct {
	Model  string    `json:"model"`
	Reason string    `json:"reason,omitempty"`
	Until  time.Time `json:"until"`
	// Hits 是连续熔断次数，用来区分"抖一下"和"这个模型整天不可用"。
	Hits int `json:"hits"`
}

// Left 返回剩余秒数（向上取整，避免 Retry-After: 0）。
func (o Outage) Left(now time.Time) int {
	if d := o.Until.Sub(now); d > 0 {
		return int(d/time.Second) + 1
	}
	return 0
}

// TripOutage 打开/续期某个模型的熔断。
func (p *Pool) TripOutage(model, reason string, d time.Duration) {
	if model == "" || d <= 0 {
		return
	}
	now := time.Now()
	p.mu.Lock()
	if p.outages == nil {
		p.outages = map[string]*Outage{}
	}
	o := p.outages[model]
	if o == nil {
		o = &Outage{Model: model}
		p.outages[model] = o
	}
	o.Hits++
	o.Reason = truncate(reason, 200)
	if until := now.Add(d); until.After(o.Until) {
		o.Until = until
	}
	p.mu.Unlock()
	p.notify()
}

// Outage 返回该模型当前生效的熔断（顺手清过期项）。
func (p *Pool) Outage(model string) (Outage, bool) {
	if model == "" {
		return Outage{}, false
	}
	now := time.Now()
	p.mu.Lock()
	defer p.mu.Unlock()
	o, ok := p.outages[model]
	if !ok {
		return Outage{}, false
	}
	if !now.Before(o.Until) {
		delete(p.outages, model)
		return Outage{}, false
	}
	return *o, true
}

// Outages 是面板用的全量快照（只含生效中的）。
func (p *Pool) Outages() []Outage {
	now := time.Now()
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]Outage, 0, len(p.outages))
	for m, o := range p.outages {
		if !now.Before(o.Until) {
			delete(p.outages, m)
			continue
		}
		out = append(out, *o)
	}
	return out
}
