package pool

import (
	"testing"
	"time"
)

func TestOutageLifecycle(t *testing.T) {
	p := testPool(t, nil)
	if _, ok := p.Outage("m"); ok {
		t.Fatal("初始不该有熔断")
	}
	p.TripOutage("m", "LITELLM_UNAVAILABLE", time.Minute)
	o, ok := p.Outage("m")
	if !ok {
		t.Fatal("触发后应处于熔断状态")
	}
	if o.Hits != 1 || o.Left(time.Now()) <= 0 {
		t.Fatalf("熔断记录不完整: %+v", o)
	}
	if _, ok := p.Outage("other"); ok {
		t.Fatal("熔断是模型维度，不该影响别的模型")
	}

	p.TripOutage("m", "LITELLM_UNAVAILABLE", time.Minute)
	o2, _ := p.Outage("m")
	if o2.Hits != 2 {
		t.Fatalf("连续熔断应累加次数，实际 %d", o2.Hits)
	}
	if len(p.Outages()) != 1 {
		t.Fatalf("快照应只含生效中的熔断，实际 %d", len(p.Outages()))
	}
}

func TestOutageExpires(t *testing.T) {
	p := testPool(t, nil)
	p.TripOutage("m", "x", 30*time.Millisecond)
	time.Sleep(60 * time.Millisecond)
	if _, ok := p.Outage("m"); ok {
		t.Fatal("到期后应自动失效（半开，允许下一次请求再试）")
	}
}

func TestTripOutageIgnoresEmpty(t *testing.T) {
	p := testPool(t, nil)
	p.TripOutage("", "x", time.Minute)
	p.TripOutage("m", "x", 0)
	if len(p.Outages()) != 0 {
		t.Fatal("空模型或非正时长不应打开熔断")
	}
}
