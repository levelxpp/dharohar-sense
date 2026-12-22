package forecast

import (
	"math"
	"testing"
)

// The Go forward pass must match PyTorch on the vectors exported with the model.
func TestMatchesPyTorch(t *testing.T) {
	m, err := Default()
	if err != nil {
		t.Fatal(err)
	}
	if len(m.TestInputs) == 0 {
		t.Fatal("model has no test vectors")
	}
	worst := 0.0
	for i, in := range m.TestInputs {
		got := m.Predict(in)
		for k, want := range m.TestOut[i] {
			if d := math.Abs(float64(got[k] - want)); d > worst {
				worst = d
			}
		}
	}
	if worst > 0.01 { // centimetres
		t.Fatalf("max difference from PyTorch: %.5f cm", worst)
	}
	t.Logf("max difference from PyTorch: %.6f cm over %d vectors", worst, len(m.TestInputs))
}

func BenchmarkPredict(b *testing.B) {
	m, _ := Default()
	in := m.TestInputs[0]
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		m.Predict(in)
	}
}
