// Package forecast runs the flood forecaster inside the Go alert engine.
//
// The model is trained in PyTorch (ml/train_forecast.py) and exported as plain JSON
// weights; this file re-implements the GRU forward pass with PyTorch's exact equations
// (gate order r, z, n), so no Python or ML runtime is needed in production. A unit test
// checks the Go output against PyTorch's on test vectors shipped inside the model file.
//
//	r  = σ(W_ir x + b_ir + W_hr h + b_hr)
//	z  = σ(W_iz x + b_iz + W_hz h + b_hz)
//	n  = tanh(W_in x + b_in + r ⊙ (W_hn h + b_hn))
//	h' = (1 − z) ⊙ n + z ⊙ h
package forecast

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"math"
	"os"
)

//go:embed flood_gru.json
var embedded []byte

// Model is a single-layer GRU followed by a linear head that predicts the change in
// level at each horizon (residual on the current level).
type Model struct {
	Input      int           `json:"input"`
	Hidden     int           `json:"hidden"`
	History    int           `json:"history_minutes"`
	Horizons   []int         `json:"horizons_min"`
	Scale      float32       `json:"scale"`
	WIH        [][]float32   `json:"w_ih"` // [3H][I]
	WHH        [][]float32   `json:"w_hh"` // [3H][H]
	BIH        []float32     `json:"b_ih"`
	BHH        []float32     `json:"b_hh"`
	HeadW      [][]float32   `json:"head_w"` // [K][H]
	HeadB      []float32     `json:"head_b"`
	Residual   bool          `json:"residual"`
	TestInputs [][][]float32 `json:"test_inputs"`
	TestOut    [][]float32   `json:"test_outputs"`
}

// Default loads the model compiled into the binary.
func Default() (*Model, error) { return parse(embedded) }

// Load reads a model file.
func Load(path string) (*Model, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return parse(b)
}

func parse(b []byte) (*Model, error) {
	var m Model
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, err
	}
	h := m.Hidden
	if len(m.WIH) != 3*h || len(m.WHH) != 3*h || len(m.BIH) != 3*h || len(m.BHH) != 3*h || len(m.HeadW) != len(m.Horizons) {
		return nil, fmt.Errorf("forecast: model shapes do not match hidden=%d", h)
	}
	return &m, nil
}

func sigmoid(x float32) float32 { return float32(1 / (1 + math.Exp(-float64(x)))) }
func tanh(x float32) float32    { return float32(math.Tanh(float64(x))) }

// Predict takes History steps of [level, village_mean, district_max] in centimetres and
// returns the forecast level (cm) at each horizon.
func (m *Model) Predict(seq [][]float32) []float32 {
	H := m.Hidden
	h := make([]float32, H)
	gi := make([]float32, 3*H)
	gh := make([]float32, 3*H)
	x := make([]float32, m.Input)
	for _, step := range seq {
		for i := range x {
			x[i] = step[i] / m.Scale
		}
		for j := 0; j < 3*H; j++ {
			s := m.BIH[j]
			for i, w := range m.WIH[j] {
				s += w * x[i]
			}
			gi[j] = s
			s = m.BHH[j]
			for i, w := range m.WHH[j] {
				s += w * h[i]
			}
			gh[j] = s
		}
		for j := 0; j < H; j++ {
			r := sigmoid(gi[j] + gh[j])
			z := sigmoid(gi[H+j] + gh[H+j])
			n := tanh(gi[2*H+j] + r*gh[2*H+j])
			h[j] = (1-z)*n + z*h[j]
		}
	}
	out := make([]float32, len(m.Horizons))
	last := seq[len(seq)-1][0] / m.Scale
	for k := range out {
		s := m.HeadB[k]
		for j, w := range m.HeadW[k] {
			s += w * h[j]
		}
		if m.Residual {
			s += last
		}
		out[k] = s * m.Scale
	}
	return out
}
