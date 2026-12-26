package pas

import (
	"path/filepath"
	"testing"
)

func TestLocalPredictor(t *testing.T) {
	weightsPath := filepath.Join("..", "..", "ml", "forecaster", "model_weights.json")
	lp, err := LoadLocalPredictor(weightsPath)
	if err != nil {
		t.Fatalf("LoadLocalPredictor failed: %v", err)
	}
	pred := lp.Predict([10]float64{320, 300, 280, 260, 290, 22, 18, 0.64, 0.04, 2.5})
	if pred <= 0 {
		t.Fatalf("expected positive prediction, got %f", pred)
	}
}
