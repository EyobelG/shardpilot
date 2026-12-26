package pas

import (
	"encoding/json"
	"math"
	"os"
)

// ModelWeights holds exported linear surrogate weights for sub-millisecond
// in-process load forecasting inside Go.
type ModelWeights struct {
	FeatureNames []string  `json:"feature_names"`
	Weights      []float64 `json:"weights"`
	Bias         float64   `json:"bias"`
}

// LocalPredictor runs sub-millisecond in-process QPS forecasting in Go.
type LocalPredictor struct {
	model ModelWeights
}

// LoadLocalPredictor loads exported model_weights.json from disk.
func LoadLocalPredictor(path string) (*LocalPredictor, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var m ModelWeights
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, err
	}
	return &LocalPredictor{model: m}, nil
}

// Predict computes the forecasted QPS from the 10-element feature vector.
func (lp *LocalPredictor) Predict(features [10]float64) float64 {
	sum := lp.model.Bias
	for i := 0; i < len(lp.model.Weights) && i < len(features); i++ {
		sum += lp.model.Weights[i] * features[i]
	}
	return math.Max(0, sum)
}
