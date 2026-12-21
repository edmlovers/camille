package engine

import "encoding/json"

// Codec serializes and deserializes workflow and step payloads.
// Even in Embedded mode, all inputs and outputs pass through Codec to guarantee
// seamless graduation to Standalone mode.
type Codec interface {
	Marshal(v any) ([]byte, error)
	Unmarshal(data []byte, v any) error
}

// JSONCodec is the default Codec using encoding/json.
type JSONCodec struct{}

func (JSONCodec) Marshal(v any) ([]byte, error) {
	return json.Marshal(v)
}

func (JSONCodec) Unmarshal(data []byte, v any) error {
	return json.Unmarshal(data, v)
}
