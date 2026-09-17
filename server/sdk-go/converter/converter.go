// Package converter provides data conversion utilities for the Velocity SDK.
package converter

import (
	"encoding/json"

	common "github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/api/common/v1"
)

// Payload represents a serialized data payload.
type Payload = common.Payload

// Payloads is a collection of Payload.
type Payloads = common.Payloads

// DataConverter is the interface for converting between Go values and Payloads.
type DataConverter interface {
	ToPayload(value interface{}) (*Payload, error)
	FromPayload(payload *Payload, valuePtr interface{}) error
	ToPayloads(values ...interface{}) (*Payloads, error)
	FromPayloads(payloads *Payloads, valuePtrs ...interface{}) error
}

// PayloadConverter converts a single value to/from a Payload.
type PayloadConverter interface {
	ToPayload(value interface{}) (*Payload, error)
	FromPayload(payload *Payload, valuePtr interface{}) error
	Encoding() string
}

// ─── Default Data Converter ──────────────────────────────────────────────────────

type compositeDataConverter struct {
	converters []PayloadConverter
}

// NewCompositeDataConverter creates a DataConverter from multiple PayloadConverters.
func NewCompositeDataConverter(converters ...PayloadConverter) DataConverter {
	return &compositeDataConverter{converters: converters}
}

func (c *compositeDataConverter) ToPayload(value interface{}) (*Payload, error) {
	for _, conv := range c.converters {
		p, err := conv.ToPayload(value)
		if err != nil {
			continue
		}
		if p != nil {
			return p, nil
		}
	}
	return nil, nil
}

func (c *compositeDataConverter) FromPayload(payload *Payload, valuePtr interface{}) error {
	for _, conv := range c.converters {
		if err := conv.FromPayload(payload, valuePtr); err == nil {
			return nil
		}
	}
	return nil
}

func (c *compositeDataConverter) ToPayloads(values ...interface{}) (*Payloads, error) {
	result := &Payloads{}
	for _, v := range values {
		p, err := c.ToPayload(v)
		if err != nil {
			return nil, err
		}
		result.Payloads = append(result.Payloads, p)
	}
	return result, nil
}

func (c *compositeDataConverter) FromPayloads(payloads *Payloads, valuePtrs ...interface{}) error {
	for i, p := range payloads.Payloads {
		if i < len(valuePtrs) {
			if err := c.FromPayload(p, valuePtrs[i]); err != nil {
				return err
			}
		}
	}
	return nil
}

// ─── JSON Payload Converter ──────────────────────────────────────────────────────

type jsonPayloadConverter struct{}

// NewJSONPayloadConverter creates a JSON-based PayloadConverter.
func NewJSONPayloadConverter() PayloadConverter {
	return &jsonPayloadConverter{}
}

func (c *jsonPayloadConverter) ToPayload(value interface{}) (*Payload, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	return &Payload{
		Metadata: map[string][]byte{"encoding": []byte("json/plain")},
		Data:     data,
	}, nil
}

func (c *jsonPayloadConverter) FromPayload(payload *Payload, valuePtr interface{}) error {
	return json.Unmarshal(payload.Data, valuePtr)
}

func (c *jsonPayloadConverter) Encoding() string { return "json/plain" }

// ─── Nil Payload Converter ───────────────────────────────────────────────────────

type nilPayloadConverter struct{}

// NewNilPayloadConverter creates a converter for nil values.
func NewNilPayloadConverter() PayloadConverter {
	return &nilPayloadConverter{}
}

func (c *nilPayloadConverter) ToPayload(value interface{}) (*Payload, error) {
	if value != nil {
		return nil, nil
	}
	return &Payload{
		Metadata: map[string][]byte{"encoding": []byte("binary/null")},
	}, nil
}

func (c *nilPayloadConverter) FromPayload(payload *Payload, valuePtr interface{}) error {
	return nil
}

func (c *nilPayloadConverter) Encoding() string { return "binary/null" }

// ─── Byte Slice Payload Converter ────────────────────────────────────────────────

type byteSlicePayloadConverter struct{}

// NewByteSlicePayloadConverter creates a converter for []byte values.
func NewByteSlicePayloadConverter() PayloadConverter {
	return &byteSlicePayloadConverter{}
}

func (c *byteSlicePayloadConverter) ToPayload(value interface{}) (*Payload, error) {
	if b, ok := value.([]byte); ok {
		return &Payload{
			Metadata: map[string][]byte{"encoding": []byte("binary/plain")},
			Data:     b,
		}, nil
	}
	return nil, nil
}

func (c *byteSlicePayloadConverter) FromPayload(payload *Payload, valuePtr interface{}) error {
	if ptr, ok := valuePtr.(*[]byte); ok {
		*ptr = payload.Data
		return nil
	}
	return nil
}

func (c *byteSlicePayloadConverter) Encoding() string { return "binary/plain" }

// ─── Proto Payload Converter ─────────────────────────────────────────────────────

type protoPayloadConverter struct{}

// NewProtoPayloadConverter creates a protobuf PayloadConverter.
func NewProtoPayloadConverter() PayloadConverter {
	return &protoPayloadConverter{}
}

func (c *protoPayloadConverter) ToPayload(value interface{}) (*Payload, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	return &Payload{
		Metadata: map[string][]byte{"encoding": []byte("binary/protobuf")},
		Data:     data,
	}, nil
}

func (c *protoPayloadConverter) FromPayload(payload *Payload, valuePtr interface{}) error {
	return json.Unmarshal(payload.Data, valuePtr)
}

func (c *protoPayloadConverter) Encoding() string { return "binary/protobuf" }

// ─── Proto JSON Payload Converter ────────────────────────────────────────────────

type protoJSONPayloadConverter struct{}

// NewProtoJSONPayloadConverter creates a protobuf-JSON PayloadConverter.
func NewProtoJSONPayloadConverter() PayloadConverter {
	return &protoJSONPayloadConverter{}
}

func (c *protoJSONPayloadConverter) ToPayload(value interface{}) (*Payload, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	return &Payload{
		Metadata: map[string][]byte{"encoding": []byte("json/protobuf")},
		Data:     data,
	}, nil
}

func (c *protoJSONPayloadConverter) FromPayload(payload *Payload, valuePtr interface{}) error {
	return json.Unmarshal(payload.Data, valuePtr)
}

func (c *protoJSONPayloadConverter) Encoding() string { return "json/protobuf" }

// ─── Default Instance ────────────────────────────────────────────────────────────

var defaultDataConverter DataConverter = NewCompositeDataConverter(
	NewNilPayloadConverter(),
	NewByteSlicePayloadConverter(),
	NewProtoPayloadConverter(),
	NewProtoJSONPayloadConverter(),
	NewJSONPayloadConverter(),
)

// GetDefaultDataConverter returns the default DataConverter.
func GetDefaultDataConverter() DataConverter {
	return defaultDataConverter
}
