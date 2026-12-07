package picomq

import (
	"encoding/json"
	"net/http"
	"strconv"
	"time"
)

type configBody struct {
	KafkaTopic     *string `json:"kafkaTopic"`
	Partitions     uint32  `json:"partitions"`
	RetentionMs    *uint64 `json:"retentionMs"`
	RetentionBytes *uint64 `json:"retentionBytes"`
	Durability     string  `json:"durability"`
}

func (o CreateOptions) headers(prefix string) http.Header {
	headers := make(http.Header)
	headers.Set("Content-Type", defaultString(o.ContentType, "application/octet-stream"))
	if o.Partitions > 0 {
		headers.Set(prefix+"-Partitions", strconv.FormatUint(uint64(o.Partitions), 10))
	}
	if o.TTL > 0 {
		headers.Set(prefix+"-TTL", strconv.FormatInt(durationSecondsCeil(o.TTL), 10))
	}
	if o.ExpiresAt != "" {
		headers.Set(prefix+"-Expires-At", o.ExpiresAt)
	}
	if o.Retention > 0 {
		headers.Set(prefix+"-Retention-Ms", strconv.FormatInt(durationMillisCeil(o.Retention), 10))
	}
	if o.RetentionBytes > 0 {
		headers.Set(prefix+"-Retention-Bytes", strconv.FormatUint(o.RetentionBytes, 10))
	}
	if o.Durability != "" {
		headers.Set(prefix+"-Durability", string(o.Durability))
	}
	if o.Closed {
		headers.Set(prefix+"-Closed", "true")
	}
	return headers
}

func readSettings(header http.Header, prefix string, info *StreamInfo) {
	info.Retention = time.Duration(headerUint(header, prefix+"-Retention-Ms")) * time.Millisecond
	info.RetentionBytes = headerUint(header, prefix+"-Retention-Bytes")
}

func (u ConfigUpdate) body() map[string]any {
	body := map[string]any{}
	if u.Retention != nil {
		var millis any
		if *u.Retention > 0 {
			millis = durationMillisCeil(*u.Retention)
		}
		body["retentionMs"] = millis
	}
	if u.RetentionBytes != nil {
		body["retentionBytes"] = nullIfZero(*u.RetentionBytes, 0)
	}
	if u.Partitions > 0 {
		body["partitions"] = u.Partitions
	}
	if u.Durability != "" {
		body["durability"] = string(u.Durability)
	}
	return body
}

func nullIfZero[T comparable](value, zero T) any {
	if value == zero {
		return nil
	}
	return value
}

func decodeConfig(data []byte) (TopicConfig, error) {
	var body configBody
	if err := json.Unmarshal(data, &body); err != nil {
		return TopicConfig{}, invalidResponse(err)
	}
	config := TopicConfig{Partitions: partitionCount(uint64(body.Partitions))}
	if body.KafkaTopic != nil {
		config.KafkaTopic = *body.KafkaTopic
	}
	if body.RetentionMs != nil {
		config.Retention = time.Duration(*body.RetentionMs) * time.Millisecond
	}
	if body.RetentionBytes != nil {
		config.RetentionBytes = *body.RetentionBytes
	}
	config.Durability = Durability(body.Durability)
	return config, nil
}

func durationSecondsCeil(value time.Duration) int64 {
	return int64((value-1)/time.Second) + 1
}

func durationMillisCeil(value time.Duration) int64 {
	return int64((value-1)/time.Millisecond) + 1
}
