package kafka

import (
	"fmt"
	"sort"
	"strconv"
	"time"
)

// --- 32: DescribeConfigs (v0-v4, flex >= 4) ---

const (
	configResourceTopic  int8 = 2
	configResourceBroker int8 = 4

	configSourceDynamicTopic  int8 = 1
	configSourceDynamicBroker int8 = 2
	configSourceStaticBroker  int8 = 4
	configSourceDefault       int8 = 5

	configTypeBoolean int8 = 1
	configTypeString  int8 = 2
	configTypeInt     int8 = 3
	configTypeLong    int8 = 5
)

type describeConfigEntry struct {
	name          string
	value         *string
	readOnly      bool
	isDefault     bool
	source        int8
	isSensitive   bool
	configType    int8
	documentation *string
}

func (s *Service) buildTopicDescribeConfigs(t *Topic) []describeConfigEntry {
	retMsVal := "-1"
	if s.retentionMs > 0 {
		retMsVal = strconv.FormatInt(s.retentionMs, 10)
	}
	byName := map[string]describeConfigEntry{
		"cleanup.policy": {
			name:          "cleanup.policy",
			value:         strPtr("delete"),
			readOnly:      false,
			isDefault:     true,
			source:        configSourceDefault,
			configType:    configTypeString,
			documentation: strPtr("Log cleanup policy for old segments (delete or compact)."),
		},
		"retention.ms": {
			name:          "retention.ms",
			value:         strPtr(retMsVal),
			readOnly:      false,
			isDefault:     true,
			source:        configSourceDefault,
			configType:    configTypeLong,
			documentation: strPtr("Maximum time in milliseconds to retain sealed segments before eviction (-1 = disabled)."),
		},
		"retention.bytes": {
			name:          "retention.bytes",
			value:         strPtr(strconv.FormatInt(s.logs.retentionBytes, 10)),
			readOnly:      false,
			isDefault:     true,
			source:        configSourceDefault,
			configType:    configTypeLong,
			documentation: strPtr("Maximum size in bytes a partition log can grow before old segments are discarded."),
		},
		"segment.bytes": {
			name:          "segment.bytes",
			value:         strPtr(strconv.FormatInt(s.logs.segmentMaxBytes, 10)),
			readOnly:      false,
			isDefault:     true,
			source:        configSourceDefault,
			configType:    configTypeInt,
			documentation: strPtr("Maximum size in bytes of a single partition log segment file."),
		},
		"num.partitions": {
			name:          "num.partitions",
			value:         strPtr(strconv.Itoa(int(t.NumPartitions))),
			readOnly:      true,
			isDefault:     int(t.NumPartitions) == s.numPartitions,
			source:        configSourceDefault,
			configType:    configTypeInt,
			documentation: strPtr("Number of partitions configured for this topic."),
		},
	}

	for k, v := range t.Configs {
		val := v
		if entry, exists := byName[k]; exists {
			entry.value = &val
			entry.isDefault = false
			entry.source = configSourceDynamicTopic
			byName[k] = entry
		} else {
			byName[k] = describeConfigEntry{
				name:       k,
				value:      &val,
				readOnly:   false,
				isDefault:  false,
				source:     configSourceDynamicTopic,
				configType: configTypeString,
			}
		}
	}

	out := make([]describeConfigEntry, 0, len(byName))
	for _, e := range byName {
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].name < out[j].name })
	return out
}

func (s *Service) buildBrokerDescribeConfigs() []describeConfigEntry {
	retMsVal := "-1"
	if s.retentionMs > 0 {
		retMsVal = strconv.FormatInt(s.retentionMs, 10)
	}
	byName := map[string]describeConfigEntry{
		"auto.create.topics.enable": {
			name:          "auto.create.topics.enable",
			value:         strPtr(strconv.FormatBool(s.autoCreateTopics)),
			readOnly:      true,
			isDefault:     false,
			source:        configSourceStaticBroker,
			configType:    configTypeBoolean,
			documentation: strPtr("Enable auto creation of topics on the broker."),
		},
		"cleanup.policy": {
			name:          "cleanup.policy",
			value:         strPtr("delete"),
			readOnly:      false,
			isDefault:     true,
			source:        configSourceDefault,
			configType:    configTypeString,
			documentation: strPtr("Default log cleanup policy."),
		},
		"num.partitions": {
			name:          "num.partitions",
			value:         strPtr(strconv.Itoa(s.numPartitions)),
			readOnly:      true,
			isDefault:     false,
			source:        configSourceStaticBroker,
			configType:    configTypeInt,
			documentation: strPtr("Default number of log partitions per topic."),
		},
		"retention.bytes": {
			name:          "retention.bytes",
			value:         strPtr(strconv.FormatInt(s.logs.retentionBytes, 10)),
			readOnly:      false,
			isDefault:     false,
			source:        configSourceStaticBroker,
			configType:    configTypeLong,
			documentation: strPtr("Default maximum log retention budget in bytes."),
		},
		"retention.ms": {
			name:          "retention.ms",
			value:         strPtr(retMsVal),
			readOnly:      false,
			isDefault:     s.retentionMs == 0,
			source:        configSourceStaticBroker,
			configType:    configTypeLong,
			documentation: strPtr("Default maximum segment retention age in milliseconds (-1 = disabled)."),
		},
		"segment.bytes": {
			name:          "segment.bytes",
			value:         strPtr(strconv.FormatInt(s.logs.segmentMaxBytes, 10)),
			readOnly:      false,
			isDefault:     true,
			source:        configSourceStaticBroker,
			configType:    configTypeInt,
			documentation: strPtr("Default maximum size of a single log segment file in bytes."),
		},
	}

	for k, v := range s.logs.BrokerConfigsSnapshot() {
		val := v
		if entry, exists := byName[k]; exists {
			entry.value = &val
			entry.isDefault = false
			entry.source = configSourceDynamicBroker
			byName[k] = entry
		} else {
			byName[k] = describeConfigEntry{
				name:       k,
				value:      &val,
				readOnly:   false,
				isDefault:  false,
				source:     configSourceDynamicBroker,
				configType: configTypeString,
			}
		}
	}

	out := make([]describeConfigEntry, 0, len(byName))
	for _, e := range byName {
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].name < out[j].name })
	return out
}

func (s *Service) handleDescribeConfigs(rc requestContext, r *wireReader) ([]byte, bool, error) {
	resCount, err := r.readArrayLen(rc.flex)
	if err != nil {
		return nil, false, err
	}
	type resReq struct {
		resType int8
		resName string
		keys    map[string]struct{} // nil = all configs
	}
	reqs := make([]resReq, 0, safeCap(resCount, r.remaining()))
	for i := 0; i < resCount; i++ {
		rt, err := r.readInt8()
		if err != nil {
			return nil, false, err
		}
		rn, err := r.readFlexString(rc.flex)
		if err != nil {
			return nil, false, err
		}
		kc, err := r.readArrayLen(rc.flex)
		if err != nil {
			return nil, false, err
		}
		var keys map[string]struct{}
		if kc >= 0 {
			keys = make(map[string]struct{}, safeCap(kc, r.remaining()))
			for j := 0; j < kc; j++ {
				k, err := r.readFlexString(rc.flex)
				if err != nil {
					return nil, false, err
				}
				keys[k] = struct{}{}
			}
		}
		if err := r.skipFlexTags(rc.flex); err != nil {
			return nil, false, err
		}
		reqs = append(reqs, resReq{resType: rt, resName: rn, keys: keys})
	}
	includeSynonyms := false
	if rc.apiVersion >= 1 {
		includeSynonyms, err = r.readBool()
		if err != nil {
			return nil, false, err
		}
	}
	includeDocs := false
	if rc.apiVersion >= 3 {
		includeDocs, err = r.readBool()
		if err != nil {
			return nil, false, err
		}
	}
	if err := r.skipFlexTags(rc.flex); err != nil {
		return nil, false, err
	}

	w := beginResponse(rc, 512)
	w.writeInt32(0) // throttle_time_ms
	w.writeArrayLen(rc.flex, len(reqs))
	for _, req := range reqs {
		var code int16
		var errMsg *string
		var configs []describeConfigEntry

		switch req.resType {
		case configResourceTopic:
			t, ok := s.logs.GetTopic(req.resName)
			if !ok {
				code = ErrUnknownTopicOrPartition
				errMsg = strPtr(fmt.Sprintf("unknown topic %q", req.resName))
			} else {
				configs = s.buildTopicDescribeConfigs(t)
			}
		case configResourceBroker:
			if req.resName != "" && req.resName != strconv.Itoa(int(brokerNodeID)) {
				code = ErrBrokerNotAvailable
				errMsg = strPtr(fmt.Sprintf("unknown broker %q", req.resName))
			} else {
				configs = s.buildBrokerDescribeConfigs()
			}
		default:
			code = ErrInvalidRequest
			errMsg = strPtr(fmt.Sprintf("unsupported config resource type %d", req.resType))
		}

		if code == ErrNone && req.keys != nil {
			filtered := make([]describeConfigEntry, 0, len(req.keys))
			for _, c := range configs {
				if _, want := req.keys[c.name]; want {
					filtered = append(filtered, c)
				}
			}
			configs = filtered
		}

		w.writeInt16(code)
		w.writeFlexNullableString(rc.flex, errMsg)
		w.writeInt8(req.resType)
		w.writeFlexString(rc.flex, req.resName)
		w.writeArrayLen(rc.flex, len(configs))
		for _, c := range configs {
			w.writeFlexString(rc.flex, c.name)
			w.writeFlexNullableString(rc.flex, c.value)
			w.writeBool(c.readOnly)
			if rc.apiVersion == 0 {
				w.writeBool(c.isDefault)
			} else {
				w.writeInt8(c.source)
			}
			w.writeBool(c.isSensitive)
			if rc.apiVersion >= 1 {
				if includeSynonyms {
					w.writeArrayLen(rc.flex, 1)
					w.writeFlexString(rc.flex, c.name)
					w.writeFlexNullableString(rc.flex, c.value)
					w.writeInt8(c.source)
					w.writeFlexTags(rc.flex)
				} else {
					w.writeArrayLen(rc.flex, 0)
				}
			}
			if rc.apiVersion >= 3 {
				w.writeInt8(c.configType)
				if includeDocs {
					w.writeFlexNullableString(rc.flex, c.documentation)
				} else {
					w.writeFlexNullableString(rc.flex, nil)
				}
			}
			w.writeFlexTags(rc.flex)
		}
		w.writeFlexTags(rc.flex)
	}
	w.writeFlexTags(rc.flex)
	return w.bytes(), true, nil
}

// --- 33: AlterConfigs (v0-v2, flex >= 2) ---

func (s *Service) handleAlterConfigs(rc requestContext, r *wireReader) ([]byte, bool, error) {
	resCount, err := r.readArrayLen(rc.flex)
	if err != nil {
		return nil, false, err
	}
	type resReq struct {
		resType int8
		resName string
		configs map[string]*string
	}
	reqs := make([]resReq, 0, safeCap(resCount, r.remaining()))
	for i := 0; i < resCount; i++ {
		rt, err := r.readInt8()
		if err != nil {
			return nil, false, err
		}
		rn, err := r.readFlexString(rc.flex)
		if err != nil {
			return nil, false, err
		}
		cc, err := r.readArrayLen(rc.flex)
		if err != nil {
			return nil, false, err
		}
		cfgs := make(map[string]*string, safeCap(cc, r.remaining()))
		for j := 0; j < cc; j++ {
			k, err := r.readFlexString(rc.flex)
			if err != nil {
				return nil, false, err
			}
			v, isNull, err := r.readFlexNullableString(rc.flex)
			if err != nil {
				return nil, false, err
			}
			if err := r.skipFlexTags(rc.flex); err != nil {
				return nil, false, err
			}
			if isNull {
				cfgs[k] = nil
			} else {
				val := v
				cfgs[k] = &val
			}
		}
		if err := r.skipFlexTags(rc.flex); err != nil {
			return nil, false, err
		}
		reqs = append(reqs, resReq{resType: rt, resName: rn, configs: cfgs})
	}
	validateOnly, err := r.readBool()
	if err != nil {
		return nil, false, err
	}
	if err := r.skipFlexTags(rc.flex); err != nil {
		return nil, false, err
	}

	w := beginResponse(rc, 256)
	w.writeInt32(0) // throttle_time_ms
	w.writeArrayLen(rc.flex, len(reqs))
	mutated := false
	for _, req := range reqs {
		var code int16
		var errMsg *string
		switch req.resType {
		case configResourceTopic:
			c, cerr := s.logs.AlterTopicConfigs(req.resName, req.configs, validateOnly)
			code = c
			if cerr != nil {
				m := cerr.Error()
				errMsg = &m
			} else if !validateOnly {
				mutated = true
			}
		case configResourceBroker:
			if req.resName != "" && req.resName != strconv.Itoa(int(brokerNodeID)) {
				code = ErrBrokerNotAvailable
				errMsg = strPtr(fmt.Sprintf("unknown broker %q", req.resName))
			} else {
				c, cerr := s.logs.AlterBrokerConfigs(req.configs, validateOnly)
				code = c
				if cerr != nil {
					m := cerr.Error()
					errMsg = &m
				}
			}
		default:
			code = ErrInvalidRequest
			errMsg = strPtr(fmt.Sprintf("unsupported config resource type %d", req.resType))
		}
		w.writeInt16(code)
		w.writeFlexNullableString(rc.flex, errMsg)
		w.writeInt8(req.resType)
		w.writeFlexString(rc.flex, req.resName)
		w.writeFlexTags(rc.flex)
	}
	w.writeFlexTags(rc.flex)
	if mutated {
		s.logs.EnforceTimeRetention(time.Now())
	}
	return w.bytes(), true, nil
}

// --- 44: IncrementalAlterConfigs (v0-v1, flex >= 1) ---

func (s *Service) handleIncrementalAlterConfigs(rc requestContext, r *wireReader) ([]byte, bool, error) {
	resCount, err := r.readArrayLen(rc.flex)
	if err != nil {
		return nil, false, err
	}
	type resReq struct {
		resType int8
		resName string
		ops     []ConfigAlterOp
	}
	reqs := make([]resReq, 0, safeCap(resCount, r.remaining()))
	for i := 0; i < resCount; i++ {
		rt, err := r.readInt8()
		if err != nil {
			return nil, false, err
		}
		rn, err := r.readFlexString(rc.flex)
		if err != nil {
			return nil, false, err
		}
		cc, err := r.readArrayLen(rc.flex)
		if err != nil {
			return nil, false, err
		}
		ops := make([]ConfigAlterOp, 0, safeCap(cc, r.remaining()))
		for j := 0; j < cc; j++ {
			k, err := r.readFlexString(rc.flex)
			if err != nil {
				return nil, false, err
			}
			opType, err := r.readInt8()
			if err != nil {
				return nil, false, err
			}
			v, isNull, err := r.readFlexNullableString(rc.flex)
			if err != nil {
				return nil, false, err
			}
			if err := r.skipFlexTags(rc.flex); err != nil {
				return nil, false, err
			}
			var vp *string
			if !isNull {
				val := v
				vp = &val
			}
			ops = append(ops, ConfigAlterOp{Name: k, Op: opType, Value: vp})
		}
		if err := r.skipFlexTags(rc.flex); err != nil {
			return nil, false, err
		}
		reqs = append(reqs, resReq{resType: rt, resName: rn, ops: ops})
	}
	validateOnly, err := r.readBool()
	if err != nil {
		return nil, false, err
	}
	if err := r.skipFlexTags(rc.flex); err != nil {
		return nil, false, err
	}

	w := beginResponse(rc, 256)
	w.writeInt32(0) // throttle_time_ms
	w.writeArrayLen(rc.flex, len(reqs))
	mutated := false
	for _, req := range reqs {
		var code int16
		var errMsg *string
		switch req.resType {
		case configResourceTopic:
			c, cerr := s.logs.IncrementalAlterTopicConfigs(req.resName, req.ops, validateOnly)
			code = c
			if cerr != nil {
				m := cerr.Error()
				errMsg = &m
			} else if !validateOnly {
				mutated = true
			}
		case configResourceBroker:
			if req.resName != "" && req.resName != strconv.Itoa(int(brokerNodeID)) {
				code = ErrBrokerNotAvailable
				errMsg = strPtr(fmt.Sprintf("unknown broker %q", req.resName))
			} else {
				c, cerr := s.logs.IncrementalAlterBrokerConfigs(req.ops, validateOnly)
				code = c
				if cerr != nil {
					m := cerr.Error()
					errMsg = &m
				}
			}
		default:
			code = ErrInvalidRequest
			errMsg = strPtr(fmt.Sprintf("unsupported config resource type %d", req.resType))
		}
		w.writeInt16(code)
		w.writeFlexNullableString(rc.flex, errMsg)
		w.writeInt8(req.resType)
		w.writeFlexString(rc.flex, req.resName)
		w.writeFlexTags(rc.flex)
	}
	w.writeFlexTags(rc.flex)
	if mutated {
		s.logs.EnforceTimeRetention(time.Now())
	}
	return w.bytes(), true, nil
}
