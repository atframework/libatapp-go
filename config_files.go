package libatapp

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	pb "github.com/atframework/libatapp-go/protocol/atframe"
	"google.golang.org/protobuf/reflect/protoreflect"
	"gopkg.in/yaml.v3"
)

const (
	configRoot          = "atapp"
	configPathSeparator = "."
	configEnvPrefix     = "ATAPP"
	configMetadata      = "metadata"
	envMetadataSuffix   = "_METADATA_"
	configArea          = "area"
	envAreaSuffix       = "_AREA_"
	envLogSuffix        = "_LOG"
	configEtcdSection   = "etcd"
	configLogSection    = "log"
	configLogIndex      = "index"
	configEtcdLogPath   = configRoot + configPathSeparator + configEtcdSection + configPathSeparator + configLogSection
	envEtcdLogPrefix    = configEnvPrefix + "_ETCD" + envLogSuffix
)

const (
	legacyLogCategories = "cat"
	legacyLogCount      = "number"
	configLogName       = "name"
	configLogSink       = "sink"
	configLogCategory   = "category"
	configSection       = "config"
	configExternal      = "external"
)

const (
	configFormatYAML      = "yaml"
	configFormatYML       = "yml"
	configFormatMarkers   = ":-[=;"
	configBOM             = "\uFEFF"
	iniInitialBufferBytes = 4 << 10
	iniMaxLineBytes       = 16 << 20
)

func mergeConfig(dst, src map[string]any, overwrite bool, desc protoreflect.MessageDescriptor) {
	for key, value := range src {
		old, found := dst[key]
		var child protoreflect.MessageDescriptor
		if desc != nil {
			if f := desc.Fields().ByName(protoreflect.Name(key)); f != nil {
				if f.IsList() && found {
					asList := func(v any) []any {
						if items, ok := v.([]any); ok {
							return items
						}
						return []any{v}
					}
					dst[key] = append(asList(old), asList(value)...)
					continue
				}
				child = f.Message()
			} else if key == configLogSection && desc.FullName() == (&pb.AtappConfigure{}).ProtoReflect().Descriptor().FullName() {
				child = (&pb.AtappLog{}).ProtoReflect().Descriptor()
			}
		} else if key == configRoot {
			child = (&pb.AtappConfigure{}).ProtoReflect().Descriptor()
		}
		nextMap, isMap := value.(map[string]any)
		if oldMap, ok := old.(map[string]any); ok && isMap {
			mergeConfig(oldMap, nextMap, overwrite, child)
			continue
		}
		if !found || overwrite {
			dst[key] = value
		}
	}
}
func decodeYAML(r io.Reader) (map[string]any, error) {
	decoder := yaml.NewDecoder(r)
	out := map[string]any{}
	for {
		var doc map[string]any
		err := decoder.Decode(&doc)
		if errors.Is(err, io.EOF) {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		mergeConfig(out, doc, true, nil)
	}
}

// splitINI ignores separators and comment markers inside quoted names or values.
func splitINI(input string, sep byte) ([]string, error) {
	var result []string
	var token, space strings.Builder
	var quote byte
	started := false
	for i := 0; i < len(input); i++ {
		ch := input[i]
		if quote != 0 {
			if ch == quote {
				quote = 0
			} else if ch == '\\' && i+1 < len(input) && input[i+1] == quote {
				i++
				token.WriteByte(input[i])
			} else {
				token.WriteByte(ch)
			}
			continue
		}
		if ch == '#' || ch == ';' {
			break
		}
		if ch == sep && sep != 0 {
			result = append(result, token.String())
			token.Reset()
			space.Reset()
			started = false
			continue
		}
		if ch == ' ' || ch == '\t' {
			if started {
				space.WriteByte(ch)
			}
			continue
		}
		token.WriteString(space.String())
		space.Reset()
		started = true
		if ch == '"' || ch == '\'' {
			quote = ch
		} else {
			token.WriteByte(ch)
		}
	}
	if quote != 0 {
		return nil, errors.New("unterminated quoted INI value")
	}
	return append(result, token.String()), nil
}

// Only repeated proto fields use numbered INI sections. A map key can itself be "0".
func normalizeINI(m map[string]any, desc protoreflect.MessageDescriptor) {
	for k, raw := range m {
		child, ok := raw.(map[string]any)
		if !ok || desc == nil {
			continue
		}
		f := desc.Fields().ByName(protoreflect.Name(k))
		if f == nil {
			continue
		}
		if f.IsMap() {
			for _, item := range child {
				if node, ok := item.(map[string]any); ok {
					normalizeINI(node, f.MapValue().Message())
				}
			}
			continue
		}
		if !f.IsList() {
			normalizeINI(child, f.Message())
			continue
		}
		var seq []any
		for i := 0; i < len(child); i++ {
			v, found := child[strconv.Itoa(i)]
			if !found {
				break
			}
			if node, ok := v.(map[string]any); ok {
				normalizeINI(node, f.Message())
			}
			seq = append(seq, v)
		}
		if len(seq) > 0 {
			m[k] = seq
		}
	}
}
func decodeINI(r io.Reader) (map[string]any, error) {
	out := map[string]any{}
	scan := bufio.NewScanner(r)
	scan.Buffer(make([]byte, iniInitialBufferBytes), iniMaxLineBytes)
	var section []string
	for lineNo := 1; scan.Scan(); lineNo++ {
		line := strings.TrimSpace(strings.TrimPrefix(scan.Text(), configBOM))
		if line == "" || line[0] == ';' || line[0] == '#' {
			continue
		}
		if line[0] == '[' {
			end := strings.IndexByte(line, ']')
			if end <= 1 {
				return nil, fmt.Errorf("invalid INI section at line %d", lineNo)
			}
			var err error
			section, err = splitINI(line[1:end], '.')
			if err != nil {
				return nil, err
			}
			continue
		}
		key, val, found := strings.Cut(line, "=")
		if !found {
			return nil, fmt.Errorf("missing '=' at INI line %d", lineNo)
		}
		parts, err := splitINI(key, '.')
		if err != nil {
			return nil, err
		}
		values, err := splitINI(val, 0)
		if err != nil {
			return nil, err
		}
		keys := append(append([]string{}, section...), parts...)
		dst := out
		for _, part := range keys[:len(keys)-1] {
			child, ok := dst[part].(map[string]any)
			if !ok {
				child = map[string]any{}
				dst[part] = child
			}
			dst = child
		}
		leaf := keys[len(keys)-1]
		if old, ok := dst[leaf]; ok {
			items, isList := old.([]any)
			if !isList {
				items = []any{old}
			}
			dst[leaf] = append(items, values[0])
		} else {
			dst[leaf] = values[0]
		}
	}
	if err := scan.Err(); err != nil {
		return nil, err
	}
	// INI logging groups sinks by category name and uses numeric category indexes.
	app, _ := out[configRoot].(map[string]any)
	log, _ := app[configLogSection].(map[string]any)
	if cats, ok := log[legacyLogCategories].(map[string]any); ok {
		delete(cats, legacyLogCount)
		for idx, raw := range cats {
			if item, ok := raw.(map[string]any); ok {
				item[configLogIndex] = idx
				if name, ok := item[configLogName].(string); ok {
					if sinks, found := log[name]; found {
						item[configLogSink] = sinks
						delete(log, name)
					}
				}
			}
		}
		log[configLogCategory] = cats
		delete(log, legacyLogCategories)
	}
	normalizeINI(app, (&pb.AtappConfigure{}).ProtoReflect().Descriptor())
	// The logging message has a separate root descriptor.
	normalizeINI(log, (&pb.AtappLog{}).ProtoReflect().Descriptor())
	return out, nil
}
func readConfigFile(rule string) (map[string]any, bool, error) {
	format, path := configFileRule(rule)
	file, err := os.Open(path)
	if err != nil {
		return nil, false, err
	}
	defer func() { _ = file.Close() }()
	if format == "" {
		scan := bufio.NewScanner(file)
		for scan.Scan() {
			line := strings.TrimPrefix(scan.Text(), configBOM)
			if before, _, ok := strings.Cut(line, "#"); ok {
				line = before
			}
			if i := strings.IndexAny(line, configFormatMarkers); i >= 0 {
				if line[i] == ':' || line[i] == '-' {
					format = configFormatYAML
				}
				break
			}
		}
		if err := scan.Err(); err != nil {
			return nil, false, err
		}
		if _, err = file.Seek(0, io.SeekStart); err != nil {
			return nil, false, err
		}
	}
	isYaml := format == configFormatYAML || format == configFormatYML
	if isYaml {
		m, err := decodeYAML(file)
		return m, true, err
	}
	m, err := decodeINI(file)
	return m, false, err
}
func configFileRule(rule string) (format, path string) {
	if p := strings.IndexByte(rule, ':'); p > 1 {
		return strings.ToLower(rule[:p]), rule[p+1:]
	}
	return "", rule
}
func loadConfigFiles(path string) (map[string]any, error) {
	out := map[string]any{}
	var yamlFiles []map[string]any
	seen := map[string]bool{}
	queue := []string{path}
	for len(queue) > 0 {
		rule := queue[0]
		queue = queue[1:]
		_, name := configFileRule(rule)
		abs, err := filepath.Abs(name)
		if err != nil {
			return nil, err
		}
		if real, e := filepath.EvalSymlinks(abs); e == nil {
			abs = real
		}
		if seen[abs] {
			continue
		}
		seen[abs] = true
		m, isYaml, err := readConfigFile(rule)
		if err != nil {
			return nil, fmt.Errorf("load %s: %w", name, err)
		}
		app, _ := m[configRoot].(map[string]any)
		config, _ := app[configSection].(map[string]any)
		// The C++ reference only enqueues external paths from the INI loader.
		if !isYaml {
			switch ext := config[configExternal].(type) {
			case string:
				if ext != "" {
					queue = append(queue, ext)
				}
			case []any:
				for _, v := range ext {
					if s, ok := v.(string); ok && s != "" {
						queue = append(queue, s)
					}
				}
			}
		}
		if isYaml {
			yamlFiles = append(yamlFiles, m)
		} else {
			mergeConfig(out, m, false, nil)
		}
	}
	for _, yamlFile := range yamlFiles {
		mergeConfig(out, yamlFile, true, nil)
	}
	return out, nil
}
