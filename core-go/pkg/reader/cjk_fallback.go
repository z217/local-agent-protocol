package reader

import (
	"encoding/json"
	"strings"
)

func parseFilesTouched(raw string) []string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil
	}
	var list []string
	if err := json.Unmarshal([]byte(s), &list); err != nil {
		return nil
	}
	var out []string
	for _, item := range list {
		if trimmed := strings.TrimSpace(item); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

// classifyFiles splits extracted file paths into mentioned vs modified based on tool metadata.
func classifyFiles(toolName, kind, filesTouchedJSON string) (mentioned []string, modified []string) {
	files := parseFilesTouched(filesTouchedJSON)
	if len(files) == 0 {
		return nil, nil
	}
	if isMutatingTool(toolName, kind) {
		return files, files
	}
	return files, nil
}

func isMutatingTool(toolName, kind string) bool {
	name := strings.ToLower(strings.TrimSpace(toolName))
	if name == "" {
		return false
	}
	for _, marker := range []string{
		"write", "edit", "patch", "replace", "create", "delete", "remove", "mv", "rename", "notebook",
	} {
		if strings.Contains(name, marker) {
			return true
		}
	}
	return strings.Contains(strings.ToLower(kind), "edit")
}

func containsNonASCII(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= 0x80 {
			return true
		}
	}
	return false
}
