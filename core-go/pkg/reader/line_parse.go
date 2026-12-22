package reader

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"
)

type parsedDiskLineEvent struct {
	TurnID   string
	Role     string
	Kind     string
	ToolName string
	Text     string
}

func truncateSnippetUTF8(s string, maxBytes int) string {
	s = strings.TrimSpace(s)
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	n := maxBytes
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// parseDiskLineEvents parses one raw JSONL line using exact provider rules matching
// internal/indexer (Antigravity, Codex, Claude), returning untruncated Text in canonical
// emission order so pkg/reader stays additive and conflict-free with upstream main.
func parseDiskLineEvents(provider string, rawLine []byte) ([]parsedDiskLineEvent, error) {
	var obj map[string]any
	if err := json.Unmarshal(rawLine, &obj); err != nil {
		return nil, fmt.Errorf("invalid JSONL record: %w", err)
	}
	switch strings.ToLower(strings.TrimSpace(provider)) {
	case "antigravity", "agy":
		return parseAntigravityDiskLine(obj), nil
	case "codex":
		return parseCodexDiskLine(obj), nil
	case "claude-code", "claude", "claude-cowork":
		return parseClaudeDiskLine(obj), nil
	default:
		return nil, fmt.Errorf("unsupported provider for disk verification: %q", provider)
	}
}

func parseAntigravityDiskLine(obj map[string]any) []parsedDiskLineEvent {
	evType := strings.ToUpper(firstStringField(obj, "type"))
	turnID := extractAntigravityTurnID(obj)
	var events []parsedDiskLineEvent

	switch evType {
	case "USER_INPUT":
		if text := firstStringField(obj, "content"); text != "" {
			events = append(events, parsedDiskLineEvent{
				TurnID: turnID, Role: "user", Kind: "message", Text: text,
			})
		}

	case "PLANNER_RESPONSE":
		if content := firstStringField(obj, "content"); content != "" {
			events = append(events, parsedDiskLineEvent{
				TurnID: turnID, Role: "assistant", Kind: "message", Text: content,
			})
		}
		if tcs, ok := obj["tool_calls"].([]any); ok {
			for _, item := range tcs {
				tc, ok := item.(map[string]any)
				if !ok {
					continue
				}
				toolName := firstStringField(tc, "name", "tool_name")
				var argText string
				if argsMap, ok := tc["args"].(map[string]any); ok {
					if b, err := json.Marshal(argsMap); err == nil {
						argText = string(b)
					}
				} else if argsStr, ok := tc["args"].(string); ok {
					argText = argsStr
				}
				snippet := strings.TrimSpace(toolName + " " + argText)
				if toolName != "" || snippet != "" {
					events = append(events, parsedDiskLineEvent{
						TurnID: turnID, Role: "assistant", Kind: "tool_call", ToolName: toolName, Text: snippet,
					})
				}
			}
		}

	case "GENERIC":
		status := strings.ToUpper(firstStringField(obj, "status"))
		kind := "tool_result"
		if strings.Contains(status, "ERR") || strings.Contains(status, "FAIL") {
			kind = "error"
		}
		text := firstStringField(obj, "content")
		if text != "" || kind == "error" {
			if text == "" {
				text = status
			}
			events = append(events, parsedDiskLineEvent{
				TurnID: turnID, Role: "tool", Kind: kind, Text: text,
			})
		}
	}
	return events
}

func extractAntigravityTurnID(obj map[string]any) string {
	if s := firstStringField(obj, "turn_id", "turnId", "id"); s != "" {
		return s
	}
	if v, ok := obj["step_index"]; ok {
		switch n := v.(type) {
		case float64:
			return fmt.Sprintf("step-%d", int64(n))
		case int:
			return fmt.Sprintf("step-%d", n)
		case int64:
			return fmt.Sprintf("step-%d", n)
		case string:
			if s := strings.TrimSpace(n); s != "" {
				if _, err := strconv.Atoi(s); err == nil {
					return "step-" + s
				}
				return s
			}
		}
	}
	return ""
}

func parseCodexDiskLine(obj map[string]any) []parsedDiskLineEvent {
	evType := firstStringField(obj, "type")
	payload, _ := obj["payload"].(map[string]any)
	var events []parsedDiskLineEvent

	switch evType {
	case "response_item":
		item := payload
		if item == nil {
			item = obj
		}
		itemType := firstStringField(item, "type")
		turnID := firstStringField(item, "id", "call_id", "turn_id")

		switch itemType {
		case "function_call", "custom_tool_call":
			toolName := firstStringField(item, "name")
			var argText string
			switch a := item["arguments"].(type) {
			case string:
				argText = a
			case map[string]any:
				if b, err := json.Marshal(a); err == nil {
					argText = string(b)
				}
			}
			events = append(events, parsedDiskLineEvent{
				TurnID: turnID, Role: "assistant", Kind: "tool_call", ToolName: toolName,
				Text: strings.TrimSpace(toolName + " " + argText),
			})

		case "function_call_output", "custom_tool_call_output":
			events = append(events, parsedDiskLineEvent{
				TurnID: turnID, Role: "tool", Kind: "tool_result",
				Text: firstStringField(item, "output", "text"),
			})

		case "reasoning":
			if text := extractCodexDiskText(item); text != "" {
				events = append(events, parsedDiskLineEvent{
					TurnID: turnID, Role: "assistant", Kind: "thinking", Text: text,
				})
			}

		default:
			role := normalizeDiskRole(firstStringField(item, "role"), "assistant")
			text := extractCodexDiskText(item)
			toolName := firstStringField(item, "tool_name", "name")
			kind := "message"
			if toolName != "" {
				kind = "tool_call"
			}
			if text != "" || toolName != "" {
				events = append(events, parsedDiskLineEvent{
					TurnID: turnID, Role: role, Kind: kind, ToolName: toolName, Text: text,
				})
			}
		}

	case "event_msg":
		msg := payload
		if msg == nil {
			msg = obj
		}
		subType := firstStringField(msg, "type")
		turnID := firstStringField(msg, "turn_id", "call_id", "id")
		role := normalizeDiskRole(firstStringField(msg, "role"), "")
		kind := "message"
		toolName := firstStringField(msg, "tool_name", "name")
		text := extractCodexDiskText(msg)

		switch subType {
		case "user_message":
			role, kind = "user", "message"
		case "agent_message":
			role, kind = "assistant", "message"
		case "agent_reasoning":
			role, kind = "assistant", "thinking"
		case "exec_command_begin", "mcp_tool_call_begin", "patch_apply_begin":
			if role == "" {
				role = "assistant"
			}
			kind = "tool_call"
			if toolName == "" {
				toolName = subType
			}
			if cmdArr, ok := msg["command"].([]any); ok && text == "" {
				parts := make([]string, 0, len(cmdArr))
				for _, p := range cmdArr {
					if s, ok := p.(string); ok {
						parts = append(parts, s)
					}
				}
				text = strings.Join(parts, " ")
			}
		case "exec_command_end", "mcp_tool_call_end", "patch_apply_end":
			role, kind = "tool", "tool_result"
		case "error":
			if role == "" {
				role = "system"
			}
			kind = "error"
		default:
			if role == "" {
				role = "assistant"
			}
			if toolName != "" {
				kind = "tool_call"
			}
		}

		if text != "" || toolName != "" {
			events = append(events, parsedDiskLineEvent{
				TurnID: turnID, Role: role, Kind: kind, ToolName: toolName, Text: text,
			})
		}
	}
	return events
}

func extractCodexDiskText(m map[string]any) string {
	if s := firstStringField(m, "text", "output_text", "message", "output", "formatted_output"); s != "" {
		return s
	}
	if content, ok := m["content"]; ok {
		switch c := content.(type) {
		case string:
			return strings.TrimSpace(c)
		case []any:
			var parts []string
			for _, elem := range c {
				if blk, ok := elem.(map[string]any); ok {
					if t := firstStringField(blk, "text", "output_text", "input_text"); t != "" {
						parts = append(parts, t)
					}
				}
			}
			if len(parts) > 0 {
				return strings.Join(parts, "\n")
			}
		}
	}
	if summary, ok := m["summary"].([]any); ok {
		var parts []string
		for _, elem := range summary {
			if blk, ok := elem.(map[string]any); ok {
				if t := firstStringField(blk, "text"); t != "" {
					parts = append(parts, t)
				}
			}
		}
		if len(parts) > 0 {
			return strings.Join(parts, "\n")
		}
	}
	return ""
}

func parseClaudeDiskLine(obj map[string]any) []parsedDiskLineEvent {
	lineType := strings.ToLower(firstStringField(obj, "type"))
	turnID := firstStringField(obj, "uuid", "turn_id", "turnId", "id")

	if msg, ok := obj["message"].(map[string]any); ok {
		role := normalizeDiskRole(firstStringField(msg, "role"), normalizeDiskRole(lineType, "assistant"))
		return parseClaudeDiskContent(msg["content"], role, turnID)
	}

	switch lineType {
	case "user", "assistant", "system", "tool", "tool_use", "tool_result", "error", "message":
		role := normalizeDiskRole(firstStringField(obj, "role"), normalizeDiskRole(lineType, "system"))
		if content, hasContent := obj["content"]; hasContent {
			if evs := parseClaudeDiskContent(content, role, turnID); len(evs) > 0 {
				return evs
			}
		}
		toolName := firstStringField(obj, "tool_name", "toolName", "tool", "name")
		text := firstStringField(obj, "text", "summary", "body", "message", "output")
		kind := "message"
		if lineType == "tool_use" || toolName != "" {
			kind = "tool_call"
		} else if lineType == "tool_result" {
			kind = "tool_result"
			role = "tool"
		} else if lineType == "error" {
			kind = "error"
		}
		if text == "" && toolName == "" {
			return nil
		}
		return []parsedDiskLineEvent{{
			TurnID: turnID, Role: role, Kind: kind, ToolName: toolName, Text: text,
		}}
	default:
		if roleRaw := firstStringField(obj, "role"); roleRaw != "" {
			role := normalizeDiskRole(roleRaw, "assistant")
			if content, ok := obj["content"]; ok {
				return parseClaudeDiskContent(content, role, turnID)
			}
			if text := firstStringField(obj, "text", "message"); text != "" {
				return []parsedDiskLineEvent{{
					TurnID: turnID, Role: role, Kind: "message", Text: text,
				}}
			}
		}
	}
	return nil
}

func parseClaudeDiskContent(content any, role, turnID string) []parsedDiskLineEvent {
	switch c := content.(type) {
	case string:
		text := strings.TrimSpace(c)
		if text == "" {
			return nil
		}
		return []parsedDiskLineEvent{{TurnID: turnID, Role: role, Kind: "message", Text: text}}

	case []any:
		var out []parsedDiskLineEvent
		for _, elem := range c {
			blk, ok := elem.(map[string]any)
			if !ok {
				continue
			}
			blkType := strings.ToLower(firstStringField(blk, "type"))
			switch blkType {
			case "text":
				if text := firstStringField(blk, "text"); text != "" {
					out = append(out, parsedDiskLineEvent{TurnID: turnID, Role: role, Kind: "message", Text: text})
				}
			case "thinking":
				if text := firstStringField(blk, "thinking", "text"); text != "" {
					out = append(out, parsedDiskLineEvent{TurnID: turnID, Role: role, Kind: "thinking", Text: text})
				}
			case "tool_use":
				toolName := firstStringField(blk, "name")
				var inputStr string
				if inp, ok := blk["input"].(map[string]any); ok {
					if b, err := json.Marshal(inp); err == nil {
						inputStr = string(b)
					}
				}
				out = append(out, parsedDiskLineEvent{
					TurnID: turnID, Role: "assistant", Kind: "tool_call", ToolName: toolName,
					Text: strings.TrimSpace(toolName + " " + inputStr),
				})
			case "tool_result":
				kind := "tool_result"
				if isErr, _ := blk["is_error"].(bool); isErr {
					kind = "error"
				}
				resText := extractClaudeToolResultText(blk["content"])
				out = append(out, parsedDiskLineEvent{
					TurnID: turnID, Role: "tool", Kind: kind, Text: strings.TrimSpace(resText),
				})
			}
		}
		return out
	}
	return nil
}

func extractClaudeToolResultText(v any) string {
	switch c := v.(type) {
	case string:
		return c
	case []any:
		var parts []string
		for _, elem := range c {
			if m, ok := elem.(map[string]any); ok {
				if t := firstStringField(m, "text", "content"); t != "" {
					parts = append(parts, t)
				}
			}
		}
		return strings.Join(parts, "\n")
	}
	return ""
}

func normalizeDiskRole(raw, fallback string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "user", "human":
		return "user"
	case "assistant", "model", "agent", "ai":
		return "assistant"
	case "tool", "function":
		return "tool"
	case "system", "developer":
		return "system"
	default:
		return fallback
	}
}
