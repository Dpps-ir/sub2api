package service

import (
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
)

// openAIUpstreamClientErrorFallbackType 是上游没给 error.type 时的兜底值。
// 与 handleCompatErrorResponse 对 400 的取值保持一致。
const openAIUpstreamClientErrorFallbackType = "invalid_request_error"

// openAIUpstreamClientErrorFallbackMessage 是上游连 message 都没给时的兜底文案。
// 仍然比 "Upstream request failed" 明确：它说明拒绝来自请求本身，而不是链路故障。
const openAIUpstreamClientErrorFallbackMessage = "Upstream rejected the request"

// isOpenAIDeterministicClientError 判断上游状态码是否表示「请求本身非法」。
//
// 只认 400：同一份请求体换任何账号、重试多少次都会得到同样的结果。
//   - 401/402/403 是网关运营方的凭据/账单问题，继续包成 502，不向客户端暴露上游账号状态。
//   - 404/405 既可能是模型不存在，也可能是上游 base_url 配错，同属运营方问题，保持现状。
//   - 429 已有独立分支映射成 429。
//   - 413 在更上面就按 request-body-too-large 走 failover 了。
func isOpenAIDeterministicClientError(statusCode int) bool {
	return statusCode == http.StatusBadRequest
}

// isOpenAIInvalidPromptPolicyError detects OpenAI's deterministic prompt
// usage-policy rejections (code/type "invalid_prompt" or the usage-policy
// refusal message). ChatGPT Codex OAuth streams SSE over HTTP 200 and returns
// these inside response.failed / error frames without error.type, so without
// explicit recognition they fall through to retryable 502 upstream_error.
func isOpenAIInvalidPromptPolicyError(body []byte, upstreamMsg string) bool {
	if len(body) > 0 && gjson.ValidBytes(body) {
		for _, path := range []string{"response.error.code", "error.code", "response.error.type", "error.type"} {
			if strings.EqualFold(strings.TrimSpace(gjson.GetBytes(body, path).String()), "invalid_prompt") {
				return true
			}
		}
	}
	match := func(text string) bool {
		lower := strings.ToLower(strings.TrimSpace(text))
		if lower == "" {
			return false
		}
		if strings.Contains(lower, "flagged as potentially violating our usage policy") {
			return true
		}
		return strings.Contains(lower, "invalid prompt:") &&
			(strings.Contains(lower, "usage policy") || strings.Contains(lower, "violating"))
	}
	if match(upstreamMsg) {
		return true
	}
	if len(body) == 0 {
		return false
	}
	for _, path := range []string{"response.error.message", "error.message", "message"} {
		if match(gjson.GetBytes(body, path).String()) {
			return true
		}
	}
	// Do not let echoed request content inside a valid JSON payload spoof the
	// classifier; scan raw text only for non-JSON upstream responses.
	return !gjson.ValidBytes(body) && match(string(body))
}

// writeOpenAIUpstreamClientError 以 OpenAI 错误体形状回写确定性客户端错误。
//
// 保留上游的 type/code/param：客户端靠 param 定位是哪个字段非法（上游会给出形如
// input[8].tools[1].tools[2].parameters 的路径），靠 code 判断是否值得重试。归一成
// {type:"upstream_error", message:"Upstream request failed"} 会把这些信息全部抹掉。
//
// upstreamMsg 由调用方传入，调用方已做过 sanitizeUpstreamErrorMessage 与
// redactAgentIdentitySensitiveBody；这里不重复清洗，也不回落读取原始 body 的
// message，避免绕开那两道脱敏。
func writeOpenAIUpstreamClientError(c *gin.Context, statusCode int, body []byte, upstreamMsg string) {
	errorPayload := gin.H{"type": openAIUpstreamClientErrorFallbackType}
	errType := strings.TrimSpace(gjson.GetBytes(body, "error.type").String())
	if errType == "" {
		errType = strings.TrimSpace(gjson.GetBytes(body, "response.error.type").String())
	}
	if errType != "" {
		errorPayload["type"] = errType
	}
	code := strings.TrimSpace(extractUpstreamErrorCode(body))
	if code == "" {
		code = strings.TrimSpace(gjson.GetBytes(body, "response.error.code").String())
	}
	if code != "" {
		errorPayload["code"] = code
	}
	param := strings.TrimSpace(gjson.GetBytes(body, "error.param").String())
	if param == "" {
		param = strings.TrimSpace(gjson.GetBytes(body, "response.error.param").String())
	}
	if param != "" {
		errorPayload["param"] = param
	}
	message := strings.TrimSpace(upstreamMsg)
	if message == "" {
		message = openAIUpstreamClientErrorFallbackMessage
	}
	errorPayload["message"] = message

	c.JSON(statusCode, gin.H{"error": errorPayload})
}

// WriteOpenAIUpstreamClientError preserves a structured deterministic upstream
// client error when the handler has exhausted all eligible accounts.
func WriteOpenAIUpstreamClientError(c *gin.Context, statusCode int, body []byte, upstreamMsg string) {
	writeOpenAIUpstreamClientError(c, statusCode, body, upstreamMsg)
}
