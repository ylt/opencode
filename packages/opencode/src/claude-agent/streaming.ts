import { Log } from "@/util/log"

export namespace StreamingBridge {
  const log = Log.create({ service: "claude-agent.streaming" })

  // SDK session ID captured from system.init message
  export interface SessionInfo {
    sdkSessionID?: string
  }

  // Map SDK message types to LLM stream event types
  export type StreamEvent =
    | { type: "start" }
    | { type: "text-start"; providerMetadata?: any }
    | { type: "text-delta"; text: string; providerMetadata?: any }
    | { type: "text-end"; providerMetadata?: any }
    | { type: "reasoning-start"; id: string; providerMetadata?: any }
    | { type: "reasoning-delta"; id: string; text: string; providerMetadata?: any }
    | { type: "reasoning-end"; id: string; providerMetadata?: any }
    | { type: "tool-input-start"; id: string; toolName: string }
    | { type: "tool-input-delta"; id: string; delta: string }
    | { type: "tool-input-end"; id: string }
    | { type: "tool-call"; toolCallId: string; toolName: string; input: any; providerMetadata?: any }
    | { type: "tool-result"; toolCallId: string; input: any; output: { output: string; title: string; metadata: any } }
    | { type: "tool-error"; toolCallId: string; input: any; error: Error }
    | { type: "start-step" }
    | { type: "finish-step"; finishReason: string; usage: { inputTokens: number; outputTokens: number; cachedInputTokens: number } }
    | { type: "finish" }
    | { type: "error"; error: Error }
    | { type: "sdk-session-id"; sessionID: string }

  // SDK message types we handle
  export interface SdkMessage {
    type: "system" | "assistant" | "result" | "user" | "error"
    subtype?: string
    session_id?: string
    message?: {
      content?: Array<{
        type: "text" | "thinking" | "tool_use"
        text?: string
        thinking?: string
        id?: string
        name?: string
        input?: any
      }>
      usage?: {
        input_tokens?: number
        output_tokens?: number
        cache_read_input_tokens?: number
      }
    }
    result?: any
    error?: {
      message?: string
    }
  }

  export async function* convert(
    sdkStream: AsyncIterable<SdkMessage>,
    sessionInfo: SessionInfo = {}
  ): AsyncGenerator<StreamEvent> {
    yield { type: "start" }
    yield { type: "start-step" }

    let currentToolCallId: string | null = null
    let usage = { inputTokens: 0, outputTokens: 0, cachedInputTokens: 0 }

    for await (const message of sdkStream) {
      log.info("sdk message", { type: message.type, subtype: message.subtype })

      switch (message.type) {
        case "system":
          // Handle system messages - capture session ID from init
          if (message.subtype === "init" && message.session_id) {
            sessionInfo.sdkSessionID = message.session_id
            yield { type: "sdk-session-id", sessionID: message.session_id }
          }
          break

        case "assistant":
          // Text content - SDK delivers tool inputs as complete blocks (no deltas)
          if (message.message?.content) {
            for (const block of message.message.content) {
              if (block.type === "text" && block.text) {
                yield { type: "text-start" }
                yield { type: "text-delta", text: block.text }
                yield { type: "text-end" }
              } else if (block.type === "thinking" && block.thinking) {
                const id = `thinking-${Date.now()}`
                yield { type: "reasoning-start", id }
                yield { type: "reasoning-delta", id, text: block.thinking }
                yield { type: "reasoning-end", id }
              } else if (block.type === "tool_use" && block.id && block.name) {
                currentToolCallId = block.id
                yield {
                  type: "tool-input-start",
                  id: block.id,
                  toolName: block.name
                }
                // SDK delivers complete input, not deltas
                yield { type: "tool-input-end", id: block.id }
                yield {
                  type: "tool-call",
                  toolCallId: block.id,
                  toolName: block.name,
                  input: block.input
                }
              }
            }
          }
          // Track usage for cost calculation
          if (message.message?.usage) {
            usage.inputTokens += message.message.usage.input_tokens || 0
            usage.outputTokens += message.message.usage.output_tokens || 0
            usage.cachedInputTokens += message.message.usage.cache_read_input_tokens || 0
          }
          break

        case "result":
          // Tool result
          if (currentToolCallId && message.result !== undefined) {
            yield {
              type: "tool-result",
              toolCallId: currentToolCallId,
              input: {},
              output: {
                output: typeof message.result === "string"
                  ? message.result
                  : JSON.stringify(message.result),
                title: "",
                metadata: {}
              }
            }
            currentToolCallId = null
          }
          break

        case "user":
          // Echoed user input - typically ignored in streaming context
          break

        case "error":
          if (currentToolCallId) {
            yield {
              type: "tool-error",
              toolCallId: currentToolCallId,
              input: {},
              error: new Error(message.error?.message || "Unknown error")
            }
            currentToolCallId = null
          } else {
            yield { type: "error", error: new Error(message.error?.message || "Unknown error") }
          }
          break
      }
    }

    yield {
      type: "finish-step",
      finishReason: "stop",
      usage: {
        inputTokens: usage.inputTokens,
        outputTokens: usage.outputTokens,
        cachedInputTokens: usage.cachedInputTokens
      }
    }
    yield { type: "finish" }
  }
}
