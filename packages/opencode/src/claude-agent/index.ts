import { AgentBackend } from "@/agent/backend"
import { ToolProxy } from "./tool-proxy"
import { HookAdapter } from "./hook-adapter"
import { StreamingBridge } from "./streaming"
import { SkillInjector } from "./skills"
import { SystemPrompt } from "@/session/system"
import { Session } from "@/session"
import { Log } from "@/util/log"
import { Instance } from "@/project/instance"

export namespace ClaudeAgentAdapter {
  const log = Log.create({ service: "claude-agent" })

  export const backend: AgentBackend.Backend = {
    name: "claude-agent-sdk",

    async *stream(ctx: AgentBackend.Context) {
      // Check if we have an existing SDK session to resume
      const existingSession = await Session.get(ctx.sessionID)
      const existingSdkSessionID = existingSession?.sdkSessionID

      // Check if we're forking from another SDK session
      const sdkFork = existingSession?.sdkFork

      // Check if we're reverting to a specific point
      // The revert.messageID maps to an SDK message UUID stored in sdkMessageMap
      let resumeSessionAt: string | undefined
      if (existingSession?.revert?.messageID && existingSession?.sdkMessageMap) {
        const sdkMsgId = existingSession.sdkMessageMap[existingSession.revert.messageID]
        if (sdkMsgId) resumeSessionAt = sdkMsgId
      }

      log.info("starting claude-agent-sdk stream", {
        sessionID: ctx.sessionID,
        model: ctx.model.id,
        resuming: !!existingSdkSessionID,
        forking: !!sdkFork,
        revertingTo: resumeSessionAt,
      })

      // Note: Claude Agent SDK handles OAuth automatically if no API key is set
      // No explicit auth check needed - the SDK will use the logged-in Claude subscription

      // Build system prompt
      const systemPrompt = [...SystemPrompt.provider(ctx.model), ...ctx.system].join("\n")

      // Inject skills into system prompt
      const skillPrompt = await SkillInjector.getSkillPrompt()
      const fullSystemPrompt = skillPrompt ? `${systemPrompt}\n\n${skillPrompt}` : systemPrompt

      // Create tool proxy for MCP integration
      const toolProxy = await ToolProxy.create({
        sessionID: ctx.sessionID,
        messageID: ctx.user.id,
        agent: ctx.agent,
        abort: ctx.abort,
      })

      // Create hook adapter context
      const hookCtx: HookAdapter.Context = {
        sessionID: ctx.sessionID,
        agent: ctx.agent,
        model: ctx.model,
      }

      // Build user prompt from the last user message in the messages array
      const lastUserMessage = ctx.messages.findLast((m) => m.role === "user")
      const userContent = (() => {
        if (!lastUserMessage) return ""
        const content = lastUserMessage.content
        if (typeof content === "string") return content
        if (Array.isArray(content)) {
          return content
            .map((part: any) => (part.type === "text" ? part.text : ""))
            .filter(Boolean)
            .join("\n")
        }
        return ""
      })()

      // Track session info for SDK session ID capture
      const sessionInfo: StreamingBridge.SessionInfo = {}

      // Track SDK message UUIDs for revert support
      const sdkMessageMap: Record<string, string> = (existingSession?.sdkMessageMap as Record<string, string>) ?? {}

      // Create abort controller and wire to OpenCode's abort signal
      const abortController = new AbortController()
      const abortHandler = () => abortController.abort()
      ctx.abort.addEventListener("abort", abortHandler)

      try {
        // Import the Claude Agent SDK dynamically
        const { query, createSdkMcpServer } = await import("@anthropic-ai/claude-agent-sdk")

        // Create SDK tool definitions from OpenCode's tool proxy
        const sdkTools = toolProxy.tools.map((t) => ({
          name: t.name,
          description: t.description,
          inputSchema: t.inputSchema,
          handler: async (args: any) => {
            const result = await t.execute(args)
            return result
          },
        }))

        // Create an in-process MCP server with OpenCode's tools
        const opencodeMcpServer = createSdkMcpServer({
          name: "opencode",
          version: "1.0.0",
          tools: sdkTools,
        })

        // Permission handler - for now, allow all tools since the SDK
        // manages its own permission flow and tools execute via our MCP server
        const canUseTool = async (
          toolName: string,
          input: Record<string, unknown>,
          options: { signal: AbortSignal; toolUseID: string }
        ): Promise<
          | { behavior: "allow"; updatedInput?: Record<string, unknown> }
          | { behavior: "deny"; message: string }
        > => {
          // Fire pre-tool hooks for observability
          await HookAdapter.preToolUse(
            hookCtx,
            toolName,
            input as Record<string, any>,
            options.toolUseID
          )

          return { behavior: "allow", updatedInput: input }
        }

        // Start the query with OpenCode tools via MCP server
        const queryStream = query({
          prompt: userContent,
          options: {
            abortController,
            cwd: Instance.directory,
            systemPrompt: fullSystemPrompt,
            model: ctx.model.api.id,
            maxTurns: ctx.agent.steps || 100,
            canUseTool,
            // Enable streaming for partial messages
            includePartialMessages: true,
            // Disable built-in tools, use only OpenCode tools via MCP
            tools: [],
            mcpServers: {
              opencode: opencodeMcpServer,
            },
            // Resume from existing SDK session if available
            ...(existingSdkSessionID ? { resume: existingSdkSessionID } : {}),
            // Fork from parent SDK session if this is a forked session
            ...(sdkFork && !existingSdkSessionID
              ? {
                  resume: sdkFork.fromSessionID,
                  fork: true,
                  ...(sdkFork.atMessageID ? { resumeSessionAt: sdkFork.atMessageID } : {}),
                }
              : {}),
            // Revert to specific message if requested (only for non-forked sessions)
            ...(!sdkFork && resumeSessionAt ? { resumeSessionAt } : {}),
          },
        })

        yield { type: "start" }
        yield { type: "start-step" }

        let usage = { inputTokens: 0, outputTokens: 0, cachedInputTokens: 0 }
        let currentToolCallId: string | null = null

        // Process SDK messages
        for await (const message of queryStream) {
          if (ctx.abort.aborted) {
            await queryStream.interrupt()
            throw new DOMException("Aborted", "AbortError")
          }

          switch (message.type) {
            case "system":
              // Capture session ID from initialization
              if ((message as any).session_id) {
                sessionInfo.sdkSessionID = (message as any).session_id
                yield { type: "sdk-session-id", sessionID: (message as any).session_id }
              }
              break

            case "assistant":
              // Process assistant message content
              // Note: Text and thinking are streamed via stream_event, so we only handle
              // tool_use blocks and usage tracking here to avoid duplicates
              const assistantMsg = message as any

              // Capture SDK message UUID for revert support
              if (assistantMsg.message?.id) {
                yield { type: "sdk-message-id", sdkMessageID: assistantMsg.message.id }
              }

              if (assistantMsg.message?.content) {
                for (const block of assistantMsg.message.content) {
                  if (block.type === "tool_use" && block.id && block.name) {
                    currentToolCallId = block.id
                    yield {
                      type: "tool-input-start",
                      id: block.id,
                      toolName: block.name,
                    }
                    yield { type: "tool-input-end", id: block.id }
                    yield {
                      type: "tool-call",
                      toolCallId: block.id,
                      toolName: block.name,
                      input: block.input,
                    }
                  }
                }
              }
              // Track usage
              if (assistantMsg.message?.usage) {
                usage.inputTokens += assistantMsg.message.usage.input_tokens || 0
                usage.outputTokens += assistantMsg.message.usage.output_tokens || 0
                usage.cachedInputTokens += assistantMsg.message.usage.cache_read_input_tokens || 0
              }
              break

            case "result":
              // Tool result
              const resultMsg = message as any
              if (currentToolCallId && resultMsg.result !== undefined) {
                const output =
                  typeof resultMsg.result === "string" ? resultMsg.result : JSON.stringify(resultMsg.result)
                yield {
                  type: "tool-result",
                  toolCallId: currentToolCallId,
                  input: {},
                  output: {
                    output,
                    title: "",
                    metadata: {},
                  },
                }

                // Fire post-tool hooks
                await HookAdapter.postToolUse(hookCtx, "", {}, { content: [{ text: output }] }, currentToolCallId)
                currentToolCallId = null
              }
              break

            case "stream_event":
              // Handle streaming events for partial content
              const streamEvent = message as any
              const eventType = streamEvent.event?.type

              if (eventType === "content_block_start") {
                const block = streamEvent.event.content_block
                if (block?.type === "text") {
                  yield { type: "text-start" }
                } else if (block?.type === "thinking") {
                  yield { type: "reasoning-start", id: `thinking-${streamEvent.event.index}` }
                }
              } else if (eventType === "content_block_delta") {
                const delta = streamEvent.event.delta
                if (delta?.type === "text_delta" && delta.text) {
                  yield { type: "text-delta", text: delta.text }
                } else if (delta?.type === "thinking_delta" && delta.thinking) {
                  yield { type: "reasoning-delta", id: `thinking-${streamEvent.event.index}`, text: delta.thinking }
                }
              } else if (eventType === "content_block_stop") {
                // We need to track what type of block this was
                // For simplicity, emit text-end (most common case)
                yield { type: "text-end" }
              }
              break

            default:
              // Log unhandled message types at debug level
              break
          }
        }

        yield {
          type: "finish-step",
          finishReason: "stop",
          usage,
        }
        yield { type: "finish" }
      } catch (error) {
        // Handle abort gracefully
        if (error instanceof DOMException && error.name === "AbortError") {
          log.info("claude-agent-sdk stream aborted", { sessionID: ctx.sessionID })
          yield { type: "finish" }
          return
        }

        log.error("claude-agent-sdk error", { error })
        yield {
          type: "error",
          error: error instanceof Error ? error : new Error(String(error)),
        }
      } finally {
        // Clean up abort handler
        ctx.abort.removeEventListener("abort", abortHandler)

        // Store SDK session ID and message map if captured
        if (sessionInfo.sdkSessionID) {
          try {
            await Session.update(ctx.sessionID, (draft) => {
              draft.sdkSessionID = sessionInfo.sdkSessionID
              // Preserve existing sdkMessageMap (consumer adds mappings via sdk-message-id events)
              if (!draft.sdkMessageMap) {
                draft.sdkMessageMap = {}
              }
              // Clear sdkFork after successful fork - we now have our own session ID
              if (draft.sdkFork) {
                draft.sdkFork = undefined
              }
            })
          } catch (e) {
            log.error("failed to store SDK session ID", { error: e })
          }
        }
      }
    },
  }

  // Register on module load
  AgentBackend.register(backend)
}

// Auto-register when imported
export default ClaudeAgentAdapter
