import { Plugin } from "@/plugin"
import type { Agent } from "@/agent/agent"
import type { Provider } from "@/provider/provider"
import { ToolProxy } from "./tool-proxy"
import { Log } from "@/util/log"

export namespace HookAdapter {
  const log = Log.create({ service: "claude-agent.hooks" })

  export interface Context {
    sessionID: string
    agent: Agent.Info
    model: Provider.Model
  }

  /**
   * Extract patterns from tool input for permission checking.
   * Different tools have patterns in different fields.
   */
  function extractPatterns(toolName: string, toolInput: Record<string, any>): string[] {
    // File operation tools
    if (toolInput.filePath) return [toolInput.filePath]
    if (toolInput.file_path) return [toolInput.file_path]
    if (toolInput.path) return [toolInput.path]

    // Bash/command tools
    if (toolInput.command) return [toolInput.command]

    // Glob/search tools
    if (toolInput.pattern) return [toolInput.pattern]
    if (toolInput.glob) return [toolInput.glob]

    // Multi-file tools
    if (toolInput.paths && Array.isArray(toolInput.paths)) return toolInput.paths
    if (toolInput.files && Array.isArray(toolInput.files)) return toolInput.files

    // Default: allow all (permission system will use "*")
    return ["*"]
  }

  export interface PreToolUseResult {
    decision: "approve" | "block"
    reason?: string
    updatedInput?: Record<string, any>
  }

  export interface PostToolUseResult {
    // No specific output needed
  }

  export interface StopResult {
    decision: "continue" | "stop"
    reason?: string
  }

  export async function preToolUse(
    ctx: Context,
    toolName: string,
    toolInput: Record<string, any>,
    toolCallId: string
  ): Promise<PreToolUseResult> {
    const opencodeToolName = ToolProxy.toolNameToOpencode(toolName)
    const patterns = extractPatterns(opencodeToolName, toolInput)

    log.info("preToolUse", { tool: opencodeToolName, patterns })

    // Note: In SDK mode, we skip the interactive PermissionNext.ask() because
    // the SDK handles its own permission system via canUseTool callback.
    // The canUseTool callback is what gates tool execution at the SDK level.
    // Here we just fire plugin hooks for observability.

    // Fire plugin hooks
    try {
      await Plugin.trigger(
        "tool.execute.before",
        {
          sessionID: ctx.sessionID,
          tool: opencodeToolName,
          callID: toolCallId,
        },
        {
          args: toolInput
        }
      )
    } catch (error) {
      log.warn("plugin hook error in preToolUse", { error })
    }

    return { decision: "approve" }
  }

  export async function postToolUse(
    ctx: Context,
    toolName: string,
    toolInput: Record<string, any>,
    toolResult: any,
    toolCallId: string
  ): Promise<PostToolUseResult> {
    const opencodeToolName = ToolProxy.toolNameToOpencode(toolName)

    log.info("postToolUse", { tool: opencodeToolName })

    // Fire plugin hooks
    await Plugin.trigger(
      "tool.execute.after",
      {
        sessionID: ctx.sessionID,
        tool: opencodeToolName,
        callID: toolCallId,
      },
      {
        output: toolResult,
        title: "",
        metadata: {}
      }
    )

    return {}
  }

  export async function shouldStop(
    ctx: Context,
    stepCount: number
  ): Promise<StopResult> {
    const maxSteps = ctx.agent.steps
    if (maxSteps && stepCount >= maxSteps) {
      return { decision: "stop", reason: "Step limit reached" }
    }
    return { decision: "continue" }
  }
}
