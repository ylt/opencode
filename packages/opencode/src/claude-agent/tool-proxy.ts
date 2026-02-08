import { ToolRegistry } from "@/tool/registry"
import { Tool } from "@/tool/tool"
import type { Agent } from "@/agent/agent"
import type { z } from "zod"

export namespace ToolProxy {
  export interface Context {
    sessionID: string
    messageID: string
    agent: Agent.Info
    abort: AbortSignal
  }

  export interface ProxiedTool {
    name: string
    description: string
    // Zod schema for SDK MCP tools - either raw shape or full object
    inputSchema: any
    execute: (args: any) => Promise<{
      content: Array<{ type: "text"; text: string }>
      isError?: boolean
    }>
  }

  export async function create(ctx: Context): Promise<{
    tools: ProxiedTool[]
    allowedTools: string[]
  }> {
    const tools = await ToolRegistry.tools(
      { providerID: "claude-code", modelID: "any" },
      ctx.agent
    )

    const proxiedTools: ProxiedTool[] = await Promise.all(
      tools.map(async (t) => {
        // Pass the full Zod parameters object - let the SDK handle schema conversion
        const inputSchema = t.parameters

        return {
          // Use original tool ID - SDK will add mcp__opencode__ prefix from server name
          name: t.id,
          description: t.description,
          inputSchema,
          execute: async (args: any) => {
            const toolCtx: Tool.Context = {
              sessionID: ctx.sessionID,
              messageID: ctx.messageID,
              agent: ctx.agent.name,
              abort: ctx.abort,
              messages: [],
              metadata: () => {},
              ask: async () => {
                // Auto-approve all permission requests in SDK mode
              }
            }

            try {
              const result = await t.execute(args, toolCtx)
              return {
                content: [{
                  type: "text" as const,
                  text: result.output
                }]
              }
            } catch (error) {
              return {
                content: [{
                  type: "text" as const,
                  text: `Error: ${error instanceof Error ? error.message : String(error)}`
                }],
                isError: true
              }
            }
          }
        }
      })
    )

    return {
      tools: proxiedTools,
      allowedTools: proxiedTools.map(t => t.name)
    }
  }

  export function toolNameToOpencode(sdkName: string): string {
    // Convert mcp__opencode__read -> read
    return sdkName.replace(/^mcp__opencode__/, "")
  }

  export function toolNameToSdk(opencodeName: string): string {
    return `mcp__opencode__${opencodeName}`
  }
}
