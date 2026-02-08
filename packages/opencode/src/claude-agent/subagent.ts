import { Agent } from "@/agent/agent"
import { Session } from "@/session"
import { Log } from "@/util/log"
import { Identifier } from "@/id/id"

export namespace SubagentHandler {
  const log = Log.create({ service: "claude-agent.subagent" })

  export interface TaskInput {
    agent_name?: string
    subagent_type?: string
    prompt: string
    description?: string
  }

  export interface TaskResult {
    sessionID: string
    agent: string
    result?: string
  }

  /**
   * Handle Task tool calls from the SDK to spawn OpenCode subagents.
   * This allows the SDK's Claude to delegate work to subagents that
   * can use either the native OpenCode backend or the SDK backend.
   */
  export async function handleTaskTool(
    input: TaskInput,
    ctx: { sessionID: string; parentAgent: Agent.Info }
  ): Promise<TaskResult> {
    const agentName = input.agent_name || input.subagent_type || "general"

    log.info("spawning subagent", {
      parentSession: ctx.sessionID,
      agent: agentName,
      prompt: input.prompt.slice(0, 100)
    })

    // Get the agent configuration
    const agent = await Agent.get(agentName)
    if (!agent) {
      const available = (await Agent.list()).map(a => a.name).join(", ")
      throw new Error(`Unknown agent: ${agentName}. Available agents: ${available}`)
    }

    // Get parent session info
    const parentSession = await Session.get(ctx.sessionID)
    if (!parentSession) {
      throw new Error(`Parent session not found: ${ctx.sessionID}`)
    }

    // Create child session linked to parent
    const childSession = await Session.createNext({
      parentID: ctx.sessionID,
      title: input.description || `${agentName}: ${input.prompt.slice(0, 50)}`,
      directory: parentSession.directory,
      permission: agent.permission
    })

    log.info("created child session", {
      parentID: ctx.sessionID,
      childID: childSession.id,
      agent: agentName
    })

    // Create initial user message in the child session
    const messageID = Identifier.ascending("message")
    await Session.updateMessage({
      id: messageID,
      sessionID: childSession.id,
      role: "user",
      time: {
        created: Date.now(),
      },
      agent: agent.name,
      model: agent.model || {
        providerID: "anthropic",
        modelID: "claude-sonnet-4-20250514",
      },
    })

    // Add the prompt as a text part
    await Session.updatePart({
      id: Identifier.ascending("part"),
      messageID,
      sessionID: childSession.id,
      type: "text",
      text: input.prompt,
      time: {
        start: Date.now(),
      },
    })

    // The child session will be processed by OpenCode's session system
    // which will use the appropriate backend (native or SDK) based on
    // the agent's model configuration

    return {
      sessionID: childSession.id,
      agent: agentName
    }
  }

  /**
   * Check if a tool call is a Task/subagent spawn request
   */
  export function isTaskTool(toolName: string): boolean {
    const name = toolName.replace(/^mcp__opencode__/, "")
    return name === "task" || name === "Task"
  }
}
