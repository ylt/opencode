import type { Provider } from "@/provider/provider"
import type { Agent } from "@/agent/agent"
import type { MessageV2 } from "@/session/message-v2"
import type { LLM } from "@/session/llm"

export namespace AgentBackend {
  export interface Context {
    sessionID: string
    model: Provider.Model
    agent: Agent.Info
    abort: AbortSignal
    messages: LLM.StreamInput["messages"]
    system: string[]
    user: MessageV2.User
    tools: LLM.StreamInput["tools"]
  }

  export interface StreamEvent {
    type: string
    [key: string]: any
  }

  export interface Backend {
    name: string
    stream(ctx: Context): AsyncGenerator<StreamEvent>
  }

  // Registry of available backends
  const backends = new Map<string, Backend>()

  export function register(backend: Backend) {
    backends.set(backend.name, backend)
  }

  export function get(name: string): Backend | undefined {
    return backends.get(name)
  }

  export function isClaudeCodeProvider(providerID: string): boolean {
    return providerID === "claude-code"
  }
}
