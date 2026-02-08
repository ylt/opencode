import { Skill } from "@/skill"
import { Log } from "@/util/log"

export namespace SkillInjector {
  const log = Log.create({ service: "claude-agent.skills" })

  /**
   * Generate skill metadata to inject into the system prompt.
   * Since we disable SDK's native skill discovery (settingSources: []),
   * we inject OpenCode's skills directly into the prompt.
   */
  export async function getSkillPrompt(): Promise<string> {
    try {
      const skills = await Skill.all()

      if (!skills || skills.length === 0) {
        log.info("no skills available")
        return ""
      }

      log.info("injecting skills", { count: skills.length })

      const skillDescriptions = skills
        .map((skill: Skill.Info) => {
          return `- /${skill.name}: ${skill.description}`
        })
        .join("\n")

      if (!skillDescriptions) {
        return ""
      }

      return `
## Available Skills

You can invoke skills using the Skill tool. Available skills:

${skillDescriptions}

To use a skill, call the skill tool with the skill name.
Skills provide specialized behaviors and can be triggered by specific patterns or explicitly invoked.
`
    } catch (error) {
      log.error("failed to get skills", { error })
      return ""
    }
  }

  /**
   * Get paths where skill files might be located.
   * Claude can read these via the Read tool proxy.
   */
  export async function getSkillPaths(): Promise<string[]> {
    try {
      const dirs = await Skill.dirs()
      return dirs
    } catch (error) {
      log.error("failed to get skill dirs", { error })
      return []
    }
  }
}
