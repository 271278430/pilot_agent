/** Keep native subagent behavior while applying Pilot's step-time admission. */
import * as Native from '@deepseek-ai/dsh-tool-subagent'
import { gatedToolContext } from './gated-tools.mjs'

export const name = 'pilot-native-delegation'
export const inject = [...Native.inject, 'pilotWorkspace']
export const Config = Native.Config

export async function apply(ctx, config) {
  return Native.apply(gatedToolContext(ctx), config)
}
