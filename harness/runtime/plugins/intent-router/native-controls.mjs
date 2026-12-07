/** Native subagent controls with the same admission as dispatch. */
import * as Native from '@deepseek-ai/dsh-tool-subagent-control'
import { gatedToolContext } from './gated-tools.mjs'
export const name = 'pilot-native-controls'
export const inject = [...Native.inject, 'pilotWorkspace']
export function apply(ctx, config) { return Native.apply(gatedToolContext(ctx), config) }
