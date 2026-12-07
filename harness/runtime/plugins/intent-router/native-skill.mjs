/** Native skill loading with the same admission as dispatch. */
import * as Native from '@deepseek-ai/dsh-tool-skill'
import { gatedToolContext } from './gated-tools.mjs'
export const name = 'pilot-native-skill'
export const inject = [...Native.inject, 'pilotWorkspace']
export const Config = Native.Config
export function apply(ctx, config) { return Native.apply(gatedToolContext(ctx), config) }
