/** Keep native history maintenance for turns that can reach a provider. */
import { BasicCompactionEngine } from '@deepseek-ai/dsh-compaction-basic'

export const name = 'pilot-native-compaction'
export const Config = BasicCompactionEngine.Config
export const inject = [...BasicCompactionEngine.inject, 'pilotWorkspace']

export function apply(ctx, config) {
  // Only the native engine's own automatic pressure checks are conditional.
  // Manual compaction, overflow recovery and other plugins keep their hooks.
  const scoped = ctx.extend({
    on(event, listener, options) {
      if (event !== 'agent/pre-step' && event !== 'agent/request') return ctx.on(event, listener, options)
      return ctx.on(event, function (payload, next) {
        if (ctx.pilotWorkspace.router?.localBoundary?.(payload.agent)) return next()
        return listener.call(this, payload, next)
      }, options)
    },
  })
  new BasicCompactionEngine(scoped, config)
}
