/** Apply the same per-step admission to native tool registrations and hints. */
export function gatedToolContext(ctx) {
  const tools = new Proxy(ctx.tools, {
    get(target, key) {
      if (key === 'register') return (definition, options = {}) => ctx.tools.register(definition, {
        ...options,
        when: async activation => (!options.when || await options.when(activation))
          && await ctx.pilotWorkspace.toolAllowed(activation.agent, definition.name, activation.signal, activation.modelSelection),
      })
      if (key === 'get') return (name, scope, toolSet) => {
        const definition = ctx.tools.get(name, scope, toolSet)
        return scope && ctx.pilotWorkspace.routingDenial(scope, name) ? undefined : definition
      }
      const value = Reflect.get(target, key, target)
      return typeof value === 'function' ? value.bind(target) : value
    },
  })
  return new Proxy(ctx, {
    get(target, key) {
      if (key === 'tools') return tools
      const value = Reflect.get(target, key, target)
      return typeof value === 'function' ? value.bind(target) : value
    },
  })
}
