import { v, type Pipe } from 'valleyed'

// Reuse only wrapper graphs for stable project schemas. Valleyed still validates
// each current input and preserves its native error/transform behavior.
const jsonPipes = new WeakMap<object, Pipe<any, any>>()

export function validateJson<T> (pipe: Pipe<any, T>, json: string, label: string): T {
	let jsonPipe = jsonPipes.get(pipe)
	if (!jsonPipe) {
		jsonPipe = v.fromJson(pipe)
		jsonPipes.set(pipe, jsonPipe)
	}
	const result = v.validate(jsonPipe, json)
	if (!result.valid) {
		const messages = result.error.messages.map((m) => `  · ${m.message ?? JSON.stringify(m)}`).join('\n')
		throw new Error(`${label}:\n${messages}`)
	}
	return result.value
}
