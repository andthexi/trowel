import { PipeError, v } from 'valleyed'

import { jobsError } from './errors.ts'
import {
	validateOperationOutcome,
	validateLoadedCreateUnit,
	validateLoadedCreateService,
	validateCreateBusObjectPath,
	type LoadedCreateConfiguration,
} from './models.ts'
export type { LoadedCreateConfiguration } from './models.ts'
import { jobSchema, jobsRequestIdPipe, jobUnitPathPipe, validateCreateDispatchBinding } from './models.ts'

const jobUnitPrefix = 'trowel-job-'
const operationUnitPrefix = 'trowel-job-operation-'
const maximumShowBytes = 256 * 1024
const maximumPathLength = 4_096
const maximumPropertyLines = 8_192
const requiredProperties = ['Id', 'LoadState', 'ActiveState', 'SubState', 'FragmentPath', 'InvocationID', 'ControlGroup'] as const
const compiledJobIdPipe = v.compile(jobSchema.pkField.pipe, { allErrors: true })
const compiledRequestIdPipe = v.compile(jobsRequestIdPipe, { allErrors: true })
const boundedIdPipe = v
	.string()
	.pipe(
		v.custom(
			(value) => value.length > 0 && Buffer.byteLength(value, 'utf8') <= 255 && !hasControlCharacter(value),
			'must be a bounded control-free unit Id',
		),
	)
const stateTokenPipe = v
	.string()
	.pipe(
		v.custom(
			(value) =>
				value.length > 0 && value.length <= 128 && Buffer.byteLength(value, 'utf8') <= 128 && /^[a-z][a-z0-9-]*$/.test(value),
			'must be a bounded lowercase state token',
		),
	)
const literalPathObservationPipe = v
	.string()
	.pipe(
		v.custom(
			(value) =>
				value === '' ||
				(value.length <= maximumPathLength &&
					Buffer.byteLength(value, 'utf8') <= maximumPathLength &&
					value.startsWith('/') &&
					!hasControlCharacter(value)),
			'must be empty or a bounded absolute control-free path observation',
		),
	)
const invocationIdObservationPipe = v
	.string()
	.pipe(v.custom((value) => value === '' || /^[0-9a-f]{32}$/.test(value), 'must be empty or canonical lowercase 128-bit hexadecimal'))
const systemdPropertiesPipe = v.object({
	Id: boundedIdPipe,
	LoadState: stateTokenPipe,
	ActiveState: stateTokenPipe,
	SubState: stateTokenPipe,
	FragmentPath: literalPathObservationPipe,
	InvocationID: invocationIdObservationPipe,
	ControlGroup: literalPathObservationPipe,
})
const compiledSystemdPropertiesPipe = v.compile(systemdPropertiesPipe, { allErrors: true })

export type SystemdManagerExecutor = (
	argv: readonly ['systemctl', '--system' | '--user', 'show', '--property=SystemState', '--value'],
) => Promise<unknown>
const managerResponsePipe = v.merge(
	v.record(v.in(['exitCode', 'stdout'] as const), v.any()),
	v.object({ exitCode: v.is(0), stdout: v.in(['running\n', 'degraded\n', 'stopping\n'] as const) }),
)
const compiledManagerResponsePipe = v.compile(managerResponsePipe, { allErrors: true })
export async function observeDispatchManagers(executor: SystemdManagerExecutor): Promise<boolean> {
	if (typeof executor !== 'function') throw jobsError('operation-conflict', 'Manager observations require an injected executor.')
	const responses = await Promise.all(
		(['--system', '--user'] as const).map(async (manager) => {
			try {
				return compiledManagerResponsePipe(
					await executor(Object.freeze(['systemctl', manager, 'show', '--property=SystemState', '--value'] as const)),
				)
			} catch {
				return null
			}
		}),
	)
	return responses.every((response) => response !== null && !(response instanceof PipeError) && response.stdout !== 'stopping\n')
}
const createOperationArgvPipe = v.tuple([
	v.is('systemd-run'),
	v.is('--user'),
	v.is('--no-block'),
	v.is('--collect'),
	v.is('--expand-environment=no'),
	v.string(),
	v.is('--property=Type=exec'),
	v.is('--property=Restart=no'),
	v.is('--property=KillMode=control-group'),
	v.is('--property=TimeoutStopSec=3s'),
	v.is('--property=RuntimeMaxSec=30s'),
	v.is('--property=UMask=0077'),
	v.is('--property=StandardInput=null'),
	v.is('--property=StandardOutput=journal'),
	v.is('--property=StandardError=journal'),
	v.is('--'),
	jobUnitPathPipe,
	v.is('--import'),
	jobUnitPathPipe,
	jobUnitPathPipe,
	v.is('operation'),
	v.is('run'),
	v.is('--state-file'),
	jobUnitPathPipe,
	v.is('--store-id'),
	jobsRequestIdPipe,
	v.is('--request-id'),
	jobsRequestIdPipe,
	v.is('--claim-id'),
	jobsRequestIdPipe,
	v.is('--attempt-id'),
	jobsRequestIdPipe,
	v.is('--worker-claim-id'),
	jobsRequestIdPipe,
])
const compiledCreateOperationArgvPipe = v.compile(createOperationArgvPipe, { allErrors: true })
export type CreateOperationArgv = readonly [...import('valleyed').PipeOutput<typeof createOperationArgvPipe>]
export type CreateOperationExecutor = (argv: CreateOperationArgv) => Promise<unknown>
export function createOperationArgv(input: unknown): CreateOperationArgv {
	const binding = validateCreateDispatchBinding(input)
	const { runtime } = binding
	const argv = compiledCreateOperationArgvPipe([
		'systemd-run',
		'--user',
		'--no-block',
		'--collect',
		'--expand-environment=no',
		`--unit=${operationSystemdUnitName(binding.requestId)}`,
		'--property=Type=exec',
		'--property=Restart=no',
		'--property=KillMode=control-group',
		'--property=TimeoutStopSec=3s',
		'--property=RuntimeMaxSec=30s',
		'--property=UMask=0077',
		'--property=StandardInput=null',
		'--property=StandardOutput=journal',
		'--property=StandardError=journal',
		'--',
		runtime.nodeExecutable,
		'--import',
		runtime.tsxLoader,
		runtime.internalMain,
		'operation',
		'run',
		'--state-file',
		binding.stateFile,
		'--store-id',
		binding.storeId,
		'--request-id',
		binding.requestId,
		'--claim-id',
		binding.claimId,
		'--attempt-id',
		binding.attemptId,
		'--worker-claim-id',
		binding.workerClaimId,
	])
	if (argv instanceof PipeError) throw jobsError('operation-conflict', 'Invalid fixed Create operation command.')
	return Object.freeze(argv)
}

export type SystemdUnitName = `${typeof jobUnitPrefix}${string}.service` | `${typeof operationUnitPrefix}${string}.service`

export type SystemdShowResult = {
	exitCode: number
	stdout: string
}

export type SystemdShowExecutor = (argv: readonly string[]) => Promise<SystemdShowResult>

export type SystemdUnitReadback = {
	kind: 'observed' | 'not-found'
	id: string
	loadState: string
	activeState: string
	subState: string
	fragmentPath: string
	invocationId: string
	controlGroup: string
}

export function jobSystemdUnitName(jobId: string): SystemdUnitName {
	const parsed = compiledJobIdPipe(jobId)
	if (parsed instanceof PipeError)
		throw jobsError('invalid-job-reference', parsed.messages.map((entry) => entry.message ?? JSON.stringify(entry)).join('; '))
	return `${jobUnitPrefix}${jobId}.service`
}

export function operationSystemdUnitName(requestId: string): SystemdUnitName {
	const parsed = compiledRequestIdPipe(requestId)
	if (parsed instanceof PipeError)
		throw jobsError('invalid-request-id', parsed.messages.map((entry) => entry.message ?? JSON.stringify(entry)).join('; '))
	return `${operationUnitPrefix}${requestId}.service`
}

export async function readJobSystemdUnit(jobId: string, executor: SystemdShowExecutor): Promise<SystemdUnitReadback> {
	return await readOwnedSystemdUnit(jobSystemdUnitName(jobId), executor)
}

export type StopCommandExecutor = (argv: readonly ['systemctl', '--user', 'stop', SystemdUnitName]) => Promise<unknown>
export function stopCommandArgv(jobId: string): readonly ['systemctl', '--user', 'stop', SystemdUnitName] {
	return Object.freeze(['systemctl', '--user', 'stop', jobSystemdUnitName(jobId)] as const)
}

export async function readOperationSystemdUnit(requestId: string, executor: SystemdShowExecutor): Promise<SystemdUnitReadback> {
	return await readOwnedSystemdUnit(operationSystemdUnitName(requestId), executor)
}

async function readOwnedSystemdUnit(expectedId: SystemdUnitName, executor: SystemdShowExecutor): Promise<SystemdUnitReadback> {
	if (typeof executor !== 'function') throw jobsError('operation-conflict', 'A systemd readback executor must be explicitly injected.')
	let result: SystemdShowResult
	try {
		result = await executor(['systemctl', '--user', 'show', '--all', expectedId])
	} catch (error) {
		throw jobsError('operation-conflict', 'USER systemd readback execution failed; no unit state was established.', error)
	}
	if (!result || result.exitCode !== 0 || typeof result.stdout !== 'string')
		throw jobsError('operation-conflict', 'USER systemd readback returned an unsuccessful or malformed execution result.')
	if (Buffer.byteLength(result.stdout, 'utf8') > maximumShowBytes)
		throw jobsError('operation-conflict', 'USER systemd readback exceeded the bounded stdout size.')
	const properties = compiledSystemdPropertiesPipe(Object.fromEntries(parseProperties(result.stdout)))
	if (properties instanceof PipeError)
		throw jobsError(
			'operation-conflict',
			`USER systemd readback contains invalid required properties: ${properties.messages.map((entry) => `${entry.path}: ${entry.message ?? JSON.stringify(entry)}`).join('; ')}`,
		)
	const {
		Id: id,
		LoadState: loadState,
		ActiveState: activeState,
		SubState: subState,
		FragmentPath: fragmentPath,
		InvocationID: invocationId,
		ControlGroup: controlGroup,
	} = properties
	if (id !== expectedId)
		throw jobsError('operation-conflict', 'USER systemd returned a different unit Id than the exact mapped owned unit.')
	return {
		kind: loadState === 'not-found' ? 'not-found' : 'observed',
		id,
		loadState,
		activeState,
		subState,
		fragmentPath,
		invocationId,
		controlGroup,
	}
}

function parseProperties(stdout: string): Map<string, string> {
	const properties = new Map<string, string>()
	if (stdout.length === 0) throw jobsError('operation-conflict', 'USER systemd readback contained no properties.')
	const lines = stdout.split('\n')
	if (lines.length > maximumPropertyLines)
		throw jobsError('operation-conflict', 'USER systemd readback exceeded the bounded property-line count.')
	for (const rawLine of lines) {
		if (rawLine.length === 0) continue
		const line = rawLine.endsWith('\r') ? rawLine.slice(0, -1) : rawLine
		const separator = line.indexOf('=')
		if (separator <= 0) {
			if (isMalformedRequiredPropertyRow(line))
				throw jobsError('operation-conflict', 'USER systemd readback contains a malformed required property row.')
			continue
		}
		const name = line.slice(0, separator)
		if (!(requiredProperties as readonly string[]).includes(name)) {
			if (isMalformedRequiredPropertyRow(line))
				throw jobsError('operation-conflict', 'USER systemd readback contains a malformed required property row.')
			continue
		}
		const value = line.slice(separator + 1)
		if (properties.has(name))
			throw jobsError('operation-conflict', `USER systemd readback contains duplicate required property '${name}'.`)
		properties.set(name, value)
	}
	return properties
}

function isMalformedRequiredPropertyRow(line: string): boolean {
	return requiredProperties.some(
		(property) => line === property || (line.startsWith(property) && !/[A-Za-z0-9]/.test(line[property.length] ?? '')),
	)
}

function hasControlCharacter(value: string): boolean {
	return Array.from(value, (character) => character.charCodeAt(0)).some((code) => code < 32 || code === 127)
}

const busResponsePipe = v.merge(
	v.record(v.in(['exitCode', 'stdout'] as const), v.any()),
	v.object({
		exitCode: v.is(0 as const),
		stdout: v.string().pipe(v.custom((value) => Buffer.byteLength(value, 'utf8') <= maximumShowBytes, 'must be bounded bus JSON')),
	}),
)
const compiledBusResponsePipe = v.compile(busResponsePipe, { allErrors: true })
export function validateCreateConfigurationResponse(value: unknown): { exitCode: 0; stdout: string } {
	const response = compiledBusResponsePipe(value)
	if (response instanceof PipeError) throw jobsError('operation-conflict', 'Unsuccessful or malformed bounded bus response.')
	return structuredClone(response)
}
export type SystemdConfigurationArgv = readonly [
	'busctl',
	'--user',
	'--json=short',
	'call',
	'org.freedesktop.systemd1',
	string,
	'org.freedesktop.systemd1.Manager' | 'org.freedesktop.DBus.Properties',
	'GetUnit' | 'GetAll',
	's',
	string,
]
export type SystemdConfigurationExecutor = (argv: SystemdConfigurationArgv) => Promise<unknown>
const busPrefix = ['busctl', '--user', '--json=short', 'call', 'org.freedesktop.systemd1'] as const
function parseBusResponse(value: unknown): Record<string, import('./models.ts').JobsJsonValue> {
	const response = validateCreateConfigurationResponse(value)
	let parsed: unknown
	try {
		parsed = JSON.parse(response.stdout)
	} catch {
		throw jobsError('operation-conflict', 'Truncated or invalid bus JSON.')
	}
	const tokens: string[] = []
	for (let index = 0; index < response.stdout.length; index++) {
		const character = response.stdout[index]
		if (character === '"') {
			const start = index++
			while (index < response.stdout.length) {
				if (response.stdout.charCodeAt(index) === 92) index += 2
				else if (response.stdout[index] === '"') break
				else index++
			}
			tokens.push(response.stdout.slice(start, index + 1))
		} else if ('{}[]:,'.includes(character)) tokens.push(character)
	}
	const stack: (Set<string> | null)[] = []
	for (let index = 0; index < tokens.length; index++) {
		const token = tokens[index]
		if (token === '{') stack.push(new Set())
		else if (token === '[') stack.push(null)
		else if (token === '}' || token === ']') stack.pop()
		else if (token.startsWith('"') && tokens[index + 1] === ':') {
			const keys = stack.at(-1)
			const key = JSON.parse(token) as string
			if (!keys || keys.has(key)) throw jobsError('operation-conflict', 'Duplicate bus JSON property.')
			keys.add(key)
		}
	}
	return validateOperationOutcome(parsed)
}
async function readBusProjection<T>(
	executor: SystemdConfigurationExecutor,
	argv: SystemdConfigurationArgv,
	admit: (value: unknown) => T,
): Promise<T> {
	const parsed = parseBusResponse(await executor(Object.freeze(argv)))
	if (
		parsed.type !== 'a{sv}' ||
		Object.keys(parsed).length !== 2 ||
		!Array.isArray(parsed.data) ||
		parsed.data.length !== 1 ||
		!parsed.data[0] ||
		typeof parsed.data[0] !== 'object' ||
		Array.isArray(parsed.data[0])
	)
		throw jobsError('operation-conflict', 'GetAll must return exactly one typed property dictionary.')
	const properties = parsed.data[0]
	if (Object.keys(properties).length > maximumPropertyLines) throw jobsError('operation-conflict', 'Too many bus properties.')
	return admit(properties)
}
export function jobSystemdObjectPath(jobId: string): string {
	const name = jobSystemdUnitName(jobId)
	return `/org/freedesktop/systemd1/unit/${name.replace(/[^A-Za-z0-9]/g, (character) => `_${character.charCodeAt(0).toString(16).padStart(2, '0')}`)}`
}
export async function readLoadedCreateConfiguration(
	jobId: string,
	executor: SystemdConfigurationExecutor,
): Promise<LoadedCreateConfiguration> {
	if (typeof executor !== 'function')
		throw jobsError('operation-conflict', 'Loaded configuration requires an injected fixed bus executor.')
	const name = jobSystemdUnitName(jobId)
	const objectPath = validateCreateBusObjectPath(
		parseBusResponse(
			await executor(
				Object.freeze([...busPrefix, '/org/freedesktop/systemd1', 'org.freedesktop.systemd1.Manager', 'GetUnit', 's', name]),
			),
		),
	)
	const expectedPath = jobSystemdObjectPath(jobId)
	if (objectPath !== expectedPath) throw jobsError('operation-conflict', 'GetUnit object path differs from its exact mapped unit.')
	const unit = await readBusProjection(
		executor,
		[...busPrefix, objectPath, 'org.freedesktop.DBus.Properties', 'GetAll', 's', 'org.freedesktop.systemd1.Unit'],
		validateLoadedCreateUnit,
	)
	const service = await readBusProjection(
		executor,
		[...busPrefix, objectPath, 'org.freedesktop.DBus.Properties', 'GetAll', 's', 'org.freedesktop.systemd1.Service'],
		validateLoadedCreateService,
	)
	if (unit.Id.data !== name) throw jobsError('operation-conflict', 'Loaded unit Id differs from its exact mapping.')
	return { objectPath, unit, service }
}

if (import.meta.vitest) {
	const { describe, expect, test } = import.meta.vitest
	const jobId = '10000000-0000-4000-8000-000000000002'
	const requestId = '10000000-0000-4000-8000-000000000003'
	const mappedJobUnit = `trowel-job-${jobId}.service`
	const mappedOperationUnit = `trowel-job-operation-${requestId}.service`
	const validProperties = (id = mappedJobUnit) => ({
		Id: id,
		LoadState: 'loaded',
		ActiveState: 'inactive',
		SubState: 'dead',
		FragmentPath: '/home/user/.config/systemd/user/trowel-job-unit.service',
		InvocationID: '0123456789abcdef0123456789abcdef',
		ControlGroup: '/user.slice/user-1000.slice/user@1000.service/app.slice/trowel-job-unit.service',
	})
	const serializeProperties = (properties: Record<string, string>) =>
		`${Object.entries(properties)
			.map(([key, value]) => `${key}=${value}`)
			.join('\n')}\n`
	const successfulExecutor =
		(stdout: string): SystemdShowExecutor =>
		async () => ({ exitCode: 0, stdout })

	describe('bounded USER systemd readback', () => {
		test('maps canonical UUIDs literally in job and operation unit names', () => {
			expect(jobSystemdUnitName(jobId)).toBe(mappedJobUnit)
			expect(operationSystemdUnitName(requestId)).toBe(mappedOperationUnit)
			expect(() => jobSystemdUnitName('10000000-0000-4000-8000-000000000001/')).toThrowError(
				expect.objectContaining({ code: 'invalid-job-reference' }),
			)
		})

		test('rejects invalid schema-owned job and request ids before executor invocation', async () => {
			let calls = 0
			const executor: SystemdShowExecutor = async () => {
				calls += 1
				return { exitCode: 0, stdout: '' }
			}
			for (const invalid of [
				'bad',
				'abcdefab-cdef-4abc-8abc-abcdefabcdef'.toUpperCase(),
				'10000000-0000-1000-8000-000000000002',
				'10000000-0000-4000-7000-000000000002',
				`${jobId}/x`,
				` ${jobId}`,
			]) {
				expect(() => jobSystemdUnitName(invalid)).toThrowError(expect.objectContaining({ code: 'invalid-job-reference' }))
				await expect(readJobSystemdUnit(invalid, executor)).rejects.toMatchObject({ code: 'invalid-job-reference' })
			}
			for (const invalid of [
				'bad',
				'abcdefab-cdef-4abc-8abc-abcdefabcdef'.toUpperCase(),
				'10000000-0000-1000-8000-000000000003',
				'10000000-0000-4000-7000-000000000003',
				`${requestId}/x`,
				` ${requestId}`,
			]) {
				expect(() => operationSystemdUnitName(invalid)).toThrowError(expect.objectContaining({ code: 'invalid-request-id' }))
				await expect(readOperationSystemdUnit(invalid, executor)).rejects.toMatchObject({ code: 'invalid-request-id' })
			}
			expect(calls).toBe(0)
		})

		test('uses only fixed read-only USER systemctl argv for both mappings', async () => {
			const calls: string[][] = []
			const executor: SystemdShowExecutor = async (argv) => {
				calls.push([...argv])
				const expected = argv.at(-1) === mappedJobUnit ? mappedJobUnit : mappedOperationUnit
				return { exitCode: 0, stdout: serializeProperties(validProperties(expected)) }
			}
			await readJobSystemdUnit(jobId, executor)
			await readOperationSystemdUnit(requestId, executor)
			expect(calls).toEqual([
				['systemctl', '--user', 'show', '--all', mappedJobUnit],
				['systemctl', '--user', 'show', '--all', mappedOperationUnit],
			])
		})

		test('returns exact Id-bound observations without path normalization or UUID conversion', async () => {
			const properties = validProperties()
			properties.FragmentPath = '/literal/../unit.service'
			properties.ControlGroup = '/user.slice/literal/../unit.service'
			const result = await readJobSystemdUnit(jobId, successfulExecutor(serializeProperties(properties)))
			expect(result).toEqual({
				kind: 'observed',
				id: mappedJobUnit,
				loadState: 'loaded',
				activeState: 'inactive',
				subState: 'dead',
				fragmentPath: properties.FragmentPath,
				invocationId: properties.InvocationID,
				controlGroup: properties.ControlGroup,
			})
		})

		test('treats CRLF as transport framing and rejects literal control characters in paths', async () => {
			const properties = validProperties()
			properties.FragmentPath = '/literal/../unit.service'
			const crlf = serializeProperties(properties).replaceAll('\n', '\r\n')
			await expect(readJobSystemdUnit(jobId, successfulExecutor(crlf))).resolves.toMatchObject({
				fragmentPath: properties.FragmentPath,
			})
			await expect(
				readJobSystemdUnit(
					jobId,
					successfulExecutor(serializeProperties({ ...properties, FragmentPath: '/literal/\u0001unit.service' })),
				),
			).rejects.toMatchObject({ code: 'operation-conflict' })
		})

		test('preserves unknown and transitional states instead of treating them as stopped', async () => {
			const properties = { ...validProperties(), LoadState: 'future-load', ActiveState: 'deactivating', SubState: 'future-substate' }
			const result = await readJobSystemdUnit(jobId, successfulExecutor(serializeProperties(properties)))
			expect(result).toMatchObject({
				kind: 'observed',
				loadState: 'future-load',
				activeState: 'deactivating',
				subState: 'future-substate',
			})
		})

		test('admits not-found only for exact mapped Id and explicit not-found LoadState', async () => {
			const properties = { ...validProperties(), LoadState: 'not-found', FragmentPath: '', InvocationID: '', ControlGroup: '' }
			await expect(readJobSystemdUnit(jobId, successfulExecutor(serializeProperties(properties)))).resolves.toMatchObject({
				kind: 'not-found',
				id: mappedJobUnit,
				loadState: 'not-found',
			})
			await expect(
				readJobSystemdUnit(jobId, successfulExecutor(serializeProperties({ ...properties, Id: 'trowel-job-foreign.service' }))),
			).rejects.toMatchObject({ code: 'operation-conflict' })
		})

		test('rejects every missing or duplicate required property', async () => {
			const properties = validProperties()
			for (const property of Object.keys(properties)) {
				const missing = { ...properties }
				delete missing[property as keyof typeof properties]
				await expect(readJobSystemdUnit(jobId, successfulExecutor(serializeProperties(missing)))).rejects.toMatchObject({
					code: 'operation-conflict',
				})
				const duplicate = `${serializeProperties(properties)}${property}=${properties[property as keyof typeof properties]}\n`
				await expect(readJobSystemdUnit(jobId, successfulExecutor(duplicate))).rejects.toMatchObject({ code: 'operation-conflict' })
			}
		})

		test('rejects bare required-property rows before or after their valid row', async () => {
			const properties = validProperties()
			const validRows = serializeProperties(properties)
			for (const property of Object.keys(properties)) {
				for (const stdout of [`${property}\n${validRows}`, `${validRows}${property}\n`]) {
					await expect(readJobSystemdUnit(jobId, successfulExecutor(stdout))).rejects.toMatchObject({
						code: 'operation-conflict',
					})
				}
			}
		})

		test('rejects malformed required values and preserves unrelated --all output', async () => {
			const properties = validProperties()
			const validAndUnrelated = `${serializeProperties(properties)}ExecStart=/bin/example\nMalformed extra property\n`
			await expect(readJobSystemdUnit(jobId, successfulExecutor(validAndUnrelated))).resolves.toMatchObject({ kind: 'observed' })
			for (const stdout of [
				`${serializeProperties(properties)}LoadState=${'x'.repeat(129)}\n`,
				serializeProperties({ ...properties, Id: '' }),
				serializeProperties({ ...properties, LoadState: 'Not Found' }),
				serializeProperties({ ...properties, ActiveState: '' }),
				serializeProperties({ ...properties, SubState: 'bad state' }),
				serializeProperties({ ...properties, LoadState: 'x'.repeat(129) }),
				serializeProperties({ ...properties, FragmentPath: 'relative/unit.service' }),
				serializeProperties({ ...properties, FragmentPath: `/${'x'.repeat(4_096)}` }),
				serializeProperties({ ...properties, ControlGroup: `/${'x'.repeat(4_096)}` }),
				serializeProperties({ ...properties, InvocationID: '01234567-89ab-4cde-8fab-0123456789ab' }),
				serializeProperties({ ...properties, InvocationID: 'A123456789abcdef0123456789abcdef' }),
				serializeProperties({ ...properties, ControlGroup: 'relative/group' }),
			])
				await expect(readJobSystemdUnit(jobId, successfulExecutor(stdout))).rejects.toMatchObject({ code: 'operation-conflict' })
		})

		test('rejects executor errors, nonzero exits and malformed execution results as no proof', async () => {
			await expect(
				readJobSystemdUnit(jobId, async () => {
					throw new Error('executor failed')
				}),
			).rejects.toMatchObject({ code: 'operation-conflict' })
			await expect(
				readJobSystemdUnit(jobId, async () => ({ exitCode: 1, stdout: serializeProperties(validProperties()) })),
			).rejects.toMatchObject({ code: 'operation-conflict' })
			await expect(
				readJobSystemdUnit(jobId, async () => ({ exitCode: 0, stdout: 42 }) as unknown as SystemdShowResult),
			).rejects.toMatchObject({ code: 'operation-conflict' })
		})

		test('bounds total stdout and individual required property values', async () => {
			const properties = validProperties()
			const oversizedProperty = serializeProperties({ ...properties, FragmentPath: `/${'x'.repeat(32 * 1024)}` })
			await expect(readJobSystemdUnit(jobId, successfulExecutor(oversizedProperty))).rejects.toMatchObject({
				code: 'operation-conflict',
			})
			const oversizedOutput = `${serializeProperties(properties)}${'X'.repeat(256 * 1024)}`
			await expect(readJobSystemdUnit(jobId, successfulExecutor(oversizedOutput))).rejects.toMatchObject({
				code: 'operation-conflict',
			})
		})

		test('requires an explicitly injected executor and configures no host default', async () => {
			const readWithoutExecutor = readJobSystemdUnit as unknown as (id: string) => Promise<SystemdUnitReadback>
			await expect(readWithoutExecutor(jobId)).rejects.toMatchObject({ code: 'operation-conflict' })
		})
	})
}
