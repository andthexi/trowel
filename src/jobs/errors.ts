export type JobsErrorCode =
	| 'invalid-bootstrap'
	| 'invalid-definition'
	| 'invalid-namespace'
	| 'invalid-request-id'
	| 'invalid-job-reference'
	| 'store-corrupt'
	| 'store-foreign'
	| 'store-unsupported'
	| 'permission-denied'
	| 'job-not-found'
	| 'job-conflict'
	| 'request-conflict'
	| 'operation-not-found'
	| 'stale-operation'
	| 'operation-conflict'
	| 'repository-closed'

export class JobsError extends Error {
	constructor(
		readonly code: JobsErrorCode,
		message: string,
		options?: ErrorOptions,
	) {
		super(message, options)
		this.name = 'JobsError'
	}
}

export function jobsError(code: JobsErrorCode, message: string, cause?: unknown): JobsError {
	return new JobsError(code, message, cause === undefined ? undefined : { cause })
}
