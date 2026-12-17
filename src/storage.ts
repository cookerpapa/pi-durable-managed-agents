import { collectCommands, enqueueCommands, type PlatformCommands } from "./platform-command.ts";
// Adapted from Pi Durable 1.0.0 SQLite storage (Earendil Inc., MIT). See LICENSE-PI-DURABLE.
import type { Context } from "@earendil-works/chord/context";
import type { JsonValue } from "@earendil-works/chord/json";
import { apply, type Op } from "@earendil-works/chord/delta";
import { ROOT_CONVERSATION_ID, StorageRequestError } from "@earendil-works/pi-durable";
import type { Pool } from "pg";
import type {
	CommitResult,
	ScanOrder,
	ConversationId,
	ConversationQuery,
	ConversationRecord,
	Cursor,
	DocumentAddress,
	DocumentContent,
	DocumentCreate,
	DocumentId,
	DocumentPoint,
	DocumentQuery,
	DocumentRecord,
	EntryId,
	EntryQuery,
	EntryRecord,
	Id,
	JsonObject,
	Page,
	Seq,
	Storage,
	StorageWrite,
	StoredDocument,
	SubmissionId,
	SubmissionQuery,
	SubmissionRecord,
	TaskId,
	TaskQuery,
	TaskRecord,
} from "@earendil-works/pi-durable";
import { inTransaction, SessionQueries, type SqlValue } from "./postgres.ts";
import { agentMetadata, initialAgent, type AgentMetadata, branchSegments, readBranch, type Segment } from "./branch-history.ts";
import type { CachedEntry, EntryHistoryCache } from "./entry-history-cache.ts";
import { assertSessionWrite, ensureSessionFencing, type SessionLease } from "./session-leases.ts";

type StoredTask = TaskRecord<JsonValue, JsonValue, JsonValue>;
class BatchRefused extends Error {}

type TableName = "conversation" | "entry" | "task" | "submission" | "document";
type RecordIdRow = { readonly record_type: TableName };
type JsonRow = { readonly record: string };
type EntryJsonRow = { readonly record: string; readonly commit_seq: string };
type EntryPageRow = { readonly id: string; readonly commit_seq: string; readonly record: string | null };
type RevisionRow = {
	readonly seq: string;
	readonly kind: DocumentContent["kind"];
	readonly version: number;
	readonly content: string;
};
type IdRow = { readonly id: string };
type MetadataRow = { readonly next_id: string; readonly next_seq: string };
type DocumentAction = {
	create?: DocumentCreate;
	copy?: Extract<StorageWrite, { readonly type: "document.copy" }>["source"];
	content?: DocumentContent;
	retire: boolean;
};
type ScopeColumns = {
	readonly scopeKind: DocumentRecord["scope"]["kind"];
	readonly ownerId: number;
};

function idFromNumber<I extends Id<string>>(value: number): I {
	return value as I;
}

function readSequence(value: string): Seq {
	const seq = Number(value);
	if (!Number.isSafeInteger(seq) || seq < 1) throw new Error("Invalid durable commit sequence");
	return seq as Seq;
}

const parseJson = <T>(value: string): T => JSON.parse(value) as T;
const encodeJson = (value: unknown): string => JSON.stringify(value) as string;
// Encoding identities as JSON keeps embedded NULs and lone UTF-16 surrogates lossless in PostgreSQL text.
export const encodeIndexedString = (value: string): string => JSON.stringify(value);

function scanStart(cursor: Cursor | undefined, requested?: ScanOrder, fallback: ScanOrder = "ascending") {
	const order = cursor ? (cursor.order === undefined ? fallback : cursor.order) : (requested ?? fallback);
	const after = cursor?.after;
	if ((order !== "ascending" && order !== "descending") || (requested !== undefined && requested !== order)
		|| (cursor && (typeof after !== "number" || !Number.isSafeInteger(after)))) {
		throw new StorageRequestError("Invalid storage cursor or scan order");
	}
	const ascending = order === "ascending";
	return { order: order as ScanOrder, after: typeof after === "number" ? after : undefined, ascending, direction: ascending ? "ASC" as const : "DESC" as const };
}

function page<T extends { readonly id: Id<string> }>(values: readonly T[], limit: number, order: ScanOrder = "ascending"): Page<T, Cursor> {
	const items = values.slice(0, limit);
	return values.length > limit ? { items, next: { after: items[items.length - 1]!.id, order } } : { items };
}

const scopeColumns = (scope: DocumentRecord["scope"]): ScopeColumns => {
	switch (scope.kind) {
		case "session":
			return { scopeKind: "session", ownerId: 0 };
		case "conversation":
			return { scopeKind: "conversation", ownerId: scope.conversationId };
		case "task":
			return { scopeKind: "task", ownerId: scope.taskId };
	}
};

const addressParts = (address: DocumentAddress | DocumentCreate | DocumentRecord) => {
	const scope = scopeColumns(address.scope);
	return {
		kind: encodeIndexedString(address.kind),
		...scope,
		family: address.key !== undefined,
		keyValue: encodeIndexedString(address.key ?? ""),
	};
};

const addressKey = (address: DocumentAddress | DocumentCreate | DocumentRecord): string => {
	const parts = addressParts(address);
	return JSON.stringify([parts.kind, parts.scopeKind, parts.ownerId, parts.family, parts.keyValue]);
};

const isAliveAt = (record: DocumentRecord, at: DocumentPoint): boolean => {
	if (at === "current") return record.retiredAt === undefined;
	return record.createdAt <= at && (record.retiredAt === undefined || at < record.retiredAt);
};

export const isCurrentOnly = (record: DocumentRecord): boolean =>
	record.scope.kind !== "conversation" || record.history === "latest";

const writeId = (write: StorageWrite): Id<string> | undefined => {
	switch (write.type) {
		case "conversation":
		case "entry":
		case "task":
		case "submission":
			return write.value.id;
		case "document.create":
		case "document.copy":
			return write.record.id;
		case "document.change":
		case "document.retire":
			return undefined;
	}
};

async function materializeDocument(
	executor: SessionQueries,
	id: DocumentId,
	at: DocumentPoint,
): Promise<StoredDocument | undefined> {
	const row = await executor.get<JsonRow>("SELECT record FROM pi_durable.documents WHERE session_id = $1 AND id = $2", id);
	if (row === undefined) return undefined;
	const record = parseJson<DocumentRecord>(row.record);
	if (at !== "current" && isCurrentOnly(record)) {
		throw new StorageRequestError(`Document ${id} does not retain historical content`);
	}
	if (!isAliveAt(record, at)) return undefined;
	const upper = at === "current" ? Number.MAX_SAFE_INTEGER : at;
	const base = await executor.get<RevisionRow>(
		`SELECT seq, kind, version, content FROM pi_durable.document_revisions
			WHERE session_id = $1 AND document_id = $2 AND kind = 'base' AND seq <= $3 ORDER BY seq DESC LIMIT 1`,
		id,
		upper,
	);
	if (base === undefined) throw new Error(`Document ${id} is missing a required base`);
	let value = parseJson<JsonObject>(base.content);
	const tail = await executor.all<RevisionRow>(
		`SELECT seq, kind, version, content FROM pi_durable.document_revisions
			WHERE session_id = $1 AND document_id = $2 AND seq > $3 AND seq <= $4 ORDER BY seq`,
		id,
		base.seq,
		upper,
	);
	for (const revision of tail) {
		if (revision.kind !== "delta" || revision.version !== base.version) {
			throw new Error(`Document ${id} crosses a stored version boundary without a base`);
		}
		value = apply(value, parseJson<readonly Op[]>(revision.content)) as JsonObject;
	}
	return { record, version: base.version, value, deltasSinceBase: tail.length };
}

export async function readConversationDocument(
	executor: SessionQueries, conversationId: ConversationId, kind: string,
): Promise<StoredDocument | undefined> {
	const parts = addressParts({ kind, scope: { kind: "conversation", conversationId } });
	const row = await executor.get<IdRow>(
		`SELECT id FROM pi_durable.documents
		  WHERE session_id=$1 AND kind=$2 AND scope_kind=$3 AND owner_id=$4 AND family=$5
		    AND key_value=$6 AND retired_at IS NULL`,
		parts.kind, parts.scopeKind, parts.ownerId, parts.family, parts.keyValue,
	);
	if (row) return materializeDocument(executor, idFromNumber<DocumentId>(Number(row.id)), "current");
}

type EntryReadOptions = {
	branch?: readonly Segment[];
	history?: EntryHistoryCache;
	firstLocalId?: number;
	conversation?: (id: ConversationId) => Promise<ConversationRecord | undefined>;
	onRead?: (id: EntryId, bytes: number) => void;
};

export class PostgresEntries {
	private readonly db: SessionQueries;
	private readonly sessionId: string;
	private readonly ceiling: number;
	private readonly options: EntryReadOptions;
	private readonly own: readonly Segment[];
	private readonly inherited: readonly Segment[];

	constructor(db: SessionQueries, sessionId: string, options: EntryReadOptions) {
		this.db = db;
		this.sessionId = sessionId;
		this.options = options;
		this.own = options.branch?.filter(s => s.source === sessionId) ?? [];
		this.inherited = options.branch?.filter(s => s.source !== sessionId) ?? [];
		this.ceiling = options.firstLocalId === undefined ? Number.MAX_SAFE_INTEGER : options.firstLocalId - 1;
	}

	private decode(record: string): EntryRecord {
		const entry = parseJson<EntryRecord>(record);
		this.options.onRead?.(entry.id, Buffer.byteLength(record));
		return entry;
	}

	private async readConversation(id: ConversationId): Promise<ConversationRecord | undefined> {
		if (this.options.conversation) return this.options.conversation(id);
		const row = await this.db.get<JsonRow>("SELECT record FROM pi_durable.conversations WHERE session_id = $1 AND id = $2", id);
		return row === undefined ? undefined : parseJson<ConversationRecord>(row.record);
	}

	async readEntry(
		idOrConversationId: EntryId | ConversationId,
		idOrContext: EntryId | Context,
		context?: Context,
	): Promise<{ readonly entry: EntryRecord; readonly commitSeq: Seq } | undefined> {
		const id =
			context === undefined
				? idFromNumber<EntryId>(idOrConversationId)
				: typeof idOrContext === "number"
					? idFromNumber<EntryId>(idOrContext)
					: undefined;
		if (id === undefined) throw new StorageRequestError("Storage.entry() requires an entry ID");
		let conversation: ConversationRecord | undefined;
		if (context !== undefined) {
			const conversationId = idFromNumber<ConversationId>(idOrConversationId);
			conversation = await this.readConversation(conversationId);
			if (conversation === undefined) throw new StorageRequestError(`Unknown conversation: ${conversationId}`);
		}
		const branch = this.inherited;
		if (branch.length && id <= branch[0].hi) {
			while (conversation?.parent) {
				if (id > conversation.parent.at) return undefined;
				conversation = await this.readConversation(conversation.parent.conversationId);
			}
			if (conversation && conversation.id !== ROOT_CONVERSATION_ID) return undefined;
			const [entry] = await readBranch(this.db, branch, id, id, 1, "DESC", false, this.options.onRead);
			return entry ? { entry, commitSeq: readSequence("1") } : undefined;
		}
		const row = await this.db.get<EntryJsonRow>("SELECT record, commit_seq FROM pi_durable.entries WHERE session_id = $1 AND id = $2", id);
		if (row === undefined) return undefined;
		const entry = parseJson<EntryRecord>(row.record);
		if (entry.conversationId === ROOT_CONVERSATION_ID && this.own.length && !this.own.some(s => s.lo <= id && id <= s.hi)) return undefined;
		if (conversation !== undefined) {
			let upperEntryId = Number.POSITIVE_INFINITY;
			while (conversation.id !== entry.conversationId) {
				if (conversation.parent === undefined) return undefined;
				upperEntryId = Math.min(upperEntryId, conversation.parent.at);
				conversation = (await this.readConversation(conversation.parent.conversationId))!;
			}
			if (entry.id > upperEntryId) return undefined;
		}
		this.options.onRead?.(entry.id, Buffer.byteLength(row.record));
		return { entry, commitSeq: readSequence(row.commit_seq) };
	}

	private ranges(id: ConversationId, lower: number, upper: number) {
		if (id !== ROOT_CONVERSATION_ID || !this.own.length) return [{ id, lower, upper }];
		return this.own.filter(s => s.hi >= lower && s.lo <= upper)
			.map(s => ({ id, lower: Math.max(lower, s.lo), upper: Math.min(upper, s.hi) }));
	}

	async readLatestHeadMarker(
		conversationId: ConversationId,
		atOrBeforeEntryId: EntryId | undefined,
	): Promise<(EntryRecord & { readonly head: EntryId }) | undefined> {
		let conversation = await this.readConversation(conversationId);
		if (conversation === undefined) throw new StorageRequestError(`Unknown conversation: ${conversationId}`);
		let upper = Math.min(atOrBeforeEntryId ?? this.ceiling, this.ceiling);
		while (true) {
			for (const range of this.ranges(conversation.id, 1, upper)) {
				if (conversation.id > this.ceiling) break;
				const row = await this.db.get<JsonRow>(
					"SELECT record FROM pi_durable.entries WHERE session_id = $1 AND conversation_id = $2 AND head IS NOT NULL AND id BETWEEN $3 AND $4 ORDER BY id DESC LIMIT 1",
					conversation.id, range.lower, range.upper,
				);
				if (row) return this.decode(row.record) as EntryRecord & { readonly head: EntryId };
			}
			if (conversation.parent === undefined) {
				if (conversation.id !== ROOT_CONVERSATION_ID || !this.inherited.length) return undefined;
				const [marker] = await readBranch(this.db, this.inherited, 1, upper, 1, "DESC", true, this.options.onRead);
				return marker?.head === undefined ? undefined : { ...marker, head: marker.head };
			}
			upper = Math.min(upper, conversation.parent.at);
			conversation = (await this.readConversation(conversation.parent.conversationId))!;
		}
	}

	async readEntries(
		query: EntryQuery,
		limit: number,
		cursor: Cursor | undefined,
		local: readonly EntryRecord[] = [],
	): Promise<Page<EntryRecord, Cursor>> {
		const { order, after, ascending, direction } = scanStart(cursor, query.order, "descending");
		let lower = Number(query.minEntryId ?? 0);
		let upper = Math.min(query.maxEntryId ?? this.ceiling, this.ceiling);
		if (after !== undefined) {
			if (ascending) lower = Math.max(lower, after + 1);
			else upper = Math.min(upper, after - 1);
		}
		// A full descending page can lie entirely above the fixed PG range.
		if (!ascending && local.length > limit) return page(local, limit, order);
		const segments: { id: ConversationId; lower: number; upper: number }[] = [];
		let conversation = await this.readConversation(query.conversationId);
		if (!conversation) throw new StorageRequestError(`Unknown conversation: ${query.conversationId}`);
		if (lower > upper) return page(local, limit, order);
		while (true) {
			if (conversation.id <= this.ceiling) segments.push(...this.ranges(conversation.id, lower, upper));
			if (!conversation.parent) break;
			upper = Math.min(upper, conversation.parent.at);
			if (upper < lower) break;
			conversation = (await this.readConversation(conversation.parent.conversationId))!;
		}
		if (ascending) segments.reverse();
		const values: EntryRecord[] = ascending ? [] : [...local];
		const readAncestors = async () => {
			if (!this.inherited.length || conversation.id !== ROOT_CONVERSATION_ID || values.length > limit) return;
			values.push(...await readBranch(this.db, this.inherited, lower, upper, limit + 1 - values.length, direction, false, this.options.onRead));
		};
		if (ascending) await readAncestors();
		for (const { id, lower, upper } of segments) {
			if (values.length > limit) break;
			const remaining = limit + 1 - values.length;
			const cached = this.options.history?.page(this.sessionId, id, lower, upper, remaining, ascending);
			const params: SqlValue[] = [id, lower, upper, remaining];
			let body = "record";
			if (cached?.size) {
				params.push([...cached.keys()], [...cached.values()].map((row) => row.seq));
				body = `CASE WHEN (id, commit_seq) IN (SELECT * FROM unnest($6::bigint[], $7::bigint[]))
					THEN NULL ELSE record END AS record`;
			}
			const rows = await this.db.all<EntryPageRow>(
				`SELECT id,commit_seq,${body} FROM pi_durable.entries
				 WHERE session_id = $1 AND conversation_id = $2 AND id BETWEEN $3 AND $4 ORDER BY id ${direction} LIMIT $5`,
				...params,
			);
			for (const row of rows) {
				if (row.record === null) {
					values.push(this.options.history!.reused(cached!.get(idFromNumber<EntryId>(Number(row.id)))!));
				} else {
					const entry = this.decode(row.record);
					this.options.history?.remember(this.sessionId, { entry, seq: readSequence(row.commit_seq), bytes: Buffer.byteLength(row.record) });
					values.push(entry);
				}
			}
			if (values.length > limit) break;
		}
		if (!ascending) await readAncestors();
		return page(ascending && local.length ? values.concat(local) : values, limit, order);
	}
}

type WorkRecords = { tasks: StoredTask; submissions: SubmissionRecord };
type WorkHistory = {
	firstLocalId: number;
	restored: readonly number[];
	onRead: (id: number, bytes: number) => void;
};

// SessionQueries binds the Session ID at $1.
function bindWorkValue(params: SqlValue[], value: SqlValue) {
	return "$" + (params.push(value) + 1);
}

export class PostgresWork {
	private readonly db: SessionQueries;
	private readonly history?: WorkHistory;
	private lastReceipt?: SubmissionRecord;

	constructor(db: SessionQueries, history?: WorkHistory) {
		this.db = db;
		this.history = history;
	}

	private bounds(table: keyof WorkRecords, params: SqlValue[]) {
		if (!this.history) return "";
		const status = table === "tasks" ? "status='terminal'" : "status IN ('done','unanswered')";
		const boundary = bindWorkValue(params, this.history.firstLocalId);
		// Tasks and receipts that were live on open can settle locally before projection catches up.
		const omit = this.history.restored.length ? ` AND id <> ALL(${bindWorkValue(params, this.history.restored)}::bigint[])` : "";
		return ` AND ${status} AND id < ${boundary}${omit}`;
	}

	private decode<R extends WorkRecords[keyof WorkRecords]>(row: JsonRow): R {
		const value = parseJson<R>(row.record);
		this.history?.onRead(value.id, Buffer.byteLength(row.record));
		return value;
	}

	private async byId<T extends keyof WorkRecords>(table: T, id: number): Promise<WorkRecords[T] | undefined> {
		const params: SqlValue[] = [id];
		const bounds = this.bounds(table, params);
		const row = await this.db.get<JsonRow>(
			`SELECT record FROM pi_durable.${table} WHERE session_id=$1 AND id=$2${bounds}`, ...params,
		);
		return row && this.decode<WorkRecords[T]>(row);
	}

	task(id: TaskId) {
		return this.byId("tasks", id);
	}

	async submission(id: SubmissionId) {
		if (this.lastReceipt?.id === id) return structuredClone(this.lastReceipt);
		return this.byId("submissions", id);
	}

	async submissionByRequest(conversationId: ConversationId, requestId: string) {
		const params: SqlValue[] = [conversationId, encodeIndexedString(requestId)];
		const bounds = this.bounds("submissions", params);
		const row = await this.db.get<JsonRow>(
			`SELECT record FROM pi_durable.submissions WHERE session_id=$1 AND conversation_id=$2 AND request_id=$3${bounds}`,
			...params,
		);
		if (!row) return undefined;
		const receipt = this.decode<SubmissionRecord>(row);
		// Pi follows a duplicate admission with a lookup by ID. Only historical settlements are immutable.
		if (this.history) this.lastReceipt = structuredClone(receipt);
		return receipt;
	}

	async scan<T extends keyof WorkRecords>(
		table: T, query: TaskQuery | SubmissionQuery, limit: number, cursor: Cursor | undefined,
		local: readonly WorkRecords[T][] = [],
	): Promise<Page<WorkRecords[T], Cursor>> {
		const { order, after, ascending, direction } = scanStart(cursor, query.order);
		if (this.history) {
			const first = this.history.firstLocalId;
			if ((query.conversationId ?? 0) >= first || (ascending && after !== undefined && after >= first - 1)
				|| (!ascending && local.length > limit && local[limit].id >= first)) return page(local, limit, order);
		}
		const params: SqlValue[] = [after ?? (ascending ? -1 : "9223372036854775807")];
		const clauses = [ascending ? "id > $2" : "id < $2"];
		const filter = (name: string, value?: SqlValue) => {
			if (value !== undefined) clauses.push(`${name} = ${bindWorkValue(params, value)}`);
		};
		filter("conversation_id", query.conversationId);
		filter("status", query.status);
		if (table === "tasks") {
			const task = query as TaskQuery;
			if (task.kind !== undefined) filter("kind", encodeIndexedString(task.kind));
			filter("abort_requested", task.abortRequested);
			filter("background", task.background);
		}
		const bounds = this.bounds(table, params);
		const take = bindWorkValue(params, limit + 1);
		const rows = await this.db.all<JsonRow>(
			`SELECT record FROM pi_durable.${table} WHERE session_id=$1 AND ${clauses.join(" AND ")}${bounds}
			 ORDER BY id ${direction} LIMIT ${take}`, ...params,
		);
		const values = rows.map(row => this.decode<WorkRecords[T]>(row));
		if (!local.length) return page(values, limit, order);
		const merged = values.concat(local).sort((a, b) => ascending ? a.id - b.id : b.id - a.id);
		return page(merged, limit, order);
	}
}

/** PostgreSQL implementation of Pi Durable's Storage contract for one Session. */
export class PostgresStorage implements Storage {
	private readonly pool: Pool;
	private readonly sessionId: string;
	private readonly db: SessionQueries;
	private readonly entries: PostgresEntries;
	private readonly work: PostgresWork;
	private readonly lease?: SessionLease;
	private readonly history?: EntryHistoryCache;
	private nextId: number;
	private nextSeq: Seq;
	private writes: Promise<unknown> = Promise.resolve();
	private closed = false;
	private closing: Promise<void> | undefined;
	private activeOperations = 0;
	private operationsDrained: (() => void) | undefined;

	readonly initialAgent?: NonNullable<AgentMetadata["seed"]>;

	private constructor(pool: Pool, sessionId: string, metadata: AgentMetadata & { branch?: Segment[] }, lease?: SessionLease, history?: EntryHistoryCache) {
		this.pool = pool;
		this.sessionId = sessionId;
		this.db = new SessionQueries(pool, sessionId);
		this.initialAgent = initialAgent(metadata) ?? undefined;
		this.entries = new PostgresEntries(this.db, sessionId, { history, branch: metadata.branch });
		this.work = new PostgresWork(this.db);
		this.lease = lease;
		this.history = history;
		this.nextId = Number(metadata.next_id);
		this.nextSeq = readSequence(metadata.next_seq);
	}

	static async open(pool: Pool, sessionId: string, lease?: SessionLease, history?: EntryHistoryCache): Promise<PostgresStorage> {
		const metadata = await inTransaction(pool, "write", async (client) => {
			if (!lease) await ensureSessionFencing(client, sessionId);
			await assertSessionWrite(client, sessionId, lease);
			const db = new SessionQueries(client, sessionId);
			await db.run("INSERT INTO pi_durable.sessions (session_id) VALUES ($1) ON CONFLICT (session_id) DO NOTHING");
			const row = await db.get<AgentMetadata>(agentMetadata);
			if (!row) throw new Error("Durable Session metadata is missing");
			if (row.storage_binding?.startsWith("kafka:")) throw new Error("Session writes belong to the Kafka Projector");
			return row.has_ranges ? { ...row, branch: await branchSegments(db) } : row;
		});
		return new PostgresStorage(pool, sessionId, metadata, lease, history);
	}

	commit(batches: readonly (readonly StorageWrite[])[], receive: (index: number, seq: Seq) => void, _context: Context): Promise<CommitResult> {
		return this.admitOperation(() => {
			const detached = structuredClone(batches);
			const write = this.writes.then(() => this.persist(detached, receive));
			this.writes = write.catch(() => {});
			return write;
		});
	}

	private async persist(batches: readonly (readonly StorageWrite[])[], receive: (index: number, seq: Seq) => void): Promise<CommitResult> {
		const first = this.nextSeq;
		let nextId = this.nextId;
		const entries: CachedEntry[] | undefined = this.history ? [] : undefined;
		const result = await inTransaction<CommitResult>(this.pool, "write", async (client) => {
			await assertSessionWrite(client, this.sessionId, this.lease);
			const transaction = new SessionQueries(client, this.sessionId);
			const only = batches[0]?.[0];
			if (!(batches.length === 1 && batches[0].length === 1 && only?.type === "document.change" && only.content.kind === "delta")) {
				const metadata = await transaction.get<MetadataRow & { kafka_partition: number | null }>(
					`SELECT s.next_id, s.next_seq, f.kafka_partition
					 FROM pi_durable.sessions s JOIN pma_platform.session_fencing f USING (session_id)
					 WHERE s.session_id=$1 FOR UPDATE OF s`,
				);
				if (!metadata) throw new Error("Durable Session metadata is missing");
				if (metadata.kafka_partition !== null) throw new Error("Session writes belong to the Kafka Projector");
				if (readSequence(metadata.next_seq) !== first) throw new Error("A different storage instance advanced this Session; reopen before writing");
			}

			for (const [index, writes] of batches.entries()) {
				const candidate = nativeNextId(writes, nextId);
				const previous = entries?.length ?? 0;
				if (index) await client.query("SAVEPOINT next_batch");
				try {
					await PostgresStorage.writeNativeBatch(transaction, writes, (first + index) as Seq, candidate, entries);
					const commands: PlatformCommands = [];
					collectCommands(commands, this.sessionId, writes);
					if (commands.length) await enqueueCommands(client, commands);
				} catch (error) {
					if (!(error instanceof BatchRefused || (error instanceof Error && "code" in error && error.code === "PMA02"))) throw error;
					if (!index) throw new BatchRefused(error.message, { cause: error });
					await client.query("ROLLBACK TO SAVEPOINT next_batch");
					if (entries) entries.length = previous;
					return { kind: "refused", stored: index, refused: error };
				}
				nextId = candidate;
			}
			return { kind: "stored", stored: batches.length };
		}).catch((error): CommitResult => {
			if (error instanceof BatchRefused) return { kind: "refused", stored: 0, refused: error };
			throw error;
		});
		this.nextSeq = (first + result.stored) as Seq;
		this.nextId = Math.max(this.nextId, nextId);
		for (const entry of entries ?? []) this.history?.remember(this.sessionId, entry);
		for (let i = 0; i < result.stored; i++) receive(i, (first + i) as Seq);
		return result;
	}

	async mintId<I extends Id<string>>(): Promise<I> {
		this.assertOpen();
		if (!Number.isSafeInteger(this.nextId)) throw new Error("ID space is exhausted");
		return idFromNumber<I>(this.nextId++);
	}

	async conversation(id: ConversationId, _context: Context): Promise<ConversationRecord | undefined> {
		this.assertOpen();
		const row = await this.db.get<JsonRow>("SELECT record FROM pi_durable.conversations WHERE session_id = $1 AND id = $2", id);
		return row === undefined ? undefined : parseJson<ConversationRecord>(row.record);
	}

	async scanConversations(
		query: ConversationQuery,
		limit: number,
		cursor: Cursor | undefined,
		_context: Context,
	): Promise<Page<ConversationRecord, Cursor>> {
		this.assertOpen();
		const { order, after, ascending, direction } = scanStart(cursor, query.order);
		const clauses = [ascending ? "id > $2" : "id < $2"];
		const params: SqlValue[] = [after ?? (ascending ? -1 : "9223372036854775807")];
		if (query.ownerConversationId !== undefined) {
			clauses.push(`owner_conversation_id = $${params.length + 2}`);
			params.push(query.ownerConversationId);
		}
		if (query.ownerTaskId !== undefined) {
			clauses.push(`owner_task_id = $${params.length + 2}`);
			params.push(query.ownerTaskId);
		}
		params.push(limit + 1);
		const rows = await this.db.all<JsonRow>(
			`SELECT record FROM pi_durable.conversations WHERE session_id = $1 AND ${clauses.join(" AND ")} ORDER BY id ${direction} LIMIT $${params.length + 1}`,
			...params,
		);
		return page(
			rows.map((row) => parseJson<ConversationRecord>(row.record)),
			limit, order,
		);
	}

	entry(id: EntryId, context: Context): Promise<{ readonly entry: EntryRecord; readonly commitSeq: Seq } | undefined>;
	entry(
		conversationId: ConversationId,
		id: EntryId,
		context: Context,
	): Promise<{ readonly entry: EntryRecord; readonly commitSeq: Seq } | undefined>;
	entry(
		idOrConversationId: EntryId | ConversationId,
		idOrContext: EntryId | Context,
		context?: Context,
	): Promise<{ readonly entry: EntryRecord; readonly commitSeq: Seq } | undefined> {
		return this.admitOperation(() => this.entries.readEntry(idOrConversationId, idOrContext, context));
	}

	findLatestHeadMarker(
		conversationId: ConversationId,
		atOrBeforeEntryId: EntryId | undefined,
		_context: Context,
	): Promise<(EntryRecord & { readonly head: EntryId }) | undefined> {
		return this.admitOperation(() => this.entries.readLatestHeadMarker(conversationId, atOrBeforeEntryId));
	}

	scanEntries(
		query: EntryQuery,
		limit: number,
		cursor: Cursor | undefined,
		_context: Context,
	): Promise<Page<EntryRecord, Cursor>> {
		return this.admitOperation(() => this.entries.readEntries(query, limit, cursor));
	}

	async task(id: TaskId, _context: Context) {
		this.assertOpen();
		return this.work.task(id);
	}

	async scanTasks(query: TaskQuery, limit: number, cursor: Cursor | undefined, _context: Context) {
		this.assertOpen();
		return this.work.scan("tasks", query, limit, cursor);
	}

	async submission(id: SubmissionId, _context: Context) {
		this.assertOpen();
		return this.work.submission(id);
	}

	async scanSubmissions(query: SubmissionQuery, limit: number, cursor: Cursor | undefined, _context: Context) {
		this.assertOpen();
		return this.work.scan("submissions", query, limit, cursor);
	}

	async submissionByRequest(conversationId: ConversationId, requestId: string, _context: Context) {
		this.assertOpen();
		return this.work.submissionByRequest(conversationId, requestId);
	}

	async findDocument(
		address: DocumentAddress,
		at: DocumentPoint,
		_context: Context,
	): Promise<DocumentRecord | undefined> {
		this.assertOpen();
		const parts = addressParts(address);
		const sql =
			at === "current"
				? `SELECT record FROM pi_durable.documents
					WHERE session_id = $1 AND kind = $2 AND scope_kind = $3 AND owner_id = $4 AND family = $5 AND key_value = $6
					AND retired_at IS NULL ORDER BY created_at DESC LIMIT 1`
				: `SELECT record FROM pi_durable.documents
					WHERE session_id = $1 AND kind = $2 AND scope_kind = $3 AND owner_id = $4 AND family = $5 AND key_value = $6
					AND created_at <= $7 AND (retired_at IS NULL OR retired_at > $8)
					ORDER BY created_at DESC LIMIT 1`;
		const params: SqlValue[] = [parts.kind, parts.scopeKind, parts.ownerId, parts.family, parts.keyValue];
		if (at !== "current") params.push(at, at);
		const row = await this.db.get<JsonRow>(sql, ...params);
		return row === undefined ? undefined : parseJson<DocumentRecord>(row.record);
	}

	async document(id: DocumentId, at: DocumentPoint, _context: Context): Promise<StoredDocument | undefined> {
		this.assertOpen();
		// Current-only documents can replace their old base during a concurrent write.
		return this.admitOperation(() =>
			inTransaction(this.pool, "snapshot", (client) =>
				materializeDocument(new SessionQueries(client, this.sessionId), id, at),
			),
		);
	}

	async scanDocuments(
		query: DocumentQuery,
		limit: number,
		cursor: Cursor | undefined,
		_context: Context,
	): Promise<Page<DocumentRecord, Cursor>> {
		this.assertOpen();
		const scope = scopeColumns(query.scope);
		const clauses = ["scope_kind = $2", "owner_id = $3", "id > $4"];
		const params: SqlValue[] = [scope.scopeKind, scope.ownerId, scanStart(cursor, "ascending").after ?? -1];
		if (query.kind !== undefined) {
			clauses.push(`kind = $${params.length + 2}`);
			params.push(encodeIndexedString(query.kind));
		}
		if (query.at === "current") {
			clauses.push("retired_at IS NULL");
		} else {
			clauses.push(`created_at <= $${params.length + 2}`, `(retired_at IS NULL OR retired_at > $${params.length + 3})`);
			params.push(query.at, query.at);
		}
		params.push(limit + 1);
		const rows = await this.db.all<JsonRow>(
			`SELECT record FROM pi_durable.documents WHERE session_id = $1 AND ${clauses.join(" AND ")} ORDER BY id LIMIT $${params.length + 1}`,
			...params,
		);
		return page(
			rows.map((row) => parseJson<DocumentRecord>(row.record)),
			limit,
		);
	}

	close(_context: Context): Promise<void> {
		if (this.closing === undefined) {
			this.closed = true;
			this.closing = this.drainOperations();
		}
		return this.closing;
	}

	private async drainOperations(): Promise<void> {
		if (this.activeOperations > 0) {
			await new Promise<void>((resolve) => {
				this.operationsDrained = resolve;
			});
		}
	}

	/**
	 * Drain admitted transactions and multi-query reads when the Session is closed.
	 */
	private async admitOperation<T>(read: () => Promise<T>): Promise<T> {
		this.assertOpen();
		this.activeOperations++;
		try {
			return await read();
		} finally {
			if (--this.activeOperations === 0) this.operationsDrained?.();
		}
	}

	static async writeNativeBatch(
		executor: SessionQueries, writes: readonly StorageWrite[], seq: Seq, nextId: number, entries?: CachedEntry[],
	): Promise<void> {
		nextId = nativeNextId(writes, nextId);
		const [only] = writes;
		if (writes.length === 1 && only?.type === "document.change" && only.content.kind === "delta") {
			await executor.run(
				"SELECT pi_durable.append_document_delta($1, $2, $3, $4, $5, $6)",
				seq, nextId, only.id, only.content.version, encodeJson(only.content.ops),
			);
			return;
		}
		const actions = this.prepareDocumentActions(writes);
		await this.checkGlobalIds(executor, writes);
		await this.checkDocumentActions(executor, actions);
		for (const write of writes) await this.applyTableWrite(executor, write, seq, entries);
		await this.applyDocumentActions(executor, actions, seq);
		await executor.run(
			"UPDATE pi_durable.sessions SET next_id = greatest(next_id, $2), next_seq = $3 WHERE session_id = $1",
			String(nextId),
			String(BigInt(seq) + 1n),
		);
	}

	private static async checkGlobalIds(executor: SessionQueries, writes: readonly StorageWrite[]): Promise<void> {
		const claimed = new Map<Id<string>, TableName>();
		for (const write of writes) {
			if (write.type === "document.change" || write.type === "document.retire") continue;
			const document = write.type === "document.create" || write.type === "document.copy";
			const table: TableName = document ? "document" : write.type;
			const id = document ? write.record.id : write.value.id;
			const existing = (await executor.get<RecordIdRow>("SELECT record_type FROM pi_durable.record_ids WHERE session_id = $1 AND id = $2", id))
				?.record_type;
			const earlier = claimed.get(id);
			if (table === "conversation" || table === "entry" || table === "document") {
				if (existing !== undefined) throw new BatchRefused(`ID ${id} already belongs to ${existing}`);
				if (earlier !== undefined) throw new BatchRefused(`ID ${id} is written more than once`);
			} else {
				if (existing !== undefined && existing !== table)
					throw new BatchRefused(`ID ${id} already belongs to ${existing}`);
				if (earlier !== undefined && earlier !== table) throw new BatchRefused(`ID ${id} is written as two record types`);
			}
			claimed.set(id, table);
		}
	}

	private static prepareDocumentActions(writes: readonly StorageWrite[]): Map<DocumentId, DocumentAction> {
		const actions = new Map<DocumentId, DocumentAction>();
		for (const write of writes) {
			if (
				write.type !== "document.create" &&
				write.type !== "document.copy" &&
				write.type !== "document.change" &&
				write.type !== "document.retire"
			) {
				continue;
			}
			const id = write.type === "document.create" || write.type === "document.copy" ? write.record.id : write.id;
			let action = actions.get(id);
			if (action === undefined) {
				action = { retire: false };
				actions.set(id, action);
			}
			switch (write.type) {
				case "document.create":
					if (action.create !== undefined || action.content !== undefined || action.copy !== undefined) {
						throw new BatchRefused(`Document ${id} has more than one content command`);
					}
					action.create = write.record;
					action.content = write.content;
					break;
				case "document.copy":
					if (action.create !== undefined || action.content !== undefined || action.copy !== undefined) {
						throw new BatchRefused(`Document ${id} has more than one content command`);
					}
					action.create = write.record;
					action.copy = write.source;
					break;
				case "document.change":
					if (action.content !== undefined || action.copy !== undefined) {
						throw new BatchRefused(`Document ${id} has more than one content command`);
					}
					action.content = write.content;
					break;
				case "document.retire":
					if (action.retire) throw new BatchRefused(`Document ${id} is retired more than once`);
					action.retire = true;
					break;
			}
		}
		return actions;
	}

	private static async checkDocumentActions(
		executor: SessionQueries,
		actions: ReadonlyMap<DocumentId, DocumentAction>,
	): Promise<void> {
		const liveCounts = new Map<string, number>();
		for (const [id, action] of actions) {
			if (action.copy !== undefined && actions.has(action.copy.id)) {
				throw new BatchRefused(`Document copy ${id} source is changed in the copy batch`);
			}
			const row = await executor.get<JsonRow>("SELECT record FROM pi_durable.documents WHERE session_id = $1 AND id = $2", id);
			const existing = row === undefined ? undefined : parseJson<DocumentRecord>(row.record);
			if (action.create === undefined && existing === undefined) throw new BatchRefused(`Unknown document: ${id}`);
			if (action.create !== undefined && existing !== undefined) throw new BatchRefused(`Document ${id} already exists`);
			if (existing?.retiredAt !== undefined) throw new BatchRefused(`Document ${id} is retired`);
			if (action.content?.kind === "delta") {
				const previous = await executor.get<{ readonly version: number }>(
					"SELECT version FROM pi_durable.document_revisions WHERE session_id = $1 AND document_id = $2 ORDER BY seq DESC LIMIT 1",
					id,
				);
				if (previous === undefined) throw new BatchRefused(`Document ${id} delta has no base`);
				if (previous.version !== action.content.version) {
					throw new BatchRefused(`Document ${id} version transition requires a base`);
				}
			}
			const record = action.create ?? existing!;
			const key = addressKey(record);
			let live = liveCounts.get(key);
			if (live === undefined) live = (await this.currentDocumentId(executor, record)) === undefined ? 0 : 1;
			if (action.retire && existing !== undefined) live--;
			if (action.create !== undefined && !action.retire) live++;
			liveCounts.set(key, live);
		}
		for (const live of liveCounts.values()) {
			if (live > 1) throw new BatchRefused("Document address already has a current incarnation");
		}
	}

	private static async currentDocumentId(
		executor: SessionQueries,
		address: DocumentAddress | DocumentCreate | DocumentRecord,
	): Promise<DocumentId | undefined> {
		const parts = addressParts(address);
		const id = (
			await executor.get<IdRow>(
				`SELECT id FROM pi_durable.documents
				WHERE session_id = $1 AND kind = $2 AND scope_kind = $3 AND owner_id = $4 AND family = $5 AND key_value = $6 AND retired_at IS NULL
				LIMIT 1`,
				parts.kind,
				parts.scopeKind,
				parts.ownerId,
				parts.family,
				parts.keyValue,
			)
		)?.id;
		return id === undefined ? undefined : idFromNumber<DocumentId>(Number(id));
	}

	private static async applyTableWrite(executor: SessionQueries, write: StorageWrite, seq: Seq, entries?: CachedEntry[]): Promise<void> {
		switch (write.type) {
			case "conversation":
				await this.claimId(executor, write.value.id, "conversation");
				await executor.run(
					"INSERT INTO pi_durable.conversations (session_id, id, owner_conversation_id, owner_task_id, record) VALUES ($1, $2, $3, $4, $5)",
					write.value.id,
					write.value.owner?.conversationId ?? null,
					write.value.owner?.taskId ?? null,
					encodeJson(write.value),
				);
				break;
			case "entry": {
				await this.claimId(executor, write.value.id, "entry");
				const record = encodeJson(write.value);
				await executor.run(
					"INSERT INTO pi_durable.entries (session_id, id, conversation_id, head, commit_seq, record) VALUES ($1, $2, $3, $4, $5, $6)",
					write.value.id,
					write.value.conversationId,
					write.value.head ?? null,
					seq,
					record,
				);
				entries?.push({ entry: write.value, seq, bytes: Buffer.byteLength(record) });
				break;
			}
			case "task":
				await this.claimId(executor, write.value.id, "task");
				await executor.run(
					`INSERT INTO pi_durable.tasks (session_id, id, conversation_id, kind, status, abort_requested, background, record)
						VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
						ON CONFLICT (session_id, id) DO UPDATE SET conversation_id = excluded.conversation_id, kind = excluded.kind,
						status = excluded.status, abort_requested = excluded.abort_requested,
						background = excluded.background, record = excluded.record`,
					write.value.id,
					write.value.conversationId,
					encodeIndexedString(write.value.kind),
					write.value.state.status,
					write.value.abortRequested === true,
					write.value.background === true,
					encodeJson(write.value),
				);
				break;
			case "submission":
				await this.claimId(executor, write.value.id, "submission");
				await executor.run(
					`INSERT INTO pi_durable.submissions (session_id, id, conversation_id, request_id, status, record) VALUES ($1, $2, $3, $4, $5, $6)
						ON CONFLICT (session_id, id) DO UPDATE SET conversation_id = excluded.conversation_id,
						request_id = excluded.request_id, status = excluded.status, record = excluded.record`,
					write.value.id,
					write.value.conversationId,
					write.value.requestId === undefined ? null : encodeIndexedString(write.value.requestId),
					write.value.status,
					encodeJson(write.value),
				);
				break;
			case "document.create":
			case "document.copy":
			case "document.change":
			case "document.retire":
				break;
		}
	}

	private static async claimId(executor: SessionQueries, id: Id<string>, table: TableName): Promise<void> {
		await executor.run("INSERT INTO pi_durable.record_ids (session_id, id, record_type) VALUES ($1, $2, $3) ON CONFLICT (session_id, id) DO NOTHING", id, table);
	}

	private static async applyDocumentActions(
		executor: SessionQueries,
		actions: ReadonlyMap<DocumentId, DocumentAction>,
		seq: Seq,
	): Promise<void> {
		for (const [id, action] of actions) {
			let content = action.content;
			if (action.copy !== undefined) {
				try {
					const stored = await materializeDocument(executor, action.copy.id, action.copy.at);
					if (stored === undefined) throw new BatchRefused(`Fork source document ${action.copy.id} cannot be read`);
					const create = action.create!;
					if (
						stored.record.scope.kind !== "conversation" ||
						create.scope.kind !== "conversation" ||
						stored.record.kind !== create.kind ||
						stored.record.key !== create.key ||
						stored.record.history !== create.history ||
						stored.record.fork !== create.fork
					) {
						throw new BatchRefused(`Fork source document ${action.copy.id} does not match the copied record`);
					}
					content = { kind: "base", version: stored.version, value: stored.value };
				} catch (error) {
					if (!(error instanceof BatchRefused || error instanceof StorageRequestError)) throw error;
					throw new BatchRefused(`Document copy ${id} was rejected`, { cause: error });
				}
			}
			let record: DocumentRecord;
			if (action.create !== undefined) {
				record = {
					...action.create,
					createdAt: seq,
					...(action.retire ? { retiredAt: seq } : {}),
				};
				const parts = addressParts(record);
				await this.claimId(executor, id, "document");
				await executor.run(
					`INSERT INTO pi_durable.documents
						(session_id, id, kind, family, key_value, scope_kind, owner_id, created_at, retired_at, record)
						VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
					id,
					parts.kind,
					parts.family,
					parts.keyValue,
					parts.scopeKind,
					parts.ownerId,
					seq,
					action.retire ? seq : null,
					encodeJson(record),
				);
			} else {
				const row = (await executor.get<JsonRow>("SELECT record FROM pi_durable.documents WHERE session_id = $1 AND id = $2", id))!;
				record = parseJson<DocumentRecord>(row.record);
			}

			if (content !== undefined) {
				if (content.kind === "base" && isCurrentOnly(record)) {
					await executor.run("DELETE FROM pi_durable.document_revisions WHERE session_id = $1 AND document_id = $2", id);
				}
				const encodedContent = content.kind === "base" ? encodeJson(content.value) : encodeJson(content.ops);
				await executor.run(
					"INSERT INTO pi_durable.document_revisions (session_id, document_id, seq, kind, version, content) VALUES ($1, $2, $3, $4, $5, $6)",
					id,
					seq,
					content.kind,
					content.version,
					encodedContent,
				);
			}

			if (action.retire) {
				if (action.create === undefined) {
					record = { ...record, retiredAt: seq };
					await executor.run(
						"UPDATE pi_durable.documents SET retired_at = $2, record = $3 WHERE session_id = $1 AND id = $4",
						seq,
						encodeJson(record),
						id,
					);
				}
				if (isCurrentOnly(record)) {
					await executor.run("DELETE FROM pi_durable.document_revisions WHERE session_id = $1 AND document_id = $2", id);
				}
			}
		}
	}

	private assertOpen(): void {
		if (this.closed) throw new Error("PostgresStorage is closed");
	}
}

export function nativeNextId(writes: readonly StorageWrite[], floor: number): number {
	let nextId = floor;
	for (const write of writes) {
		const id = writeId(write);
		if (id !== undefined) nextId = Math.max(nextId, id + 1);
	}
	return nextId;
}
