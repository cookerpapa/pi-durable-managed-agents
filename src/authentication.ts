import { betterAuth } from "better-auth";
import { username } from "better-auth/plugins/username";
import { PostgresDialect } from "kysely";
import type { Pool } from "pg";

export type AccountOptions = {
    pool: Pool;
    origin: string;
    secret: string;
    allowRegistration?: boolean;
};

function provider(options: AccountOptions, allowSignUp: boolean) {
    const url = new URL(options.origin);
    if (
        url.origin !== options.origin ||
        (url.protocol !== "https:" &&
            !(url.protocol === "http:" && ["localhost", "127.0.0.1", "[::1]"].includes(url.hostname)))
    ) {
        throw new Error("Use the exact HTTPS public origin, or HTTP on loopback");
    }
    if (options.secret.trim().length < 32)
        throw new Error("A random authentication secret of at least 32 characters is required");
    return betterAuth({
        appName: "Pi Durable Managed Agents",
        baseURL: url.origin,
        trustedOrigins: [url.origin],
        secret: options.secret,
        database: {
            dialect: new PostgresDialect({ pool: options.pool }),
            schemaName: "pma_auth",
            type: "postgres",
            transaction: true,
        },
        advanced: {
            database: { generateId: "uuid" },
            cookiePrefix: "pma",
            useSecureCookies: url.protocol === "https:",
            ipAddress: { ipAddressHeaders: ["x-pma-peer"] },
        },
        rateLimit: { enabled: true, storage: "database" },
        emailAndPassword: { enabled: true, disableSignUp: !allowSignUp, autoSignIn: false, minPasswordLength: 12 },
        account: { accountLinking: { enabled: false } },
        plugins: [username({ immutableUsername: true })],
        logger: { disabled: true },
        onAPIError: { onError: () => undefined },
        telemetry: { enabled: false },
    });
}

function credentials(input: unknown) {
    if (!input || typeof input !== "object" || !("username" in input) || !("password" in input)) return;
    const { username, password } = input;
    if (
        typeof username !== "string" ||
        !/^[A-Za-z0-9_]{3,30}$/.test(username) ||
        typeof password !== "string" ||
        password.length < 12 ||
        password.length > 128
    )
        return;
    return { username: username.toLowerCase(), password };
}

function account(fields: NonNullable<ReturnType<typeof credentials>>) {
    return { ...fields, name: fields.username, email: fields.username + "@accounts.invalid" };
}

// Operator-only entrypoint. No administrator credential or session is issued here.
export async function provisionUser(options: AccountOptions, input: unknown) {
    const fields = credentials(input);
    if (!fields) throw new Error("Invalid credentials");
    const auth = provider(options, true);
    const result = await auth.api.signUpEmail({ body: account(fields) });
    const { rows } = await options.pool.query<{ id: string }>(
        'SELECT id FROM pma_auth."user" WHERE id::text=$1 AND username=$2',
        [result.user.id, fields.username],
    );
    if (!rows.length) throw new Error("Account creation failed");
    return { userId: rows[0].id, username: fields.username };
}

export function accountAuthentication(options: AccountOptions) {
    const open = options.allowRegistration === true;
    const auth = provider(options, open);
    return {
        async checkSchema() {
            const { getMigrations } = await import("better-auth/db/migration");
            const plan = await getMigrations(auth.options);
            if (
                plan.schemaProblems.length ||
                plan.toBeCreated.length ||
                plan.toBeAdded.length ||
                plan.toBeAddedIndexes.length
            )
                throw new Error("Account schema does not match the pinned authentication provider");
        },
        async authenticate(cookie: string) {
            const session = await auth.api.getSession({
                headers: new Headers({ cookie }),
                query: { disableCookieCache: true, disableRefresh: true },
            });
            if (session) return {
                userId: session.user.id, username: session.user.username,
                loginId: session.session.id, expiresAt: session.session.expiresAt.getTime(),
            };
        },
        async handle(action: string, input: unknown, cookie: string, peer: string) {
            if (action === "register" && !open) return new Response(null, { status: 403 });
            const fields = credentials(input);
            if (!fields && action !== "logout") return new Response(null, { status: 400 });
            let endpoint: string, body: object;
            switch (action) {
                case "register":
                    endpoint = "sign-up/email";
                    body = account(fields!);
                    break;
                case "login":
                    endpoint = "sign-in/username";
                    body = fields!;
                    break;
                case "logout":
                    endpoint = "sign-out";
                    body = {};
                    break;
                default:
                    return new Response(null, { status: 404 });
            }
            const response = await auth.handler(
                new Request(options.origin + "/api/auth/" + endpoint, {
                    method: "POST",
                    headers: { "content-type": "application/json", origin: options.origin, cookie, "x-pma-peer": peer },
                    body: JSON.stringify(body),
                }),
            );
            if (!response.ok) {
                const status =
                    response.status === 429 ? 429 : response.status >= 500 ? 503 : action === "login" ? 401 : 400;
                return new Response(null, { status });
            }
            const headers = new Headers();
            for (const value of response.headers.getSetCookie()) headers.append("set-cookie", value);
            return new Response(null, { status: action === "register" ? 201 : 204, headers });
        },
    };
}
