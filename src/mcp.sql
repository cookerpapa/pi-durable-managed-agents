CREATE TABLE pma_platform.mcp_connections (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL,
    user_id uuid NOT NULL,
    name text NOT NULL,
    endpoint text NOT NULL,
    credential bytea,
    tools jsonb NOT NULL,
    FOREIGN KEY (tenant_id,user_id) REFERENCES pma_platform.tenant_members,
    UNIQUE (tenant_id,user_id,name)
);

CREATE TABLE pma_platform.mcp_grants (
    workspace_id text NOT NULL REFERENCES pma_platform.workspaces ON DELETE CASCADE,
    connection_id uuid NOT NULL REFERENCES pma_platform.mcp_connections ON DELETE CASCADE,
    revision uuid NOT NULL DEFAULT gen_random_uuid(),
    PRIMARY KEY (workspace_id,connection_id)
);
CREATE INDEX mcp_by_connection ON pma_platform.mcp_grants(connection_id);
