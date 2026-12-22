#pragma once

#include <string_view>

namespace service::config::migrations::initial {

inline constexpr std::string_view kIdentity = R"sql(
CREATE TABLE public.sys_department (
    id uuid PRIMARY KEY,
    name varchar(100) NOT NULL,
    code varchar(50),
    parent_id uuid REFERENCES public.sys_department(id) ON DELETE RESTRICT,
    materialized_path text NOT NULL DEFAULT '/',
    leader_id uuid,
    phone varchar(20),
    email varchar(100),
    status public.status_enum NOT NULL DEFAULT 'enabled',
    sort_order integer NOT NULL DEFAULT 0,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    deleted_at timestamptz,
    CHECK (parent_id <> id)
);

CREATE UNIQUE INDEX idx_sys_department_code ON public.sys_department (code) WHERE code IS NOT NULL AND deleted_at IS NULL;
CREATE INDEX idx_sys_department_parent ON public.sys_department (parent_id);
CREATE INDEX idx_sys_department_path ON public.sys_department (materialized_path text_pattern_ops) WHERE deleted_at IS NULL;
CREATE INDEX ON public.sys_department (leader_id) WHERE leader_id IS NOT NULL;

CREATE TABLE public.sys_user (
    id uuid PRIMARY KEY,
    username varchar(50) NOT NULL,
    password_hash varchar(255) NOT NULL,
    nickname varchar(100),
    email varchar(100),
    phone varchar(20),
    avatar varchar(255),
    status public.status_enum NOT NULL DEFAULT 'enabled',
    department_id uuid REFERENCES public.sys_department(id) ON DELETE SET NULL,
    token_version bigint NOT NULL DEFAULT 0,
    profile jsonb NOT NULL DEFAULT '{}',
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    deleted_at timestamptz,
    CHECK (jsonb_typeof(profile) = 'object'),
    CHECK (token_version >= 0)
);

ALTER TABLE public.sys_department ADD FOREIGN KEY (leader_id) REFERENCES public.sys_user(id) ON DELETE SET NULL;

CREATE INDEX idx_sys_user_department ON public.sys_user (department_id) WHERE deleted_at IS NULL;
CREATE UNIQUE INDEX idx_sys_user_username_active ON public.sys_user (username) WHERE deleted_at IS NULL;

CREATE TABLE public.sys_role (
    id uuid PRIMARY KEY,
    name varchar(128) NOT NULL,
    code varchar(64) NOT NULL,
    description varchar(500),
    status public.status_enum NOT NULL DEFAULT 'enabled',
    sort_order integer NOT NULL DEFAULT 0,
    permissions jsonb NOT NULL DEFAULT '[]',
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    deleted_at timestamptz,
    CHECK (jsonb_typeof(permissions) = 'array')
);

INSERT INTO public.sys_role (id, name, code, description, permissions)
VALUES ('00000000-0000-7000-8000-000000000001', '超级管理员', 'superadmin', '系统内置角色', '["*"]');

CREATE UNIQUE INDEX idx_sys_role_code_active ON public.sys_role (code) WHERE deleted_at IS NULL;
CREATE INDEX idx_sys_role_status_deleted ON public.sys_role (status, deleted_at);

CREATE TABLE public.sys_user_role (
    id uuid PRIMARY KEY,
    user_id uuid NOT NULL REFERENCES public.sys_user(id) ON DELETE CASCADE,
    role_id uuid NOT NULL REFERENCES public.sys_role(id) ON DELETE CASCADE,
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (user_id, role_id)
);

CREATE INDEX idx_sys_user_role_role ON public.sys_user_role (role_id);

CREATE TABLE public.sys_auth_session (
    id uuid PRIMARY KEY,
    user_id uuid NOT NULL REFERENCES public.sys_user(id) ON DELETE CASCADE,
    refresh_token_hash varchar(64) NOT NULL,
    token_version bigint NOT NULL DEFAULT 0,
    expires_at timestamptz NOT NULL,
    revoked_at timestamptz,
    client_ip text NOT NULL DEFAULT '',
    user_agent text NOT NULL DEFAULT '',
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CHECK (token_version >= 0)
);

CREATE INDEX idx_sys_auth_session_expires ON public.sys_auth_session (expires_at) WHERE revoked_at IS NULL;
CREATE INDEX idx_sys_auth_session_user ON public.sys_auth_session (user_id);

CREATE TABLE public.sys_resource_grant (
    id uuid PRIMARY KEY,
    subject_type varchar(16) NOT NULL,
    subject_id uuid NOT NULL,
    resource_type varchar(32) NOT NULL,
    resource_id varchar(128) NOT NULL,
    actions jsonb NOT NULL DEFAULT '["read"]',
    created_by uuid REFERENCES public.sys_user(id) ON DELETE SET NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (subject_type, subject_id, resource_type, resource_id),
    CHECK (jsonb_typeof(actions) = 'array'),
    CHECK (resource_type IN ('device', 'device_group', 'link', 'edge_node', 'open_access_key', 'open_webhook', 'sync_task', 'alert_rule', 'gb_device', 'vpn_network')),
    CHECK (subject_type IN ('user', 'dept'))
);

CREATE INDEX idx_sys_resource_grant_resource ON public.sys_resource_grant (resource_type, resource_id);

CREATE TABLE public.security_audit_log (
    id uuid PRIMARY KEY,
    actor_user_id uuid REFERENCES public.sys_user(id) ON DELETE SET NULL,
    action varchar(100) NOT NULL,
    resource_type varchar(50) NOT NULL,
    resource_id uuid,
    outcome varchar(20) NOT NULL,
    reason text,
    details jsonb NOT NULL DEFAULT '{}',
    occurred_at timestamptz NOT NULL DEFAULT now(),
    CHECK (jsonb_typeof(details) = 'object'),
    CHECK (outcome IN ('success', 'denied', 'failed'))
);

CREATE INDEX idx_security_audit_actor_time ON public.security_audit_log (actor_user_id, occurred_at DESC);
CREATE INDEX idx_security_audit_resource_time ON public.security_audit_log (resource_type, resource_id, occurred_at DESC);
)sql";

} // namespace service::config::migrations::initial
