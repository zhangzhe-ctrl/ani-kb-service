-- KB 专属数据库唯一的角色准备入口。由数据库管理连接执行；业务结构由 Atlas 迁移。
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ani_app') THEN
        CREATE ROLE ani_app NOLOGIN;
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ani_app_user') THEN
        CREATE ROLE ani_app_user LOGIN;
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ani_migrator') THEN
        CREATE ROLE ani_migrator NOLOGIN;
    END IF;
END
$$;

ALTER ROLE ani_app NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS;
ALTER ROLE ani_app_user LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS INHERIT;
ALTER ROLE ani_migrator NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS;

GRANT ani_app TO ani_app_user;

DO $$
BEGIN
    EXECUTE format('GRANT CONNECT ON DATABASE %I TO ani_app_user', current_database());
    EXECUTE format('GRANT CONNECT ON DATABASE %I TO ani_migrator', current_database());
    EXECUTE format('GRANT ALL PRIVILEGES ON DATABASE %I TO ani_migrator', current_database());
    EXECUTE format('GRANT USAGE, CREATE ON SCHEMA public TO ani_migrator');
END
$$;
