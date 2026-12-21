-- On RDS, let the login roles sign in with IAM tokens instead of passwords. A no-op elsewhere.
do $$ begin
  if exists (select 1 from pg_roles where rolname = 'rds_iam') then
    execute 'grant rds_iam to conclave_actions_writer';
  end if;
end $$;
