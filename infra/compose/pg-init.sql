-- Same role and databases as infra/scripts/pg-start.sh creates for the
-- source-built stack: Lakekeeper's metadata store plus the icegres_test
-- database the live tail tests use.
CREATE ROLE lakekeeper LOGIN PASSWORD 'lakekeeper';
CREATE DATABASE lakekeeper OWNER lakekeeper;
CREATE DATABASE icegres_test OWNER lakekeeper;
